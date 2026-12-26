use dekopon_concurrency::{Backpressure, Mutex, Refuse, Semaphore, Sender};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::Future,
    io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use dekopon_agent::{BudgetLimit, CancelSource};
use dekopon_core::base64::{Base64Display, STANDARD};
use dekopon_core::{Subject, TraceId};
use futures_util::future::{BoxFuture, join_all};
use serde_json::{Value, json};
use tokio::{
    io::AsyncWriteExt as _,
    net::{UnixListener, UnixStream},
    sync::oneshot,
    task::JoinSet,
};
use tracing::Instrument as _;

use self::{
    connection::Connection,
    place::{KEPT_BYTES, Kept, Places},
    wire::Outcome,
};

use crate::{
    config::{LivenessMode, LivenessSettings},
    message_status::TurnEnd,
    progress::ProgressText,
    session::MessageOutcome,
    transport::{
        AckToken, CallLine, CancelButton, CancelPress, ChatDriver, ChatTransport, InboundReaction,
        LivenessTarget, MAX_OUTBOUND_TEXT_BYTES, MessageRef, NativeStatus, OutboundReply,
        ProgressLimits, ProgressMessage, ReplyTarget, Status, SteerAck, StreamLimits, StreamedText,
        TextStream, TransportError, TransportEvent, TransportIdentity, TypingLease,
        limits::local::ATTACHMENTS_PER_REPLY,
    },
};

pub(crate) mod connection;
mod place;
pub(crate) mod upload;
pub(crate) mod wire;

pub(crate) use place::{Owed, Place};

const INBOUND_BUFFER: usize = 64;
const OUTBOUND_BUFFER: usize = 16;
const CALL_LINES: usize = 256;
const OPEN_TURNS: usize = 256;
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const TYPING_RENEWAL: Duration = Duration::from_secs(8);
const TRUNCATION_MARKER: char = '…';

pub(crate) struct LocalTransport {
    name: String,
    socket_path: PathBuf,
    allowed_subjects: Arc<BTreeSet<Subject>>,
    listener: Option<UnixListener>,
    guard: Option<SocketGuard>,
    inbound: Option<dekopon_concurrency::Receiver<TransportEvent>>,
    sender: Sender<TransportEvent, Backpressure>,
    driver: Arc<LocalDriver>,
    connections: AtomicU64,
    serving: JoinSet<()>,
    boot_nonce: Option<String>,
    native: bool,
    turns: Arc<Semaphore<Refuse>>,
}

impl LocalTransport {
    pub(crate) fn new(
        name: String,
        socket_path: PathBuf,
        allowed_subjects: BTreeSet<Subject>,
        liveness: LivenessSettings,
    ) -> Self {
        let (sender, receiver) =
            dekopon_concurrency::Queue::backpressure("local.inbound", INBOUND_BUFFER);
        Self {
            name,
            socket_path,
            allowed_subjects: Arc::new(allowed_subjects),
            listener: None,
            guard: None,
            inbound: Some(receiver),
            sender,
            driver: Arc::new(LocalDriver::default()),
            connections: AtomicU64::new(1),
            serving: JoinSet::new(),
            boot_nonce: None,
            native: liveness.mode == LivenessMode::Native,
            turns: Arc::new(Semaphore::refusing("local.turns", OPEN_TURNS)),
        }
    }

    fn serve(&self, stream: UnixStream) -> impl Future<Output = ()> + Send + 'static {
        let mut connection = Connection::new(self);
        let driver = Arc::clone(&self.driver);
        async move {
            let (reader, writer) = stream.into_split();
            let (sender, receiver) =
                dekopon_concurrency::Queue::backpressure("local.outbound", OUTBOUND_BUFFER);
            let (calls, call_lines) =
                dekopon_concurrency::Queue::refusing("local.calls", CALL_LINES);
            let mut tasks = JoinSet::new();
            tasks.spawn(write(writer, receiver, call_lines));
            driver.register(connection.id(), (sender, calls), tasks);
            connection.read(reader).await;
            driver.stop_reading(connection.id());
        }
    }
}

async fn write(
    mut writer: tokio::net::unix::OwnedWriteHalf,
    mut lines: dekopon_concurrency::Receiver<LocalWrite>,
    mut calls: dekopon_concurrency::Receiver<LocalWrite>,
) {
    loop {
        // A turn's calls are all queued before its answer, so taking them first keeps the order.
        let LocalWrite { line, ack } = tokio::select! {
            biased;
            Some(call) = calls.recv() => call,
            next = lines.recv() => match next {
                Some(line) => line,
                None => return,
            },
        };
        let written = match writer.write_all(&line).await {
            Ok(()) => writer.flush().await,
            Err(error) => Err(error),
        };
        if let Err(error) = &written {
            tracing::debug!(
                event = "gateway_local_write_failed",
                error = %error,
                "gateway.local.write.failed"
            );
        }
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a oneshot send fails only when the writer's caller stopped waiting for the \
                      acknowledgement; a failed write ends the loop below either way"
        )]
        let _ = ack.send(written.is_ok());
        if written.is_err() {
            return;
        }
    }
}

impl ChatTransport for LocalTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let mut nonce = [0_u8; 16];
            getrandom::fill(&mut nonce)
                .map_err(|source| TransportError::Io(std::io::Error::other(source)))?;
            self.boot_nonce = Some(nonce.iter().map(|byte| format!("{byte:02x}")).collect());
            let (listener, guard) = bind(&self.socket_path)?;
            self.listener = Some(listener);
            self.guard = Some(guard);
            Ok(TransportIdentity::default())
        })
    }

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            self.listener.take();
            self.guard.take();
            let (listener, guard) = bind(&self.socket_path)?;
            self.listener = Some(listener);
            self.guard = Some(guard);
            Ok(TransportIdentity::default())
        })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                let listener = self.listener.as_ref().ok_or(TransportError::Closed)?;
                let receiver = self.inbound.as_mut().ok_or(TransportError::Closed)?;
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.map_err(TransportError::Io)?;
                        let connection = self.serve(stream);
                        self.serving.spawn(connection);
                    }
                    Some(_) = self.serving.join_next(), if !self.serving.is_empty() => {}
                    event = receiver.recv() => {
                        return event.ok_or(TransportError::Closed);
                    }
                }
            }
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }
}

pub(crate) struct LocalDriver {
    state: Mutex<State>,
    messages: AtomicU64,
}

#[derive(Default)]
struct State {
    connections: BTreeMap<u64, LocalWriter>,
    places: Places,
    kept: Kept,
}

impl State {
    fn hears(&self, connection: u64) -> bool {
        self.connections
            .get(&connection)
            .is_some_and(|writer| writer.reading || writer.open_turns > 0)
    }

    fn listeners(&self, place: &Place) -> impl Iterator<Item = u64> {
        self.connections
            .iter()
            .filter(move |(_, writer)| writer.listening.contains(place))
            .map(|(connection, _)| *connection)
    }
}

impl Default for LocalDriver {
    fn default() -> Self {
        Self {
            state: Mutex::new("local.state", State::default()),
            messages: AtomicU64::default(),
        }
    }
}

struct LocalWriter {
    sender: Sender<LocalWrite, Backpressure>,
    calls: Sender<LocalWrite, Refuse>,
    calls_dropped: u32,
    // Shutdown aborts the readers before sessions finish sending their replies.
    tasks: JoinSet<()>,
    open_turns: usize,
    ending: usize,
    reading: bool,
    listening: Vec<Place>,
    asked: Vec<Place>,
}

impl LocalWriter {
    fn reap(&mut self) {
        while let Some(finished) = self.tasks.try_join_next() {
            if let Err(error) = finished {
                dekopon_core::error_event!(
                    event: "gateway_local_task_failed",
                    class: dekopon_core::TaskOutcome::from_join_error(error).category()
                );
            }
        }
    }
}

struct LocalWrite {
    line: Arc<Vec<u8>>,
    ack: oneshot::Sender<bool>,
}

#[derive(serde::Serialize)]
struct Traced<'a, T: ?Sized> {
    #[serde(flatten)]
    line: &'a T,
    #[serde(rename = "traceId")]
    trace_id: TraceId,
}

#[derive(serde::Serialize)]
struct EndingLine<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    reply: Option<&'a str>,
    outcome: Outcome,
}

#[derive(serde::Serialize)]
struct AnswerLine<'a> {
    reply: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    images: Vec<AnswerImage<'a>>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    late: bool,
}

#[derive(serde::Serialize)]
struct AnswerImage<'a> {
    filename: &'a str,
    #[serde(rename = "mediaType")]
    media_type: &'a str,
    data: Base64Data<'a>,
}

struct Base64Data<'a>(&'a [u8]);

impl std::fmt::Display for Base64Data<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", Base64Display::new(self.0, &STANDARD))
    }
}

impl serde::Serialize for Base64Data<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let start = std::time::Instant::now();
        let span = tracing::info_span!(
            "asset.encode",
            bytes = self.0.len(),
            duration_us = tracing::field::Empty
        );
        span.in_scope(|| {
            let result = serializer.collect_str(self);
            span.record("duration_us", start.elapsed().as_micros() as u64);
            result
        })
    }
}

#[allow(
    clippy::map_err_ignore,
    reason = "every line this transport writes is a serde_json::Value or one of the structs \
              above, none of which holds a non-string map key or a non-finite float, so \
              serialization has no failure to report"
)]
fn rendered<T>(line: &T, trace_id: TraceId) -> Result<Arc<Vec<u8>>, TransportError>
where
    T: serde::Serialize + ?Sized,
{
    super::compact_json(&Traced { line, trace_id }, b"\n")
        .map(Arc::new)
        .map_err(|_| TransportError::Response)
}

impl LocalDriver {
    fn register(
        &self,
        connection: u64,
        (sender, calls): (Sender<LocalWrite, Backpressure>, Sender<LocalWrite, Refuse>),
        tasks: JoinSet<()>,
    ) {
        self.state.lock().connections.insert(
            connection,
            LocalWriter {
                sender,
                calls,
                calls_dropped: 0,
                tasks,
                open_turns: 0,
                ending: 0,
                reading: true,
                listening: Vec::new(),
                asked: Vec::new(),
            },
        );
    }

    fn place(
        &self,
        person: &Subject,
        conversation: &dekopon_broker_protocol::Conversation,
    ) -> Place {
        self.state.lock().places.of(person, conversation)
    }

    fn forget(&self, connection: u64) {
        self.state.lock().connections.remove(&connection);
    }

    // A client that half-closed its side has sent its last request and still waits for the answer.
    // One that is gone looks the same, so only an open side keeps listening.
    fn stop_reading(&self, connection: u64) {
        if let Some(writer) = self.state.lock().connections.get_mut(&connection) {
            writer.reading = false;
            writer.listening.clear();
        }
        self.release_when_idle(connection);
    }

    fn release_when_idle(&self, connection: u64) {
        let mut state = self.state.lock();
        let ending = state
            .connections
            .get(&connection)
            .is_some_and(|writer| writer.ending > 0);
        if !ending && !state.hears(connection) {
            state.connections.remove(&connection);
        }
    }

    async fn enter(self: &Arc<Self>, connection: u64, place: &Place, listen: bool) -> Owed {
        let owed = place.owe();
        let mut lines = {
            let mut state = self.state.lock();
            let State {
                connections, kept, ..
            } = &mut *state;
            if let Some(writer) = connections.get_mut(&connection) {
                if !writer.asked.contains(place) {
                    writer.asked.push(place.clone());
                }
                if listen && !writer.listening.contains(place) {
                    writer.reap();
                    writer.listening.push(place.clone());
                    writer.tasks.spawn(Self::settle(
                        Arc::downgrade(self),
                        connection,
                        place.clone(),
                        dekopon_agent::session_trace_parent().trace(),
                    ));
                }
            }
            kept.take(place)
        };
        while let Some((arrival, line)) = lines.pop_first() {
            if let Err(error) = self.send(connection, Arc::clone(&line)).await {
                lines.insert(arrival, line);
                let dropped = self.state.lock().kept.put_back(place, lines);
                tracing::debug!(error = %error, dropped, "gateway.local.kept.undelivered");
                break;
            }
        }
        owed
    }

    async fn settle(driver: Weak<Self>, connection: u64, place: Place, trace: TraceId) {
        let (driver, listened) = loop {
            place.settled().await;
            let Some(driver) = driver.upgrade() else {
                return;
            };
            let mut state = driver.state.lock();
            // A message that came since found this place still listened to and started no new wait.
            if place.owed() > 0 {
                continue;
            }
            let listened = state
                .connections
                .get_mut(&connection)
                .is_some_and(|writer| {
                    let before = writer.listening.len();
                    writer.listening.retain(|listening| *listening != place);
                    writer.listening.len() < before
                });
            drop(state);
            break (driver, listened);
        };
        if !listened {
            return;
        }
        let ended = json!({ "listen": { "ended": true } });
        let sent = match rendered(&ended, trace) {
            Ok(line) => driver.send(connection, line).await,
            Err(error) => Err(error),
        };
        if let Err(error) = sent {
            tracing::debug!(error = %error, "gateway.local.listen.unended");
        }
    }

    fn watch(
        self: &Arc<Self>,
        connection: u64,
        ended: oneshot::Receiver<TurnEnd>,
        owed: Owed,
        received: tracing::Span,
    ) {
        let driver = Arc::downgrade(self);
        let mut state = self.state.lock();
        let Some(writer) = state.connections.get_mut(&connection) else {
            return;
        };
        writer.reap();
        writer.open_turns += 1;
        writer.tasks.spawn(
            async move {
                let (outcome, reason) =
                    match dekopon_concurrency::wait("local.turn_end", ended).await {
                        Ok(end) => ending(end),
                        Err(error) => {
                            dekopon_core::warn_event!(
                                event: "gateway_local_turn_dropped",
                                class: "unanswered",
                                error: &error
                            );
                            (
                                Outcome::Failed,
                                Some("The gateway let this message go without an answer."),
                            )
                        }
                    };
                let Some(driver) = driver.upgrade() else {
                    return;
                };
                // A client may leave as soon as it reads the outcome, so nothing later is sent to one
                // that has no other turn open and sends nothing more.
                if let Some(writer) = driver.state.lock().connections.get_mut(&connection) {
                    writer.open_turns -= 1;
                    writer.ending += 1;
                }
                if let Err(error) = driver.close(connection, outcome, reason).await {
                    tracing::debug!(
                        event = "gateway_local_outcome_undelivered",
                        error = %error,
                        "gateway.local.outcome.undelivered"
                    );
                }
                if let Some(writer) = driver.state.lock().connections.get_mut(&connection) {
                    writer.ending -= 1;
                }
                drop(owed);
                driver.release_when_idle(connection);
            }
            .instrument(received),
        );
    }

    async fn close(
        &self,
        connection: u64,
        outcome: Outcome,
        reply: Option<&str>,
    ) -> Result<(), TransportError> {
        self.emit(connection, &EndingLine { reply, outcome }).await
    }

    async fn emit<T>(&self, connection: u64, line: &T) -> Result<(), TransportError>
    where
        T: serde::Serialize + ?Sized,
    {
        let line = rendered(line, dekopon_agent::session_trace_parent().trace())?;
        self.send(connection, line).await
    }

    #[allow(
        clippy::map_err_ignore,
        reason = "both discards are the same hung-up connection: SendError hands back the \
                  LocalWrite this call just built, and oneshot::error::RecvError is a unit struct \
                  meaning the writer task dropped the acknowledgement"
    )]
    async fn send(&self, connection: u64, line: Arc<Vec<u8>>) -> Result<(), TransportError> {
        let sender = self
            .state
            .lock()
            .connections
            .get(&connection)
            .map(|writer| writer.sender.clone());
        let Some(sender) = sender else {
            return Err(TransportError::Closed);
        };
        let (ack, received) = oneshot::channel();
        let written = tokio::time::timeout(WRITE_TIMEOUT, async {
            sender
                .send(LocalWrite { line, ack })
                .await
                .map_err(|_| TransportError::Closed)?;
            dekopon_concurrency::wait("local.write_ack", received)
                .await
                .map_err(|_| TransportError::Closed)
        })
        .await;
        match written {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false) | Err(_)) => Err(TransportError::Closed),
            Err(_elapsed) => {
                self.forget(connection);
                Err(TransportError::Closed)
            }
        }
    }

    // The connection that asked, then everyone listening there; with neither, the answer is kept.
    async fn tell(
        &self,
        connection: u64,
        place: &Place,
        text: &str,
        images: &[super::hydration::HydratedImage],
    ) -> Result<(), TransportError> {
        let asking = self.state.lock().hears(connection);
        let mut heard = asking
            && self
                .emit(connection, &Self::answer(text, images, None))
                .await
                .is_ok();
        let late = |text: &str, images: &[super::hydration::HydratedImage]| {
            rendered(
                &AnswerLine {
                    late: true,
                    ..Self::answer(text, images, None)
                },
                dekopon_agent::session_trace_parent().trace(),
            )
        };
        let mut told = BTreeSet::from([connection]);
        let mut line = None;
        loop {
            let listeners: Vec<_> = {
                let mut state = self.state.lock();
                let listeners: Vec<_> = state
                    .listeners(place)
                    .filter(|listener| !told.contains(listener))
                    .collect();
                if listeners.is_empty() {
                    if heard {
                        return Ok(());
                    }
                    // Kept under the same lock, so a client that starts listening finds it.
                    if let Some(line) = line.take() {
                        let dropped = state.kept.push(place.clone(), line);
                        drop(state);
                        tracing::info!(
                            event = "gateway_local_result_kept",
                            dropped,
                            "gateway.local.result.kept"
                        );
                        return Ok(());
                    }
                }
                listeners
            };
            let whole = late(text, images)?;
            let sent = listeners
                .iter()
                .map(|listener| self.send(*listener, Arc::clone(&whole)));
            heard |= join_all(sent).await.iter().any(Result::is_ok);
            told.extend(listeners);
            line = Some(if whole.len() > KEPT_BYTES {
                let text = format!("{text}\n[gateway: this answer's files were too large to keep]");
                late(&text, &[])?
            } else {
                whole
            });
        }
    }

    fn connection(target: &LivenessTarget) -> Result<u64, TransportError> {
        match target {
            LivenessTarget::Local { connection } => Ok(*connection),
            LivenessTarget::Fauxlack { .. }
            | LivenessTarget::Slack { .. }
            | LivenessTarget::Discord { .. }
            | LivenessTarget::Telegram { .. }
            | LivenessTarget::WhatsApp { .. } => Err(TransportError::Response),
        }
    }

    fn mint(&self) -> String {
        format!("m{}", self.messages.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn message_line(kind: &str, id: &str, text: &str, cancel: bool) -> Value {
        json!({ kind: { "id": id, "text": text, "cancel": cancel } })
    }

    fn answer<'a>(
        text: &'a str,
        images: &'a [super::hydration::HydratedImage],
        message: Option<&'a str>,
    ) -> AnswerLine<'a> {
        AnswerLine {
            reply: text,
            id: message,
            images: images
                .iter()
                .map(|image| AnswerImage {
                    filename: &image.filename,
                    media_type: &image.media_type,
                    data: Base64Data(&image.bytes),
                })
                .collect(),
            late: false,
        }
    }

    async fn finalize_in_place(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        if !reply.images.is_empty() {
            return Err(TransportError::Service {
                code: "answer-has-attachments".into(),
            });
        }
        let connection = Self::connection(&message.target)?;
        // Refusing here sends the answer through `reply`, which tells everyone listening.
        let overheard = {
            let state = self.state.lock();
            state.connections.get(&connection).is_some_and(|asking| {
                asking
                    .asked
                    .iter()
                    .any(|place| state.listeners(place).any(|other| other != connection))
            })
        };
        if overheard {
            return Err(TransportError::Service {
                code: "answer-has-listeners".into(),
            });
        }
        self.emit(
            connection,
            &Self::answer(&reply.text, &[], Some(message.id.as_str())),
        )
        .await
    }
}

#[async_trait]
impl ChatDriver for LocalDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(ATTACHMENTS_PER_REPLY, super::HELD_REPLY)
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let OutboundReply { text, images, .. } = reply;
        super::hydration::validate_file_types(&images)?;
        let images = super::hydration::hydrate_images(images).await?;
        let ReplyTarget::Local { connection, place } = target else {
            return Err(TransportError::Response);
        };
        self.tell(*connection, place, &text, &images).await
    }

    fn call_line(&self, target: &ReplyTarget, call: &CallLine<'_>, trace: TraceId) {
        let ReplyTarget::Local { connection, place } = target else {
            return;
        };
        let line = match rendered(&json!({ "call": call }), trace) {
            Ok(line) => line,
            Err(error) => {
                tracing::debug!(error = %error, "gateway.local.call.unrendered");
                return;
            }
        };
        let mut state = self.state.lock();
        let asking = state.hears(*connection);
        for (hearer, writer) in &mut state.connections {
            if !(asking && hearer == connection || writer.listening.contains(place)) {
                continue;
            }
            let (ack, _unawaited) = oneshot::channel();
            let line = Arc::clone(&line);
            if let Err(error) = writer.calls.try_send(LocalWrite { line, ack }) {
                writer.calls_dropped += 1;
                tracing::debug!(
                    event = "gateway_local_call_dropped",
                    count = writer.calls_dropped,
                    error = %error,
                    "gateway.local.call.dropped"
                );
            }
        }
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        Some(self)
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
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

#[async_trait]
impl TypingLease for LocalDriver {
    fn renew_every(&self) -> Duration {
        TYPING_RENEWAL
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.emit(Self::connection(target)?, &json!({ "typing": true }))
            .await
    }
}

#[async_trait]
impl NativeStatus for LocalDriver {
    async fn set(&self, target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        let status = match status {
            Status::Working => "working",
            Status::Idle => "idle",
        };
        self.emit(Self::connection(target)?, &json!({ "status": status }))
            .await
    }
}

#[async_trait]
impl ProgressMessage for LocalDriver {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: MAX_OUTBOUND_TEXT_BYTES,
            min_edit_interval: Duration::ZERO,
        }
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let connection = Self::connection(target)?;
        let id = self.mint();
        self.emit(
            connection,
            &Self::message_line("progress", &id, text.as_str(), cancel),
        )
        .await?;
        Ok(MessageRef {
            target: target.clone(),
            id,
        })
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        let connection = Self::connection(&message.target)?;
        self.emit(
            connection,
            &Self::message_line("progress", &message.id, text.as_str(), cancel),
        )
        .await
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        let connection = Self::connection(&message.target)?;
        self.emit(
            connection,
            &json!({ "progress": { "id": message.id, "deleted": true } }),
        )
        .await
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
impl TextStream for LocalDriver {
    fn limits(&self) -> StreamLimits {
        StreamLimits {
            min_interval: Duration::ZERO,
            max_chars: MAX_OUTBOUND_TEXT_BYTES,
        }
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let connection = Self::connection(target)?;
        let id = match message {
            Some(message) => message.id.clone(),
            None => self.mint(),
        };
        self.emit(
            connection,
            &Self::message_line("delta", &id, &shown_text(text), cancel),
        )
        .await?;
        Ok(MessageRef {
            target: target.clone(),
            id,
        })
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
impl InboundReaction for LocalDriver {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.emit(Self::connection(target)?, &json!({ "reaction": present }))
            .await
    }
}

#[async_trait]
impl SteerAck for LocalDriver {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        InboundReaction::set(self, target, true).await
    }
}

#[async_trait]
impl CancelButton for LocalDriver {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        let AckToken::Local = &press.ack else {
            return Err(TransportError::Response);
        };
        let connection = Self::connection(&press.target)?;
        self.emit(connection, &json!({ "cancel": { "acked": true } }))
            .await
    }
}

pub(crate) fn ending(end: TurnEnd) -> (Outcome, Option<&'static str>) {
    let outcome = match end.outcome {
        MessageOutcome::Answered => Outcome::Answered,
        MessageOutcome::Steered => Outcome::Steered,
        MessageOutcome::Busy => Outcome::Busy,
        MessageOutcome::Failed
        | MessageOutcome::ReplyFailed
        | MessageOutcome::Declined
        | MessageOutcome::Queued => match end.stopped_by {
            Some(by) => stop_outcome(by),
            None => Outcome::Failed,
        },
        MessageOutcome::Cancelled => end.stopped_by.map_or(Outcome::Stopped, stop_outcome),
        MessageOutcome::Refused | MessageOutcome::Unauthorized | MessageOutcome::FollowInactive => {
            Outcome::Refused
        }
        MessageOutcome::Unrouted => {
            return (
                Outcome::Refused,
                Some(
                    "No route takes this conversation. Add one for this transport to the \
                     gateway configuration, or name a conversation an existing route matches.",
                ),
            );
        }
        MessageOutcome::RouteLost => {
            return (
                Outcome::Refused,
                Some("A reload removed this conversation's route before the message ran."),
            );
        }
    };
    (outcome, None)
}

const fn stop_outcome(by: CancelSource) -> Outcome {
    match by {
        CancelSource::User { .. } | CancelSource::Operator | CancelSource::Restart => {
            Outcome::Stopped
        }
        CancelSource::Budget {
            limit: BudgetLimit::WallClock,
        } => Outcome::TimedOut,
    }
}

fn shown_text(text: &StreamedText) -> String {
    let mut shown = text.text.as_str().to_owned();
    if text.truncated {
        shown.push(TRUNCATION_MARKER);
    }
    shown
}

pub(crate) fn bind(path: &Path) -> Result<(UnixListener, SocketGuard), TransportError> {
    let uid = rustix::process::geteuid().as_raw();
    let parent = path
        .parent()
        .ok_or_else(|| TransportError::InsecureSocket {
            path: path.display().to_string(),
        })?;
    let parent = fs::canonicalize(parent).map_err(TransportError::Io)?;
    let metadata = fs::symlink_metadata(&parent).map_err(TransportError::Io)?;
    if !metadata.file_type().is_dir()
        || metadata.uid() != uid
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(TransportError::InsecureSocket {
            path: parent.display().to_string(),
        });
    }
    match fs::symlink_metadata(path) {
        Ok(existing) => {
            if !existing.file_type().is_socket()
                || existing.uid() != uid
                || existing.permissions().mode() & 0o077 != 0
                || existing.nlink() != 1
            {
                return Err(TransportError::InsecureSocket {
                    path: path.display().to_string(),
                });
            }
            fs::remove_file(path).map_err(TransportError::Io)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(TransportError::Io(error)),
    }
    let listener = UnixListener::bind(path).map_err(TransportError::Io)?;
    if let Err(error) = fs::set_permissions(path, fs::Permissions::from_mode(0o600)) {
        #[allow(
            clippy::let_underscore_must_use,
            reason = "rollback of a socket that is about to be reported as unusable anyway; the \
                      set_permissions error below is the one that explains the failure"
        )]
        let _ = fs::remove_file(path);
        return Err(TransportError::Io(error));
    }
    let metadata = fs::symlink_metadata(path).map_err(TransportError::Io)?;
    if !metadata.file_type().is_socket()
        || metadata.uid() != uid
        || metadata.permissions().mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        #[allow(
            clippy::let_underscore_must_use,
            reason = "rollback of a socket this function has just judged insecure; the refusal \
                      below is the reported outcome either way"
        )]
        let _ = fs::remove_file(path);
        return Err(TransportError::InsecureSocket {
            path: path.display().to_string(),
        });
    }
    Ok((
        listener,
        SocketGuard {
            path: path.to_path_buf(),
            device: metadata.dev(),
            inode: metadata.ino(),
        },
    ))
}

pub(crate) struct SocketGuard {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|metadata| {
            metadata.file_type().is_socket()
                && metadata.dev() == self.device
                && metadata.ino() == self.inode
        }) {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "teardown in Drop, where there is no caller to report to; the inode was \
                          just confirmed to be this transport's own socket"
            )]
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use parking_lot::Mutex;
    use std::{fs, os::unix::fs::PermissionsExt as _, path::PathBuf, sync::Arc};

    use dekopon_agent::CancelVia;
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    use super::{
        CALL_LINES, KEPT_BYTES, LocalDriver, LocalTransport, LocalWrite, MessageOutcome,
        OUTBOUND_BUFFER, Place, Semaphore, WRITE_TIMEOUT,
    };
    use crate::{
        config::{LivenessMode, LivenessSettings},
        progress::ProgressText,
        transport::{
            AckToken, CallLine, CancelPress, ChatDriver as _, ChatTransport as _, LivenessTarget,
            MessageRef, OutboundReply, ReplyTarget, Status, StreamedText, TransportEvent,
            hydration::HydratedImage,
        },
    };

    const SUBJECT: &str = "drn:tel:number::16034700182";

    fn private_directory() -> tempfile::TempDir {
        let directory = tempfile::tempdir().expect("a temporary directory");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("a private temporary directory");
        directory
    }

    fn transport(socket_path: PathBuf) -> LocalTransport {
        LocalTransport::new(
            "dev".to_owned(),
            socket_path,
            [SUBJECT.parse().unwrap()].into(),
            LivenessSettings {
                mode: LivenessMode::Native,
                ..LivenessSettings::default()
            },
        )
    }

    fn progress_text(text: &str) -> ProgressText {
        ProgressText::for_test(text)
    }

    async fn assert_inbound_waits(
        queue: &str,
        site: &str,
        mut inbound: dekopon_concurrency::Receiver<TransportEvent>,
        reader: impl Future<Output = ()>,
    ) {
        use crate::tests::{attribute, exporting_provider};
        use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
        use tokio::time::{Duration, timeout};
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        use tracing_subscriber::prelude::*;

        drop(dekopon_concurrency::report());
        let (provider, exported) = exporting_provider();
        let _subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("inbound")))
            .set_default();
        let mut reader = std::pin::pin!(reader);
        let hold = Duration::from_millis(10);
        assert!(timeout(hold, &mut reader).await.is_err());
        assert!(matches!(
            inbound.try_recv(),
            Ok(TransportEvent::Connected { .. })
        ));
        assert!(timeout(hold, &mut reader).await.is_err());
        let first = crate::tests::expect_message(inbound.try_recv().unwrap());
        assert_eq!(first.text, "first");
        assert!(first.assets.is_empty());
        let progress = futures_util::poll!(&mut reader);
        let second = match inbound.try_recv().unwrap() {
            TransportEvent::Message(message) => {
                assert_eq!(message.assets.len(), 1);
                message
            }
            TransportEvent::LateForward(message) => message,
            TransportEvent::Connected { .. }
            | TransportEvent::SlackCatchup { .. }
            | TransportEvent::Delivery(..)
            | TransportEvent::CancelRequested(_)
            | TransportEvent::Question(_)
            | TransportEvent::FollowLeave { .. } => panic!("expected the second post"),
        };
        assert_eq!(second.text, "second");
        if progress.is_pending() {
            assert!(futures_util::poll!(&mut reader).is_pending());
        }
        assert!(inbound.is_empty());

        let spans = exported.0.lock();
        let waits: Vec<_> = spans
            .iter()
            .filter(|span| {
                span.name == "sync.wait" && attribute(span, "sync.name").as_deref() == Some(queue)
            })
            .collect();
        assert_eq!(waits.len(), 2);
        assert_ne!(
            waits[0].span_context.trace_id(),
            waits[1].span_context.trace_id()
        );
        for (wait, message) in waits.into_iter().zip([&first, &second]) {
            let context = message.receive_span.context();
            let receipt = context.span();
            let receipt = receipt.span_context();
            assert_eq!(wait.parent_span_id, receipt.span_id(), "{queue}");
            assert_eq!(wait.span_context.trace_id(), receipt.trace_id());
            assert!(attribute(wait, "sync.site").unwrap().contains(site));
            assert_eq!(attribute(wait, "sync.outcome").as_deref(), Some("acquired"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn local_inbound_waits_follow_plain_and_file_receipts() {
        let mut local = transport(PathBuf::new());
        let (sender, inbound) = dekopon_concurrency::Queue::backpressure("local.inbound", 1);
        local.sender = sender;
        local
            .sender
            .send(TransportEvent::Connected {
                name: local.name.clone(),
                identity: super::TransportIdentity::default(),
            })
            .await
            .unwrap();
        let (mut client, server) = tokio::net::UnixStream::pair().unwrap();
        client
            .write_all(
                br#"{"text":"first"}
{"text":"second","files":[{"name":"a.txt","bytes":1}]}
{"data":"YQ=="}
"#,
            )
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        let mut connection = super::Connection::new(&local);
        assert_inbound_waits(
            "local.inbound",
            "transport/local/connection.rs:",
            inbound,
            connection.read(server.into_split().0),
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn gateway_inbound_waits_follow_each_message_receipt() {
        let directory = private_directory();
        let local = transport(directory.path().join("dev.sock"));
        let (sender, inbound) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
        assert_inbound_waits(
            "gateway.inbound",
            "dekopon-gatewayd/src/lib.rs:",
            inbound,
            async move {
                for (text, event) in [
                    ("first", TransportEvent::Message as fn(_) -> _),
                    ("second", TransportEvent::LateForward),
                ] {
                    let mut message = crate::tests::message(text);
                    message.receive_span = crate::transport::receive_span(message.transport_kind);
                    local.sender.send(event(Box::new(message))).await.unwrap();
                }
                crate::read_transport(Box::new(local), sender, crate::StartRefusal::StopsGateway)
                    .await
                    .unwrap();
            },
        )
        .await;
    }

    fn streamed() -> StreamedText {
        let events = dekopon_model::events_from_transcript(
            dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
            dekopon_model::TranscriptDialect::ChatCompletions,
        )
        .expect("the recorded transcript parses");
        StreamedText {
            text: dekopon_test_support::scripted_text(&events),
            ..StreamedText::default()
        }
    }

    fn connect(driver: &LocalDriver, connection: u64) -> Arc<Mutex<Vec<Value>>> {
        let (sender, mut receiver) = dekopon_concurrency::Queue::<LocalWrite>::backpressure(
            "local.outbound",
            OUTBOUND_BUFFER,
        );
        let (calls, mut call_lines) =
            dekopon_concurrency::Queue::<LocalWrite>::refusing("local.calls", CALL_LINES);
        let lines = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&lines);
        let mut writes = tokio::task::JoinSet::new();
        writes.spawn(async move {
            while let Some(write) = tokio::select! {
                biased;
                Some(call) = call_lines.recv() => Some(call),
                line = receiver.recv() => line,
            } {
                let line = serde_json::from_slice::<Value>(&write.line).expect("a JSON line");
                recorded.lock().push(line);
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "the acknowledgement fails only when the call under test stopped \
                              waiting for it, which is the hung-up caller its own assertions cover"
                )]
                let _ = write.ack.send(true);
            }
        });
        driver.register(connection, (sender, calls), writes);
        lines
    }

    fn untraced(lines: &Mutex<Vec<Value>>) -> Vec<Value> {
        let mut lines = lines.lock().clone();
        for line in &mut lines {
            let trace = line
                .as_object_mut()
                .and_then(|fields| fields.remove("traceId"))
                .expect("every line carries its trace");
            serde_json::from_value::<dekopon_core::TraceId>(trace).expect("a trace id");
        }
        lines
    }

    #[tokio::test]
    async fn a_long_connection_keeps_no_finished_watchers() {
        let driver = Arc::new(LocalDriver::default());
        let lines = connect(&driver, 7);
        for sent in 1..=3 {
            let (answer, ended) = tokio::sync::oneshot::channel();
            answer.send(MessageOutcome::Answered.into()).unwrap();
            driver.watch(7, ended, Place::default().owe(), tracing::Span::none());
            while driver.state.lock().connections[&7].ending > 0
                || driver.state.lock().connections[&7].open_turns > 0
            {
                tokio::task::yield_now().await;
            }
            assert_eq!(lines.lock().len(), sent);
        }
        assert_eq!(driver.state.lock().connections[&7].tasks.len(), 2);
    }

    #[test]
    fn call_lines_past_a_full_queue_are_dropped_and_counted() {
        let driver = LocalDriver::default();
        let (sender, _lines) =
            dekopon_concurrency::Queue::<LocalWrite>::backpressure("local.outbound", 1);
        let (calls, _unread) =
            dekopon_concurrency::Queue::<LocalWrite>::refusing("local.calls", CALL_LINES);
        driver.register(7, (sender, calls), tokio::task::JoinSet::new());
        let target = ReplyTarget::Local {
            connection: 7,
            place: Place::default(),
        };
        for id in 0..CALL_LINES as u32 + 2 {
            driver.call_line(
                &target,
                &CallLine::Started {
                    id,
                    command: "probe",
                },
                dekopon_agent::session_trace_parent().trace(),
            );
        }
        assert_eq!(driver.state.lock().connections[&7].calls_dropped, 2);
    }

    #[tokio::test]
    async fn conversations_that_share_a_name_share_no_line_no_result_and_no_wait() {
        let driver = Arc::new(LocalDriver::default());
        let me = SUBJECT.parse().unwrap();
        let other = "drn:tel:number::16035550100".parse().unwrap();
        let direct = json!({"kind": "directMessage", "id": "ops"});
        let addresses: Vec<_> = [
            (&me, direct.clone()),
            (&other, direct),
            (&me, json!({"kind": "channel", "id": "ops"})),
            (
                &me,
                json!({"kind": "channel", "id": "ops", "container": "a"}),
            ),
            (
                &me,
                json!({"kind": "channel", "id": "ops", "container": "b"}),
            ),
        ]
        .into_iter()
        .map(|(person, address)| driver.place(person, &serde_json::from_value(address).unwrap()))
        .collect();
        let trace = dekopon_agent::session_trace_parent().trace();
        for (at, place) in addresses.iter().enumerate() {
            let target = ReplyTarget::Local {
                connection: 99,
                place: place.clone(),
            };
            driver
                .reply(&target, OutboundReply::text(format!("kept {at}")))
                .await
                .unwrap();
        }
        let mut heard = Vec::new();
        let mut owed = Vec::new();
        for (connection, place) in (0..).zip(&addresses) {
            heard.push(connect(&driver, connection));
            owed.push(driver.enter(connection, place, true).await);
        }
        for (at, place) in addresses.iter().enumerate() {
            let target = ReplyTarget::Local {
                connection: 99,
                place: place.clone(),
            };
            let call = CallLine::Started {
                id: at as u32,
                command: "probe",
            };
            driver.call_line(&target, &call, trace);
            driver
                .reply(&target, OutboundReply::text(format!("live {at}")))
                .await
                .unwrap();
        }
        drop(owed.remove(0));
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        for (at, lines) in heard.iter().enumerate() {
            assert_eq!(
                untraced(lines)[..3],
                [
                    json!({"reply": format!("kept {at}"), "late": true}),
                    json!({"call": {"state": "started", "id": at, "command": "probe"}}),
                    json!({"reply": format!("live {at}"), "late": true}),
                ]
            );
            assert_eq!(
                driver.state.lock().connections[&(at as u64)]
                    .listening
                    .len(),
                usize::from(at > 0)
            );
        }
    }

    #[tokio::test]
    async fn only_a_listener_of_the_same_conversation_keeps_an_answer_out_of_its_progress_message()
    {
        let driver = Arc::new(LocalDriver::default());
        let person = SUBJECT.parse().unwrap();
        let place = |name: &str| {
            driver.place(
                &person,
                &crate::transport::local::wire::conversation(name.to_owned()),
            )
        };
        let (review, deploy) = (place("review"), place("deploy"));
        let asking = connect(&driver, 1);
        let _listening = connect(&driver, 2);
        let _asked = driver.enter(1, &review, false).await;
        let _elsewhere = driver.enter(2, &deploy, true).await;
        let message = MessageRef {
            target: LivenessTarget::Local { connection: 1 },
            id: "m1".to_owned(),
        };
        let answer = OutboundReply::text("the answer");
        driver.finalize_in_place(&message, &answer).await.unwrap();
        assert_eq!(
            untraced(&asking),
            [json!({"reply": "the answer", "id": "m1"})]
        );
        let _here = driver.enter(2, &review, true).await;
        assert!(driver.finalize_in_place(&message, &answer).await.is_err());
    }

    #[tokio::test]
    async fn an_answer_with_files_too_large_to_keep_is_kept_as_text() {
        let driver = Arc::new(LocalDriver::default());
        let place = Place::default();
        let image = HydratedImage {
            filename: "plot.png".to_owned(),
            media_type: "image/png".to_owned(),
            bytes: vec![0; KEPT_BYTES],
        };
        driver
            .tell(1, &place, "The plot.", &[image])
            .await
            .expect("an answer nobody hears is kept");
        let lines = connect(&driver, 7);
        drop(driver.enter(7, &place, false).await);
        let heard = untraced(&lines);
        assert_eq!(heard.len(), 1);
        assert_eq!(heard[0]["late"], true);
        assert_eq!(heard[0].get("images"), None);
        let said = heard[0]["reply"].as_str().expect("the text");
        assert!(said.starts_with("The plot.\n[gateway: "), "{said}");
    }

    #[tokio::test]
    async fn a_full_gateway_refuses_before_a_file_is_sent() {
        let directory = private_directory();
        let path = directory.path().join("dev.sock");
        let mut transport = transport(path.clone());
        transport.turns = Arc::new(Semaphore::refusing("local.turns", 1));
        let _held = transport.turns.try_acquire().unwrap();
        transport.connect().await.unwrap();
        let mut client = tokio::net::UnixStream::connect(&path).await.unwrap();
        let request = json!({"subject": SUBJECT, "files": [{"name": "a.txt", "bytes": 4}]});
        client
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut lines = BufReader::new(client).lines();
        let line = tokio::select! {
            line = lines.next_line() => line.unwrap().unwrap(),
            event = transport.next() => panic!("a refused message was delivered: {event:?}"),
        };
        let line: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(line["outcome"], "busy");
    }

    #[tokio::test]
    async fn steering_ack_preserves_the_local_reaction_frame() {
        let driver = LocalDriver::default();
        let lines = connect(&driver, 7);
        driver
            .steer_ack()
            .expect("steering ack")
            .seen(&LivenessTarget::Local { connection: 7 })
            .await
            .expect("line written");
        assert_eq!(untraced(&lines), [json!({ "reaction": true })]);
    }

    #[tokio::test]
    async fn every_capability_object_writes_one_line() {
        let driver = LocalDriver::default();
        let lines = connect(&driver, 7);
        let target = LivenessTarget::Local { connection: 7 };
        let text = streamed();
        use opentelemetry::trace::TracerProvider as _;
        use tracing::Instrument as _;
        use tracing_subscriber::prelude::*;

        let (provider, _) = crate::tests::exporting_provider();
        let _subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("local")))
            .set_default();
        let received =
            crate::transport::receive_span(dekopon_broker_protocol::ChatTransportKind::Local);
        let trace = received
            .in_scope(dekopon_agent::current_trace_parent)
            .unwrap()
            .trace();

        driver
            .typing()
            .expect("the reference driver renews typing")
            .renew(&target)
            .await
            .expect("the line is written");
        driver
            .status()
            .expect("the reference driver has a native status")
            .set(&target, Status::Working)
            .await
            .expect("the line is written");
        driver
            .reaction()
            .expect("the reference driver reacts")
            .set(&target, true)
            .await
            .expect("the line is written");
        let progress = driver
            .progress()
            .expect("the reference driver posts progress");
        let posted = progress
            .post(&target, &progress_text("Working on it…"), true)
            .await
            .expect("the progress message is posted");
        progress
            .edit(&posted, &progress_text("Still working (15 s)…"), true)
            .await
            .expect("the same message is rewritten");
        progress.delete(&posted).await.expect("and removed");
        let stream = driver.stream().expect("the reference driver streams");
        let streaming = stream
            .show(&target, None, &text, true)
            .await
            .expect("the first delta mints a message");
        let again = stream
            .show(&target, Some(&streaming), &text, true)
            .await
            .expect("a later delta re-emits the same message");
        assert_eq!(again, streaming, "cumulative text stays in one message");
        stream
            .finalize(&streaming, &OutboundReply::text("the answer"), 0)
            .instrument(received.clone())
            .await
            .expect("the line is written");
        driver
            .reply(
                &ReplyTarget::Local {
                    connection: 7,
                    place: Default::default(),
                },
                OutboundReply::text("a reply"),
            )
            .instrument(received)
            .await
            .expect("the line is written");

        for answered in &lines.lock()[8..] {
            assert_eq!(answered["traceId"], json!(trace));
        }
        assert_eq!(
            untraced(&lines),
            vec![
                json!({ "typing": true }),
                json!({ "status": "working" }),
                json!({ "reaction": true }),
                json!({ "progress": { "id": "m1", "text": "Working on it…", "cancel": true } }),
                json!({ "progress": { "id": "m1", "text": "Still working (15 s)…", "cancel": true } }),
                json!({ "progress": { "id": "m1", "deleted": true } }),
                json!({ "delta": { "id": "m2", "text": text.text.as_str(), "cancel": true } }),
                json!({ "delta": { "id": "m2", "text": text.text.as_str(), "cancel": true } }),
                json!({ "reply": "the answer", "id": "m2" }),
                json!({ "reply": "a reply" }),
            ]
        );
        assert_eq!(posted.target, target, "every line names its connection");
    }

    #[test]
    fn a_progress_line_and_a_delta_line_differ_only_in_the_key() {
        assert_eq!(
            LocalDriver::message_line("progress", "m3", "Working on it…", false),
            json!({ "progress": { "id": "m3", "text": "Working on it…", "cancel": false } })
        );
        assert_eq!(
            LocalDriver::message_line("delta", "m3", "half an answ", true),
            json!({ "delta": { "id": "m3", "text": "half an answ", "cancel": true } })
        );
    }

    #[tokio::test]
    async fn a_cut_stream_line_carries_the_truncation_marker() {
        let driver = LocalDriver::default();
        let lines = connect(&driver, 4);
        let target = LivenessTarget::Local { connection: 4 };
        let text = StreamedText {
            truncated: true,
            ..streamed()
        };

        driver
            .stream()
            .expect("the reference driver streams")
            .show(&target, None, &text, false)
            .await
            .expect("the line is written");

        assert_eq!(
            untraced(&lines),
            vec![json!({
                "delta": {
                    "id": "m1",
                    "text": format!("{}…", text.text.as_str()),
                    "cancel": false
                }
            })]
        );
    }

    #[tokio::test]
    async fn reconnect_rebinds_without_changing_the_boot_identity_or_reply_driver() {
        let directory = private_directory();
        let path = directory.path().join("recover.sock");
        let mut transport = transport(path.clone());
        transport.connect().await.expect("first listener");
        let nonce = transport.boot_nonce.clone();
        let driver = transport.driver();
        for _ in 0..2 {
            transport
                .reconnect()
                .await
                .expect("old listener released before rebinding");
            assert_eq!(transport.boot_nonce, nonce);
            assert!(Arc::ptr_eq(&driver, &transport.driver()));
            assert!(path.exists());
        }
        drop(transport);
        assert!(
            !path.exists(),
            "final guard removes only its current socket"
        );
    }

    #[tokio::test]
    async fn a_file_where_the_socket_belongs_is_refused_and_kept() {
        let directory = private_directory();
        let path = directory.path().join("taken.sock");
        fs::write(&path, "not a socket").expect("a file");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("a private file");
        assert!(matches!(
            transport(path.clone()).connect().await,
            Err(super::TransportError::InsecureSocket { path: refused })
                if refused == path.display().to_string()
        ));
        assert_eq!(
            fs::read_to_string(&path).expect("the file survives"),
            "not a socket"
        );
    }

    #[tokio::test]
    async fn local_messages_and_stops_without_a_list_never_reach_dispatch() {
        use crate::config::TransportConfig;

        for list in [None, Some(json!([])), Some(Value::Null)] {
            let mut config = json!({"name": "dev", "kind": "local", "socketPath": "dev.sock"});
            if let Some(list) = list {
                config["allowedSubjects"] = list;
            }
            let TransportConfig::Local {
                name,
                socket_path,
                allowed_subjects,
                ..
            } = serde_json::from_value(config).unwrap()
            else {
                panic!("local transport")
            };
            let mut transport = LocalTransport::new(
                name,
                socket_path,
                allowed_subjects,
                LivenessSettings::default(),
            );
            let (client, server) = tokio::net::UnixStream::pair().unwrap();
            let serving = tokio::spawn(transport.serve(server));
            let (reader, mut writer) = client.into_split();
            let mut lines = BufReader::new(reader).lines();
            for request in [
                json!({ "subject": SUBJECT, "text": "hello" }),
                json!({ "subject": SUBJECT, "stop": true }),
                json!({ "text": "hello" }),
                json!({ "stop": true }),
            ] {
                writer
                    .write_all(format!("{request}\n").as_bytes())
                    .await
                    .unwrap();
                let line =
                    tokio::time::timeout(std::time::Duration::from_secs(2), lines.next_line())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                let refusal: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(
                    refusal["reply"],
                    if request["subject"].is_null() {
                        "This connection does not list exactly one person, so say who you are: --as SUBJECT, or \"subject\" in a request."
                    } else {
                        "This subject is not listed in allowedSubjects. The gateway's owner can add it."
                    }
                );
                serde_json::from_value::<dekopon_core::TraceId>(refusal["traceId"].clone())
                    .unwrap();
            }
            drop(writer);
            serving.await.unwrap();
            assert!(transport.inbound.as_mut().unwrap().is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_line_is_acknowledged_and_becomes_a_cancel_request() {
        let directory = private_directory();
        let socket_path = directory.path().join("dev.sock");
        let mut transport = transport(socket_path.clone());
        transport
            .connect()
            .await
            .expect("the development transport binds");

        let client = tokio::net::UnixStream::connect(&socket_path)
            .await
            .expect("a local caller connects");
        let (reader, mut writer) = client.into_split();
        for request in [
            json!({ "subject": SUBJECT, "text": "stop", "stop": true }),
            json!({ "subject": SUBJECT }),
            json!({
                "subject": SUBJECT,
                "conversation": { "kind": "directMessage", "id": "session-7" },
                "stop": true
            }),
        ] {
            writer
                .write_all(format!("{request}\n").as_bytes())
                .await
                .expect("the request is written");
        }

        let event = transport.next().await.expect("an event arrives");
        let TransportEvent::CancelRequested(request) = event else {
            panic!("a stop line is a cancel request, not a message");
        };
        assert_eq!(request.transport, "dev");
        assert!(
            matches!(&request.place, crate::transport::StopPlace::Conversation(place) if place.key() == "session-7")
        );
        assert_eq!(request.subject, SUBJECT);
        assert_eq!(
            request.via,
            CancelVia::StopReply,
            "a line in the conversation is a stop reply, not a button press"
        );

        let mut lines = BufReader::new(reader).lines();
        let mut answers = Vec::new();
        for _ in 0..3 {
            let line = lines
                .next_line()
                .await
                .expect("the connection stays open")
                .expect("every request is answered");
            answers.push(serde_json::from_str::<Value>(&line).expect("a JSON line"));
        }
        assert_eq!(answers[0]["outcome"], "refused");
        assert_eq!(answers[1]["outcome"], "refused");
        assert_eq!(answers[2]["cancel"], json!({ "acked": true }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_routed_line_carries_its_connection_unless_liveness_is_off() {
        for (settings, expected) in [
            (
                LivenessSettings {
                    mode: LivenessMode::Native,
                    ..LivenessSettings::default()
                },
                Some(LivenessTarget::Local { connection: 1 }),
            ),
            (LivenessSettings::default(), None),
        ] {
            let directory = private_directory();
            let socket_path = directory.path().join("dev.sock");
            let mut transport = LocalTransport::new(
                "dev".to_owned(),
                socket_path.clone(),
                [SUBJECT.parse().unwrap()].into(),
                settings,
            );
            transport
                .connect()
                .await
                .expect("the development transport binds");
            let mut client = tokio::net::UnixStream::connect(&socket_path)
                .await
                .expect("a local caller connects");
            client
                .write_all(
                    format!("{}\n", json!({ "subject": SUBJECT, "text": "hello" })).as_bytes(),
                )
                .await
                .expect("the request is written");

            let TransportEvent::Message(message) =
                transport.next().await.expect("an event arrives")
            else {
                panic!("a text line is a message");
            };
            assert_eq!(message.text, "hello");
            assert_eq!(message.liveness, expected);
        }
    }

    #[tokio::test]
    async fn coordinates_and_tokens_from_another_service_are_refused() {
        let driver = LocalDriver::default();
        let lines = connect(&driver, 1);
        let elsewhere = LivenessTarget::Discord {
            channel_id: "12".to_owned(),
            message_id: "34".to_owned(),
            conversation_id: "12".to_owned(),
        };

        let refused = driver
            .typing()
            .expect("typing is implemented")
            .renew(&elsewhere)
            .await
            .expect_err("a Discord target is not a local connection");
        assert_eq!(refused.category(), "response");

        let refused = driver
            .cancel_button()
            .expect("the acknowledgement is implemented")
            .ack(&CancelPress {
                target: LivenessTarget::Local { connection: 1 },
                subject: SUBJECT.to_owned(),
                ack: AckToken::Telegram {
                    callback_query_id: "9".to_owned(),
                },
            })
            .await
            .expect_err("a Telegram callback query is not a local acknowledgement");
        assert_eq!(refused.category(), "response");

        assert!(lines.lock().is_empty(), "a refused call writes nothing");
    }

    #[tokio::test]
    async fn a_hung_up_caller_closes_every_object() {
        let driver = LocalDriver::default();
        let target = LivenessTarget::Local { connection: 4 };

        let closed = driver
            .status()
            .expect("a native status is implemented")
            .set(&target, Status::Idle)
            .await
            .expect_err("connection 4 was never registered");
        assert_eq!(closed.category(), "closed");

        let closed = driver
            .progress()
            .expect("progress is implemented")
            .finalize(
                &MessageRef {
                    target,
                    id: "m1".to_owned(),
                },
                &OutboundReply::text("the answer"),
            )
            .await
            .expect_err("the answer has nowhere to go");
        assert_eq!(closed.category(), "closed");
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_that_never_reads_is_dropped_at_the_write_deadline() {
        let driver = LocalDriver::default();
        let (sender, _never_acknowledged) = dekopon_concurrency::Queue::<LocalWrite>::backpressure(
            "local.outbound",
            OUTBOUND_BUFFER,
        );
        let (calls, _unread) =
            dekopon_concurrency::Queue::<LocalWrite>::refusing("local.calls", CALL_LINES);
        driver.register(5, (sender, calls), tokio::task::JoinSet::new());
        let target = LivenessTarget::Local { connection: 5 };
        let status = driver.status().expect("a native status is implemented");

        let started = tokio::time::Instant::now();
        let stalled = status
            .set(&target, Status::Idle)
            .await
            .expect_err("nothing acknowledged the line");
        assert_eq!(stalled.category(), "closed");
        assert!(started.elapsed() >= WRITE_TIMEOUT);

        let started = tokio::time::Instant::now();
        let forgotten = status
            .set(&target, Status::Idle)
            .await
            .expect_err("the connection was dropped");
        assert_eq!(forgotten.category(), "closed");
        assert!(
            started.elapsed() < WRITE_TIMEOUT,
            "a dropped connection fails at once"
        );
    }
}
