use dekopon_concurrency::{Backpressure, Mutex, Sender};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::Future,
    io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use dekopon_agent::CancelVia;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::base64::{Base64Display, STANDARD};
use dekopon_core::{AttestedSubject, Subject, TraceId};
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::{UnixListener, UnixStream},
    sync::oneshot,
    task::JoinSet,
};

use crate::{
    config::{LivenessMode, LivenessSettings},
    progress::ProgressText,
    transport::{
        AckToken, CancelButton, CancelPress, CancelRequest, ChatDriver, ChatTransport,
        InboundMessage, InboundReaction, LivenessTarget, MAX_OUTBOUND_TEXT_BYTES, MessageId,
        MessageRef, NativeStatus, OutboundReply, ProgressLimits, ProgressMessage, ReplyTarget,
        Status, SteerAck, StopPlace, StreamLimits, StreamedText, TextStream, TransportError,
        TransportEvent, TransportIdentity, TypingLease, bound_inbound, receive_span,
        record_conversation,
    },
};

const MAX_LINE_BYTES: u64 = 64 * 1024;
const INBOUND_BUFFER: usize = 64;
const OUTBOUND_BUFFER: usize = 16;
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const TYPING_RENEWAL: Duration = Duration::from_secs(8);
const TRUNCATION_MARKER: char = '…';

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalRequest {
    #[serde(deserialize_with = "one_form")]
    subject: AttestedSubject,
    #[serde(default = "default_conversation")]
    conversation: Conversation,
    text: Option<String>,
    #[serde(default)]
    stop: bool,
}

fn one_form<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<AttestedSubject, D::Error> {
    AttestedSubject::one(Subject::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

fn default_conversation() -> Conversation {
    Conversation {
        kind: ConversationKind::DirectMessage,
        container: None,
        id: "dev".to_owned(),
        thread: None,
    }
}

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
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one connection task handles the read loop and stop presses"
    )]
    fn serve(&self, stream: UnixStream) -> impl Future<Output = ()> + Send + 'static {
        let connection = self.connections.fetch_add(1, Ordering::Relaxed);
        let (outbound_send, mut outbound_receive) =
            dekopon_concurrency::Queue::<LocalWrite>::backpressure(
                "local.outbound",
                OUTBOUND_BUFFER,
            );

        let name = self.name.clone();
        let native = self.native;
        let allowed_subjects = Arc::clone(&self.allowed_subjects);
        let boot_nonce = self.boot_nonce.clone().unwrap_or_default();
        let inbound = self.sender.clone();
        let driver = Arc::clone(&self.driver);
        async move {
            let (reader, mut writer) = stream.into_split();
            let mut reader = BufReader::new(reader).take(MAX_LINE_BYTES);
            let mut writes = JoinSet::new();
            writes.spawn(async move {
                while let Some(reply) = outbound_receive.recv().await {
                    let accepted =
                        writer.write_all(&reply.line).await.is_ok() && writer.flush().await.is_ok();
                    #[allow(
                        clippy::let_underscore_must_use,
                        reason = "a oneshot send fails only when the writer's caller stopped \
                                  waiting for the acknowledgement, which is the same hung-up \
                                  caller the `accepted` check below already ends the loop for"
                    )]
                    let _ = reply.ack.send(accepted);
                    if !accepted {
                        break;
                    }
                }
            });
            driver.register(connection, outbound_send, writes);
            let mut sequence = 0_u64;
            loop {
                let mut line = Vec::new();
                reader.set_limit(MAX_LINE_BYTES);
                match reader.read_until(b'\n', &mut line).await {
                    Ok(0) => break,
                    Ok(_) if !line.ends_with(b"\n") => {
                        tracing::debug!(
                            event = "gateway_local_request_rejected",
                            transport = %name,
                            reason = "line-too-long",
                            "gateway.local.request.rejected"
                        );
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
                let Ok(text) = std::str::from_utf8(&line) else {
                    continue;
                };
                if text.trim().is_empty() {
                    continue;
                }
                let received = receive_span(ChatTransportKind::Local);
                let Some(request) = received.in_scope(|| {
                    serde_json::from_str::<LocalRequest>(text).ok().or_else(|| {
                        tracing::debug!(
                            event = "gateway_local_request_rejected",
                            transport = %name,
                            reason = "malformed-request",
                            "gateway.local.request.rejected"
                        );
                        None
                    })
                }) else {
                    continue;
                };
                if !allowed_subjects.contains(request.subject.name()) {
                    let refusal = received.in_scope(|| {
                        tracing::info!(
                            event = "gateway_local_request_rejected",
                            transport = %name,
                            subject = %request.subject.name(),
                            reason = "subject-not-allowed",
                            "gateway.local.request.rejected"
                        );
                        LocalDriver::answer(
                            "This subject is not listed in allowedSubjects.",
                            &[],
                            None,
                        )
                    });
                    if let Err(error) = driver.emit(connection, &refusal).await {
                        received.in_scope(|| {
                            dekopon_core::error_event!(
                                event: "gateway_reply_failed",
                                class: error.category(),
                                error: &error
                            )
                        });
                        break;
                    }
                    continue;
                }
                if request.stop {
                    if request.text.is_some() {
                        received.in_scope(|| {
                            tracing::debug!(
                                event = "gateway_local_request_rejected",
                                transport = %name,
                                reason = "ambiguous-request",
                                "gateway.local.request.rejected"
                            );
                        });
                        continue;
                    }
                    let subject = request.subject.name().canonical();
                    let press = CancelPress {
                        target: LivenessTarget::Local { connection },
                        subject: subject.clone(),
                        ack: AckToken::Local,
                    };
                    if let Some(button) = driver.cancel_button() {
                        #[allow(
                            clippy::let_underscore_must_use,
                            reason = "the only failure this emit has is a caller that hung up \
                                      between its stop line and the acknowledgment, which the \
                                      read loop below ends the connection for on its next pass; \
                                      the cancellation itself is still worth delivering"
                        )]
                        let _ = button.ack(&press).await;
                    }
                    let cancelled = TransportEvent::CancelRequested(CancelRequest {
                        transport: name.clone(),
                        place: StopPlace::Conversation(request.conversation),
                        subject,
                        via: CancelVia::StopReply,
                    });
                    if inbound.send(cancelled).await.is_err() {
                        break;
                    }
                    continue;
                }
                let Some(text) = request.text else {
                    received.in_scope(|| {
                        tracing::debug!(
                            event = "gateway_local_request_rejected",
                            transport = %name,
                            reason = "malformed-request",
                            "gateway.local.request.rejected"
                        );
                    });
                    continue;
                };
                sequence += 1;
                let message_id = format!("{boot_nonce}-{connection}-{sequence}");
                received.record("message.id", message_id.as_str());
                record_conversation(&received, &request.conversation);
                let message = InboundMessage {
                    control_text: None,
                    slack_private_follow: false,
                    slack_room_text: None,
                    trigger_instructions: None,
                    transport: name.clone(),
                    transport_kind: ChatTransportKind::Local,
                    subject: request.subject,
                    conversation: request.conversation,
                    message_id: MessageId::Native(message_id),
                    text: bound_inbound(&text),
                    assets: Vec::new(),
                    addressed: Some(true),
                    thread_continuation: None,
                    reply: ReplyTarget::Local { connection },
                    liveness: native.then_some(LivenessTarget::Local { connection }),
                    receive_span: received,
                    received_at: tokio::time::Instant::now(),
                    native_group: None,
                    constituents: Vec::new(),
                    earlier: Vec::new(),
                    waiting: None,
                    tracking: Default::default(),
                    asset_overflow: false,
                    input_refusal: None,
                };
                if inbound
                    .send(TransportEvent::Message(Box::new(message)))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            driver.forget(connection);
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
    connections: Mutex<BTreeMap<u64, LocalWriter>>,
    messages: AtomicU64,
}

impl Default for LocalDriver {
    fn default() -> Self {
        Self {
            connections: Mutex::new("local.connections", BTreeMap::new()),
            messages: AtomicU64::default(),
        }
    }
}

struct LocalWriter {
    sender: Sender<LocalWrite, Backpressure>,
    // Shutdown aborts the readers before sessions finish sending their replies.
    _task: JoinSet<()>,
}

struct LocalWrite {
    line: Vec<u8>,
    ack: oneshot::Sender<bool>,
}

#[derive(serde::Serialize)]
struct AnswerLine<'a> {
    reply: &'a str,
    #[serde(rename = "traceId")]
    trace_id: TraceId,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    images: Vec<AnswerImage<'a>>,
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

impl LocalDriver {
    fn register(
        &self,
        connection: u64,
        sender: Sender<LocalWrite, Backpressure>,
        task: JoinSet<()>,
    ) {
        self.connections.lock().insert(
            connection,
            LocalWriter {
                sender,
                _task: task,
            },
        );
    }

    fn forget(&self, connection: u64) {
        self.connections.lock().remove(&connection);
    }

    #[allow(
        clippy::map_err_ignore,
        reason = "both discards are the same hung-up connection: SendError hands back the \
                  LocalWrite this call just built, and oneshot::error::RecvError is a unit struct \
                  meaning the writer task dropped the acknowledgement"
    )]
    async fn emit<T>(&self, connection: u64, line: &T) -> Result<(), TransportError>
    where
        T: serde::Serialize + ?Sized,
    {
        let sender = self
            .connections
            .lock()
            .get(&connection)
            .map(|writer| writer.sender.clone());
        let Some(sender) = sender else {
            return Err(TransportError::Closed);
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "every line this transport writes is a serde_json::Value or one of the \
                      structs above, none of which holds a non-string map key or a non-finite \
                      float, so serialization has no failure to report"
        )]
        let line = super::compact_json(line, b"\n").map_err(|_| TransportError::Response)?;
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
            trace_id: dekopon_agent::session_trace_parent().trace(),
            id: message,
            images: images
                .iter()
                .map(|image| AnswerImage {
                    filename: &image.filename,
                    media_type: &image.media_type,
                    data: Base64Data(&image.bytes),
                })
                .collect(),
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
        dekopon_agent::attachment::AttachmentLimit::new(10, super::HELD_REPLY)
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let OutboundReply { text, images, .. } = reply;
        super::hydration::validate_file_types(&images)?;
        let images = super::hydration::hydrate_images(images).await?;
        let &ReplyTarget::Local { connection } = target else {
            return Err(TransportError::Response);
        };
        self.emit(connection, &Self::answer(&text, &images, None))
            .await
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

fn shown_text(text: &StreamedText) -> String {
    let mut shown = text.text.as_str().to_owned();
    if text.truncated {
        shown.push(TRUNCATION_MARKER);
    }
    shown
}

fn bind(path: &Path) -> Result<(UnixListener, SocketGuard), TransportError> {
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

struct SocketGuard {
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

    use super::{LocalDriver, LocalTransport, LocalWrite, OUTBOUND_BUFFER, WRITE_TIMEOUT};
    use crate::{
        config::{LivenessMode, LivenessSettings},
        progress::ProgressText,
        transport::{
            AckToken, CancelPress, ChatDriver as _, ChatTransport as _, LivenessTarget, MessageRef,
            OutboundReply, ReplyTarget, Status, StreamedText, TransportEvent,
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
        let lines = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&lines);
        let mut writes = tokio::task::JoinSet::new();
        writes.spawn(async move {
            while let Some(write) = receiver.recv().await {
                recorded
                    .lock()
                    .push(serde_json::from_slice::<Value>(&write.line).expect("a JSON line"));
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "the acknowledgement fails only when the call under test stopped \
                              waiting for it, which is the hung-up caller its own assertions cover"
                )]
                let _ = write.ack.send(true);
            }
        });
        driver.register(connection, sender, writes);
        lines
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
        assert_eq!(*lines.lock(), [json!({ "reaction": true })]);
    }

    #[tokio::test]
    async fn every_capability_object_writes_one_line() {
        let driver = LocalDriver::default();
        let lines = connect(&driver, 7);
        let target = LivenessTarget::Local { connection: 7 };
        let text = streamed();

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
        use opentelemetry::trace::TracerProvider as _;
        use tracing::Instrument as _;
        use tracing_subscriber::prelude::*;

        let (provider, _) = crate::tests::exporting_provider();
        let _subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("local")))
            .set_default();
        let received = super::receive_span(dekopon_broker_protocol::ChatTransportKind::Local);
        let trace = received
            .in_scope(dekopon_agent::current_trace_parent)
            .unwrap()
            .trace();
        stream
            .finalize(&streaming, &OutboundReply::text("the answer"), 0)
            .instrument(received.clone())
            .await
            .expect("the line is written");
        driver
            .reply(
                &ReplyTarget::Local { connection: 7 },
                OutboundReply::text("a reply"),
            )
            .instrument(received)
            .await
            .expect("the line is written");

        let lines = lines.lock().clone();
        assert_eq!(
            lines,
            vec![
                json!({ "typing": true }),
                json!({ "status": "working" }),
                json!({ "reaction": true }),
                json!({ "progress": { "id": "m1", "text": "Working on it…", "cancel": true } }),
                json!({ "progress": { "id": "m1", "text": "Still working (15 s)…", "cancel": true } }),
                json!({ "progress": { "id": "m1", "deleted": true } }),
                json!({ "delta": { "id": "m2", "text": text.text.as_str(), "cancel": true } }),
                json!({ "delta": { "id": "m2", "text": text.text.as_str(), "cancel": true } }),
                json!({ "reply": "the answer", "id": "m2", "traceId": trace }),
                json!({ "reply": "a reply", "traceId": trace }),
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
            lines.lock().clone(),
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
                    "This subject is not listed in allowedSubjects."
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
        assert_eq!(request.place.key(), "session-7");
        assert_eq!(request.subject, SUBJECT);
        assert_eq!(
            request.via,
            CancelVia::StopReply,
            "a line in the conversation is a stop reply, not a button press"
        );

        let mut lines = BufReader::new(reader).lines();
        let acknowledgement = lines
            .next_line()
            .await
            .expect("the connection stays open")
            .expect("the acknowledgement was written");
        assert_eq!(
            serde_json::from_str::<Value>(&acknowledgement).expect("a JSON line"),
            json!({ "cancel": { "acked": true } })
        );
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
        driver.register(5, sender, tokio::task::JoinSet::new());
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
