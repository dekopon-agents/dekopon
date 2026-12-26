use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering},
};

use dekopon_agent::CancelVia;
use dekopon_broker_protocol::ChatTransportKind;
use dekopon_concurrency::{Backpressure, Permit, Refuse, Semaphore, Sender};
use dekopon_core::{AttestedSubject, Subject, SubjectError};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt as _, AsyncReadExt as _},
    net::unix::OwnedReadHalf,
    sync::oneshot,
};
use tracing::Instrument as _;

use super::{
    LocalDriver, LocalTransport, Place,
    upload::{Upload, UploadError},
    wire::{FileChunk, MAX_LINE_BYTES, Outcome, Request},
};
use crate::{
    asset::PendingAsset,
    message_status::{Tracking, TurnWatch},
    transport::{
        AckToken, CancelButton as _, CancelPress, CancelRequest, InboundMessage, LivenessTarget,
        MessageId, ReplyTarget, StopPlace, TransportEvent,
        limits::{local_and_fauxlack::MAX_TEXT_BYTES, shared::MAX_ASSETS_PER_MESSAGE},
        receive_span, record_conversation,
    },
};

#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error(
        "This line is over {} KiB. A message holds at most {} KiB of text; send longer text as a file.",
        MAX_LINE_BYTES / 1024,
        MAX_TEXT_BYTES / 1024
    )]
    LineTooLong,
    #[error("This line is blank; a request is one JSON object on a line.")]
    Blank,
    #[error("This line is not UTF-8: {0}.")]
    NotUtf8(#[from] std::str::Utf8Error),
    #[error("This line is not a request: {0}.")]
    Malformed(#[from] serde_json::Error),
    #[error("This subject is not listed in allowedSubjects. The gateway's owner can add it.")]
    NotListed(Subject),
    #[error(
        "This connection does not list exactly one person, so say who you are: --as SUBJECT, or \"subject\" in a request."
    )]
    Unnamed,
    #[error("This subject cannot use this connection: {0}.")]
    Subject(#[from] SubjectError),
    #[error("{}", render(.0))]
    Request(Vec<Problem>),
    #[error("{0}")]
    Upload(#[from] UploadError),
    #[error("The gateway is full. Try again when a running turn has ended.")]
    Busy,
}

#[derive(Debug, thiserror::Error)]
enum Problem {
    #[error(
        "The conversation's id, and its container if it has one, may hold only a-z, 0-9 and . - _ : \
         and at most 256 characters, and a thread goes in the id. Choose another name."
    )]
    Conversation,
    #[error("The text is {actual} bytes and may be at most {MAX_TEXT_BYTES}; send it as a file.")]
    TextTooLong { actual: usize },
    #[error("There are {actual} files and a message may carry at most {MAX_ASSETS_PER_MESSAGE}.")]
    TooManyFiles { actual: usize },
    #[error("{0}")]
    File(UploadError),
    #[error(
        "A stop carries no text and no files, and does not listen; send those as their own message."
    )]
    StopWithMessage,
    #[error("There is nothing to do: give text, files, listen or stop.")]
    Empty,
}

fn render(problems: &[Problem]) -> String {
    let lines: Vec<_> = problems.iter().map(ToString::to_string).collect();
    lines.join(" ")
}

impl Refusal {
    const fn reason(&self) -> &'static str {
        match self {
            Self::LineTooLong => "line-too-long",
            Self::Blank => "blank-line",
            Self::NotUtf8(_) => "not-utf8",
            Self::Malformed(_) => "malformed-request",
            Self::NotListed(_) => "subject-not-allowed",
            Self::Unnamed => "subject-missing",
            Self::Subject(_) => "subject-unusable",
            Self::Request(_) => "invalid-request",
            Self::Upload(_) => "upload",
            Self::Busy => "busy",
        }
    }

    const fn outcome(&self) -> Outcome {
        match self {
            Self::Busy => Outcome::Busy,
            Self::LineTooLong
            | Self::Blank
            | Self::NotUtf8(_)
            | Self::Malformed(_)
            | Self::NotListed(_)
            | Self::Unnamed
            | Self::Subject(_)
            | Self::Request(_)
            | Self::Upload(_) => Outcome::Refused,
        }
    }
}

struct Hangup;

enum Intake {
    Requests,
    Receiving(Box<Receiving>),
    // Chunks that follow a refused request belong to it, and that refusal answered them.
    Discarding,
}

struct Receiving {
    message: Message,
    upload: Upload,
}

struct Message {
    received: tracing::Span,
    subject: AttestedSubject,
    conversation: dekopon_broker_protocol::Conversation,
    text: String,
    place: Place,
    listen: bool,
    held: Permit,
}

pub(super) struct Connection {
    id: u64,
    transport: String,
    native: bool,
    allowed_subjects: Arc<BTreeSet<Subject>>,
    boot_nonce: String,
    inbound: Sender<TransportEvent, Backpressure>,
    driver: Arc<LocalDriver>,
    turns: Arc<Semaphore<Refuse>>,
    sequence: u64,
    intake: Intake,
}

impl Connection {
    pub(super) fn new(transport: &LocalTransport) -> Self {
        Self {
            id: transport.connections.fetch_add(1, Ordering::Relaxed),
            transport: transport.name.clone(),
            native: transport.native,
            allowed_subjects: Arc::clone(&transport.allowed_subjects),
            boot_nonce: transport.boot_nonce.clone().unwrap_or_default(),
            inbound: transport.sender.clone(),
            driver: Arc::clone(&transport.driver),
            turns: Arc::clone(&transport.turns),
            sequence: 0,
            intake: Intake::Requests,
        }
    }

    pub(super) const fn id(&self) -> u64 {
        self.id
    }

    pub(super) async fn read(&mut self, reader: OwnedReadHalf) {
        let mut reader = tokio::io::BufReader::new(reader);
        loop {
            let line = match next_line(&mut reader).await {
                Ok(line) => line,
                Err(error) => {
                    tracing::debug!(
                        event = "gateway_local_read_failed",
                        transport = %self.transport,
                        error = %error,
                        "gateway.local.read.failed"
                    );
                    return;
                }
            };
            let handled = match line {
                Line::End => {
                    if let Intake::Receiving(receiving) =
                        std::mem::replace(&mut self.intake, Intake::Discarding)
                    {
                        let missing = receiving.upload.unfinished();
                        let _hung_up = self
                            .refuse(&receiving.message.received, missing.into())
                            .await;
                    }
                    return;
                }
                Line::TooLong => {
                    self.refuse(
                        &receive_span(ChatTransportKind::Local),
                        Refusal::LineTooLong,
                    )
                    .await
                }
                Line::Text(line) => self.take(&line).await,
            };
            if let Err(Hangup) = handled {
                return;
            }
        }
    }

    async fn take(&mut self, line: &[u8]) -> Result<(), Hangup> {
        match std::mem::replace(&mut self.intake, Intake::Requests) {
            Intake::Receiving(receiving) => self.receive(receiving, line).await,
            Intake::Discarding if serde_json::from_slice::<FileChunk<'_>>(line).is_ok() => {
                self.intake = Intake::Discarding;
                Ok(())
            }
            Intake::Requests | Intake::Discarding => {
                let received = receive_span(ChatTransportKind::Local);
                match self.open(line, &received) {
                    Ok(Opened::Stop(stop)) => self.stop(stop, &received).await,
                    Ok(Opened::Message(receiving)) => self.advance(receiving).await,
                    Ok(Opened::Listen(place)) => {
                        let owed = self
                            .driver
                            .enter(self.id, &place, true)
                            .instrument(received)
                            .await;
                        drop(owed);
                        Ok(())
                    }
                    Err(refusal) => self.refuse(&received, refusal).await,
                }
            }
        }
    }

    fn open(&self, line: &[u8], received: &tracing::Span) -> Result<Opened, Refusal> {
        if line.trim_ascii().is_empty() {
            return Err(Refusal::Blank);
        }
        let request: Request = serde_json::from_str(std::str::from_utf8(line)?)?;
        let asks = request.asks();
        let subject = self.person(request.subject)?;
        let mut problems = Vec::new();
        if !request
            .conversation
            .is_canonical_for(ChatTransportKind::Local, &subject)
        {
            problems.push(Problem::Conversation);
        }
        let text = request.text.unwrap_or_default();
        if request.stop && !(text.is_empty() && request.files.is_empty() && !request.listen) {
            problems.push(Problem::StopWithMessage);
        }
        if !asks && !request.stop && !request.listen {
            problems.push(Problem::Empty);
        }
        if text.len() > MAX_TEXT_BYTES {
            problems.push(Problem::TextTooLong { actual: text.len() });
        }
        if request.files.len() > MAX_ASSETS_PER_MESSAGE {
            problems.push(Problem::TooManyFiles {
                actual: request.files.len(),
            });
        }
        let upload = Upload::new(request.files)
            .map_err(|oversized| problems.extend(oversized.into_iter().map(Problem::File)));
        let (Ok(upload), true) = (upload, problems.is_empty()) else {
            return Err(Refusal::Request(problems));
        };
        let subject = AttestedSubject::one(subject)?;
        record_conversation(received, &request.conversation);
        if request.stop {
            return Ok(Opened::Stop(CancelRequest {
                transport: self.transport.clone(),
                place: StopPlace::Conversation(request.conversation),
                subject: subject.name().canonical(),
                via: CancelVia::StopReply,
            }));
        }
        let place = self.driver.place(subject.name(), &request.conversation);
        if !asks {
            return Ok(Opened::Listen(place));
        }
        let held = self.turns.try_acquire().map_err(|error| {
            received.in_scope(|| tracing::debug!(error = %error, "gateway.local.turns"));
            Refusal::Busy
        })?;
        Ok(Opened::Message(Box::new(Receiving {
            message: Message {
                received: received.clone(),
                subject,
                conversation: request.conversation,
                text,
                place,
                listen: request.listen,
                held,
            },
            upload,
        })))
    }

    fn person(&self, named: Option<Subject>) -> Result<Subject, Refusal> {
        let mut listed = self.allowed_subjects.iter();
        match (named, listed.next(), listed.next()) {
            (None, Some(only), None) => Ok(only.clone()),
            (None, _, _) => Err(Refusal::Unnamed),
            (Some(subject), _, _) if self.allowed_subjects.contains(&subject) => Ok(subject),
            (Some(subject), _, _) => Err(Refusal::NotListed(subject)),
        }
    }

    async fn receive(&mut self, mut receiving: Box<Receiving>, line: &[u8]) -> Result<(), Hangup> {
        let chunk = match serde_json::from_slice::<FileChunk<'_>>(line) {
            Ok(chunk) => chunk,
            Err(error) => {
                let Receiving { message, upload } = *receiving;
                let refusal = upload.interrupted(error).into();
                return self.refuse(&message.received, refusal).await;
            }
        };
        match receiving.upload.write(&chunk.data).await {
            Ok(()) => self.advance(receiving).await,
            Err(error) => self.refuse(&receiving.message.received, error.into()).await,
        }
    }

    async fn advance(&mut self, mut receiving: Box<Receiving>) -> Result<(), Hangup> {
        match receiving.upload.complete().await {
            Ok(None) => {
                self.intake = Intake::Receiving(receiving);
                Ok(())
            }
            Ok(Some(files)) => self.deliver(receiving.message, files).await,
            Err(error) => self.refuse(&receiving.message.received, error.into()).await,
        }
    }

    async fn deliver(&mut self, message: Message, assets: Vec<PendingAsset>) -> Result<(), Hangup> {
        let Message {
            received,
            subject,
            conversation,
            text,
            place,
            listen,
            held,
        } = message;
        self.sequence += 1;
        let message_id = format!("{}-{}-{}", self.boot_nonce, self.id, self.sequence);
        received.record("message.id", message_id.as_str());
        let owed = self
            .driver
            .enter(self.id, &place, listen)
            .instrument(received.clone())
            .await;
        let (answer, ended) = oneshot::channel();
        self.driver
            .watch(self.id, ended, place.owe(), received.clone());
        let message = InboundMessage {
            control_text: None,
            slack_private_follow: false,
            slack_room_text: None,
            trigger_instructions: None,
            transport: self.transport.clone(),
            transport_kind: ChatTransportKind::Local,
            subject,
            conversation,
            message_id: MessageId::Native(message_id),
            text,
            assets,
            addressed: Some(true),
            mentions_only_others: false,
            thread_continuation: None,
            reply: ReplyTarget::Local {
                connection: self.id,
                place,
            },
            liveness: self.native.then_some(LivenessTarget::Local {
                connection: self.id,
            }),
            receive_span: received,
            received_at: tokio::time::Instant::now(),
            arrival: None,
            tracking: Tracking::watched(TurnWatch { answer, held }, Some(owed)),
            asset_overflow: false,
            input_refusal: None,
        };
        self.send(TransportEvent::Message(Box::new(message))).await
    }

    async fn stop(
        &mut self,
        request: CancelRequest,
        received: &tracing::Span,
    ) -> Result<(), Hangup> {
        let press = CancelPress {
            target: LivenessTarget::Local {
                connection: self.id,
            },
            subject: request.subject.clone(),
            ack: AckToken::Local,
        };
        if let Err(error) = self.driver.ack(&press).instrument(received.clone()).await {
            tracing::debug!(error = %error, "gateway.local.stop.unacknowledged");
        }
        self.send(TransportEvent::CancelRequested(request)).await
    }

    async fn send(&self, event: TransportEvent) -> Result<(), Hangup> {
        let received = event.message_span();
        self.inbound
            .send(event)
            .instrument(received)
            .await
            .map_err(|error| {
                tracing::debug!(error = %error, "gateway.local.inbound.closed");
                Hangup
            })
    }

    async fn refuse(&mut self, received: &tracing::Span, refusal: Refusal) -> Result<(), Hangup> {
        self.intake = Intake::Discarding;
        let reason = refusal.reason();
        received.in_scope(|| match &refusal {
            Refusal::NotListed(subject) => tracing::info!(
                event = "gateway_local_request_rejected",
                transport = %self.transport,
                subject = %subject,
                reason,
                "gateway.local.request.rejected"
            ),
            Refusal::LineTooLong
            | Refusal::Blank
            | Refusal::NotUtf8(_)
            | Refusal::Malformed(_)
            | Refusal::Unnamed
            | Refusal::Subject(_)
            | Refusal::Request(_)
            | Refusal::Upload(_)
            | Refusal::Busy => tracing::debug!(
                event = "gateway_local_request_rejected",
                transport = %self.transport,
                reason,
                error = %refusal,
                "gateway.local.request.rejected"
            ),
        });
        self.driver
            .close(self.id, refusal.outcome(), Some(&refusal.to_string()))
            .instrument(received.clone())
            .await
            .map_err(|error| {
                received.in_scope(|| {
                    dekopon_core::error_event!(
                        event: "gateway_reply_failed",
                        class: error.category(),
                        error: &error
                    );
                });
                Hangup
            })
    }
}

enum Opened {
    Message(Box<Receiving>),
    Listen(Place),
    Stop(CancelRequest),
}

pub(crate) enum Line {
    Text(Vec<u8>),
    TooLong,
    End,
}

pub(crate) async fn next_line(reader: &mut (impl AsyncBufRead + Unpin)) -> std::io::Result<Line> {
    let mut line = Vec::new();
    let read = reader
        .take(MAX_LINE_BYTES as u64)
        .read_until(b'\n', &mut line)
        .await?;
    if read == 0 {
        return Ok(Line::End);
    }
    if line.ends_with(b"\n") || read < MAX_LINE_BYTES {
        return Ok(Line::Text(line));
    }
    // The rest of the line is read and dropped, so the reason reaches a sender still writing it.
    loop {
        let available = reader.fill_buf().await?;
        let (consumed, ended) = match available.iter().position(|byte| *byte == b'\n') {
            Some(at) => (at + 1, true),
            None => (available.len(), available.is_empty()),
        };
        reader.consume(consumed);
        if ended {
            return Ok(Line::TooLong);
        }
    }
}
