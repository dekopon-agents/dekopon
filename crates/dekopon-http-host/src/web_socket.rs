use std::{collections::BTreeSet, sync::Arc, time::Duration};

use dekopon_capability::{WebSocketLimits, is_http_token};
use dekopon_concurrency::{Backpressure, Queue, Receiver, Sender, wait};
use dekopon_core::SecretBytes;
use futures_util::{SinkExt as _, StreamExt as _};
use reqwest::header::{HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{oneshot, watch},
    task::JoinSet,
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self as ws,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};
use tracing::Instrument as _;

use super::{
    BodyRefused, BodyReserve, BufferedHttpClient, ErrorCode, Header, HttpConstraints, HttpError,
    HttpHostCeilings, InFlight, Method, Request, RequestKind, ResponseMetadata, SentSecrets,
    http_error, map_reqwest_error, response_head_bytes, stream,
};

const CLOSE_GRACE: Duration = Duration::from_millis(500);

pub struct Opening {
    pub uri: String,
    pub headers: Vec<Header>,
    pub subprotocols: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OpenError {
    Busy,
    Failed(HttpError),
    Refused { status: u16, body: Vec<u8> },
    NotUpgraded { status: u16 },
    WrongSubprotocol { status: u16, chosen: Option<String> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    Text(String),
    Binary(Vec<u8>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CloseFrame {
    pub code: u16,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Limit {
    OpenMs,
    SilentMs,
    SentBytes,
    ReceivedBytes,
    MessageBytes,
}

impl Limit {
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::OpenMs => "maxOpenMs",
            Self::SilentMs => "maxSilentMs",
            Self::SentBytes => "maxSentBytes",
            Self::ReceivedBytes => "maxReceivedBytes",
            Self::MessageBytes => "maxMessageBytes",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Ended {
    Peer(Option<CloseFrame>),
    Lost,
    Limit(Limit),
    Protocol,
    LoginEchoed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum End {
    PeerClosed,
    ProviderClosed,
    CallEnded,
    Lost,
    Limit(Limit),
    Protocol,
    LoginEchoed,
}

impl End {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::PeerClosed => "peer-closed",
            Self::ProviderClosed => "provider-closed",
            Self::CallEnded => "call-ended",
            Self::Lost => "lost",
            Self::Limit(limit) => limit.key(),
            Self::Protocol => "protocol",
            Self::LoginEchoed => "login-echoed",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SocketEvidence {
    pub open_ms: u64,
    pub sent_bytes: u64,
    pub received_bytes: u64,
    pub end: End,
    pub close_code: Option<u16>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Sent {
    Accepted,
    ReceiveFirst,
}

impl From<HttpError> for OpenError {
    fn from(error: HttpError) -> Self {
        Self::Failed(error)
    }
}

pub(super) fn offer(
    headers: &mut HeaderMap,
    protocols: &[String],
    mut bytes: u64,
    ceilings: &HttpHostCeilings,
    grant: &HttpConstraints,
) -> Result<u64, HttpError> {
    if protocols.is_empty() {
        return Ok(bytes);
    }
    bytes += "sec-websocket-protocol: \r\n".len() as u64;
    let mut seen = BTreeSet::new();
    for protocol in protocols {
        bytes = bytes.saturating_add(protocol.len() as u64 + if seen.is_empty() { 0 } else { 2 });
        if bytes > ceilings.max_header_bytes as u64 || bytes > grant.max_request_bytes {
            return Err(http_error(
                ErrorCode::RequestTooLarge,
                "WebSocket offer exceeds the request header budget",
            ));
        }
        if !is_http_token(protocol) || !seen.insert(protocol) {
            return Err(http_error(
                ErrorCode::InvalidHeader,
                "offer distinct WebSocket subprotocol tokens",
            ));
        }
    }
    let value = HeaderValue::from_str(&protocols.join(", "))
        .map_err(|error| http_error(ErrorCode::InvalidHeader, error.to_string()))?;
    headers
        .try_insert("sec-websocket-protocol", value)
        .map_err(|error| http_error(ErrorCode::RequestTooLarge, error.to_string()))?;
    Ok(bytes)
}

struct Handshake {
    key: String,
    offered: Vec<String>,
}

impl Handshake {
    fn headers(&self, headers: &mut HeaderMap) -> Result<(), HttpError> {
        headers.insert("connection", HeaderValue::from_static("Upgrade"));
        headers.insert("upgrade", HeaderValue::from_static("websocket"));
        headers.insert("sec-websocket-version", HeaderValue::from_static("13"));
        headers.insert(
            "sec-websocket-key",
            HeaderValue::from_str(&self.key)
                .map_err(|error| http_error(ErrorCode::Internal, error.to_string()))?,
        );
        Ok(())
    }

    fn judge(self, headers: &HeaderMap) -> Result<Option<String>, OpenError> {
        let invalid = || http_error(ErrorCode::Protocol, "invalid WebSocket upgrade response");
        let single = |name| {
            let mut values = headers.get_all(name).iter();
            let first = values.next();
            if values.next().is_some() {
                return Err(invalid());
            }
            first
                .map(|v| v.to_str().map_err(|_error| invalid()))
                .transpose()
        };
        if !single("upgrade")?.is_some_and(|s| s.eq_ignore_ascii_case("websocket"))
            || !headers.get_all("connection").iter().any(|value| {
                value.to_str().is_ok_and(|s| {
                    s.split(',')
                        .any(|v| v.trim().eq_ignore_ascii_case("upgrade"))
                })
            })
            || single("sec-websocket-accept")?
                != Some(derive_accept_key(self.key.as_bytes()).as_str())
            || headers.contains_key("sec-websocket-extensions")
        {
            return Err(invalid().into());
        }
        let chosen = single("sec-websocket-protocol")?.map(str::to_owned);
        if !match &chosen {
            Some(name) => self.offered.contains(name),
            None => self.offered.is_empty(),
        } {
            return Err(OpenError::WrongSubprotocol {
                status: 101,
                chosen,
            });
        }
        Ok(chosen)
    }
}

impl BufferedHttpClient {
    pub fn set_socket_reserve(&mut self, reserve: BodyReserve) {
        self.socket_reserve = Some(reserve);
    }

    pub async fn open_socket(&mut self, opening: Opening) -> Result<Option<String>, OpenError> {
        if self.socket.is_some() {
            return Err(OpenError::Busy);
        }
        let mut request = Request {
            method: "GET".into(),
            uri: opening.uri,
            headers: opening.headers,
            body: Vec::new(),
        };
        let span = self.open_request_span(&request);
        let mut flight = InFlight::armed(&span);
        self.attempted = true;
        let index = self.evidence.len();
        let result = self
            .upgrade(&mut request, opening.subprotocols)
            .instrument(span.clone())
            .await;
        let failure = match &result {
            Err(OpenError::Failed(error)) => Err(error.clone()),
            Err(OpenError::WrongSubprotocol { .. }) => Err(http_error(
                ErrorCode::Protocol,
                "WebSocket subprotocol mismatch",
            )),
            Err(OpenError::NotUpgraded { .. }) => {
                Err(http_error(ErrorCode::Protocol, "server did not upgrade"))
            }
            Err(OpenError::Busy | OpenError::Refused { .. }) | Ok(_) => Ok(()),
        };
        self.record_request(&span, index, &request, &failure);
        flight.settle();
        result
    }

    async fn upgrade(
        &mut self,
        request: &mut Request,
        offered: Vec<String>,
    ) -> Result<Option<String>, OpenError> {
        let (mut prepared, grant, index) = self
            .authorize_request(request, RequestKind::WebSocket(&offered))
            .await?;
        let limits = grant
            .web_socket
            .ok_or_else(|| http_error(ErrorCode::Denied, "missing http.webSocket"))?;
        let maximum = usize::try_from(limits.max_message_bytes.get()).unwrap_or(usize::MAX);
        let reservation = maximum
            .checked_mul(5)
            .filter(|n| *n <= isize::MAX as usize)
            .ok_or_else(|| {
                http_error(
                    ErrorCode::RequestTooLarge,
                    "WebSocket buffers exceed address space",
                )
            })?;
        if let Some(reserve) = &self.socket_reserve {
            reserve(reservation).map_err(|BodyRefused| {
                http_error(
                    ErrorCode::Internal,
                    "WebSocket buffers exceed the host memory budget",
                )
            })?;
        }
        let handshake = Handshake {
            key: generate_key(),
            offered,
        };
        handshake.headers(&mut prepared.headers)?;
        let remaining = self.remaining()?;
        let client = self.pinned_client(&prepared, remaining)?;
        let response = client
            .get(prepared.url)
            .headers(prepared.headers)
            .timeout(remaining)
            .send()
            .await
            .map_err(map_reqwest_error)?;
        let status = response.status().as_u16();
        self.evidence[index].status = Some(status);
        let headers = response.headers();
        let size = response_head_bytes(headers, &self.ceilings, grant.max_response_bytes)?;
        self.evidence[index].response_bytes = size;
        let secrets = self.sent_secrets();
        if headers.iter().any(|(name, value)| {
            secrets.within(name.as_str().as_bytes()) || secrets.within(value.as_bytes())
        }) {
            return Err(stream::echoed().into());
        }
        if status != 101 {
            let answer = self
                .buffer_response(
                    &Method::GET,
                    response,
                    &grant,
                    index,
                    ResponseMetadata::Ordinary,
                )
                .await?;
            return Err(if status >= 300 {
                OpenError::Refused {
                    status,
                    body: answer.body,
                }
            } else {
                OpenError::NotUpgraded { status }
            });
        }
        let protocol = handshake.judge(headers)?;
        let wire = timeout(self.remaining()?, response.upgrade())
            .await
            .map_err(|elapsed| http_error(ErrorCode::Timeout, elapsed.to_string()))?
            .map_err(map_reqwest_error)?;
        self.socket = Some(
            Socket::start(
                wire,
                limits,
                index,
                request.uri.clone(),
                secrets.values().cloned().collect(),
            )
            .await,
        );
        Ok(protocol)
    }

    pub fn socket(&mut self) -> Option<&mut Socket> {
        self.socket.as_mut()
    }

    pub async fn end_socket(&mut self) {
        self.finish_socket(Stop::CallEnded).await;
    }

    pub async fn close_socket(&mut self) -> Option<Ended> {
        self.finish_socket(Stop::Provider).await
    }

    async fn finish_socket(&mut self, stop: Stop) -> Option<Ended> {
        let socket = self.socket.as_mut()?;
        socket.stop(stop);
        let ended = socket.join().await;
        let socket = self.socket.take()?;
        if let Some(finished) = socket.finished {
            self.evidence[socket.index].web_socket = Some(finished.evidence);
        }
        if ended == Ended::LoginEchoed {
            let request = Request {
                method: "GET".into(),
                uri: socket.uri,
                headers: vec![],
                body: vec![],
            };
            self.policy_violation = super::PolicyViolation::from_error(
                &stream::echoed(),
                &request,
                self.sent_secrets(),
            );
        }
        Some(ended)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Event {
    Message(Message),
    Input(Vec<u8>),
    InputEnded,
    Ended(Ended),
}

enum Stop {
    Provider,
    CallEnded,
    Limit(Limit),
}

struct Finished {
    ended: Ended,
    evidence: SocketEvidence,
}

pub struct Socket {
    index: usize,
    uri: String,
    logins: watch::Sender<Arc<[SecretBytes]>>,
    limits: WebSocketLimits,
    accepted: u64,
    outbound: Sender<Message, Backpressure>,
    inbound: Receiver<Message>,
    waiting: Option<Message>,
    stop: Option<oneshot::Sender<Stop>>,
    pump: JoinSet<Finished>,
    finished: Option<Finished>,
}

impl Socket {
    pub(super) fn note_logins(&self, sent: SentSecrets<'_>) {
        self.logins.send_replace(sent.values().cloned().collect());
    }

    async fn start<W: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        wire: W,
        limits: WebSocketLimits,
        index: usize,
        uri: String,
        secrets: Arc<[SecretBytes]>,
    ) -> Self {
        let max = usize::try_from(limits.max_message_bytes.get()).unwrap_or(usize::MAX);
        let config = WebSocketConfig::default()
            .max_message_size(Some(max))
            .max_frame_size(Some(max.max(125)))
            .read_buffer_size(max.clamp(128, 8192))
            .write_buffer_size(0)
            .max_write_buffer_size(max.saturating_add(512));
        let wire = WebSocketStream::from_raw_socket(wire, Role::Client, Some(config)).await;
        let (outbound, rx) = Queue::backpressure("websocket.send", 1);
        let (tx, inbound) = Queue::backpressure("websocket.receive", 1);
        let (stop, shutdown) = oneshot::channel();
        let (logins, secrets) = watch::channel(secrets);
        let mut pump = JoinSet::new();
        pump.spawn(
            Pump {
                limits,
                secrets,
                opened: Instant::now(),
                sent: 0,
                received: 0,
                reply_failure: None,
            }
            .run(wire, rx, tx, shutdown)
            .in_current_span(),
        );
        Self {
            index,
            uri,
            logins,
            limits,
            accepted: 0,
            outbound,
            inbound,
            waiting: None,
            stop: Some(stop),
            pump,
            finished: None,
        }
    }

    fn stop(&mut self, reason: Stop) {
        if let Some(stop) = self.stop.take() {
            // An already finished pump has the authoritative outcome.
            drop(stop.send(reason));
        }
    }

    async fn join(&mut self) -> Ended {
        if let Some(done) = &self.finished {
            return done.ended.clone();
        }
        match wait("websocket.join", self.pump.join_next()).await {
            Some(Ok(done)) => {
                let ended = done.ended.clone();
                self.finished = Some(done);
                ended
            }
            Some(Err(error)) => {
                dekopon_core::error_event!(event: "websocket_worker_failed", class: dekopon_core::TaskOutcome::from_join_error(error).category());
                Ended::Lost
            }
            None => Ended::Lost,
        }
    }

    pub async fn send(&mut self, message: Message) -> Result<Sent, Ended> {
        let len = message.bytes().len() as u64;
        if len > self.limits.max_message_bytes.get()
            || len > self.limits.max_sent_bytes.get() - self.accepted
        {
            self.stop(Stop::Limit(if len > self.limits.max_message_bytes.get() {
                Limit::MessageBytes
            } else {
                Limit::SentBytes
            }));
            return Err(self.join().await);
        }
        tokio::select! {
            biased;
            result = self.outbound.send(message) => if result.is_ok() {
                self.accepted += len;
                return Ok(Sent::Accepted);
            },
            message = self.inbound.recv(), if self.waiting.is_none() => if message.is_some() {
                self.waiting = message;
                return Ok(Sent::ReceiveFirst);
            },
            () = std::future::ready(()), if self.waiting.is_some() => return Ok(Sent::ReceiveFirst),
        }
        Err(self.join().await)
    }

    pub async fn next<E>(
        &mut self,
        input: impl Future<Output = Result<Vec<u8>, E>>,
    ) -> Result<Event, E> {
        if let Some(message) = self.waiting.take() {
            return Ok(Event::Message(message));
        }
        let read = async {
            let Ok(_slot) = self.outbound.reserve().await else {
                return std::future::pending().await;
            };
            input.await
        };
        tokio::select! {
            biased;
            message = self.inbound.recv() => if let Some(message) = message {
                return Ok(Event::Message(message));
            },
            bytes = read => {
                let bytes = bytes?;
                return Ok(if bytes.is_empty() { Event::InputEnded } else { Event::Input(bytes) });
            },
        }
        Ok(Event::Ended(self.join().await))
    }
}

impl Message {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }
}

struct Pump {
    limits: WebSocketLimits,
    secrets: watch::Receiver<Arc<[SecretBytes]>>,
    opened: Instant,
    sent: u64,
    received: u64,
    reply_failure: Option<Ended>,
}

fn wire_error(error: &ws::Error) -> Ended {
    match error {
        ws::Error::Capacity(_) => Ended::Limit(Limit::MessageBytes),
        ws::Error::Protocol(ws::error::ProtocolError::ResetWithoutClosingHandshake)
        | ws::Error::Io(_)
        | ws::Error::ConnectionClosed
        | ws::Error::AlreadyClosed => Ended::Lost,
        ws::Error::Tls(_)
        | ws::Error::Protocol(_)
        | ws::Error::WriteBufferFull(_)
        | ws::Error::Utf8(_)
        | ws::Error::AttackAttempt
        | ws::Error::Url(_)
        | ws::Error::Http(_)
        | ws::Error::HttpFormat(_) => Ended::Protocol,
    }
}

impl Pump {
    async fn run<W: AsyncRead + AsyncWrite + Unpin>(
        mut self,
        wire: WebSocketStream<W>,
        outbound: Receiver<Message>,
        inbound: Sender<Message, Backpressure>,
        stop: oneshot::Receiver<Stop>,
    ) -> Finished {
        use tracing::instrument::WithSubscriber as _;
        // Tungstenite logs raw frames even before the credential scan.
        let (ended, end) = self
            .exchange(wire, outbound, inbound, stop)
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await;
        let evidence = SocketEvidence {
            open_ms: u64::try_from(self.opened.elapsed().as_millis()).unwrap_or(u64::MAX),
            sent_bytes: self.sent,
            received_bytes: self.received,
            end,
            close_code: match &ended {
                Ended::Peer(frame) => frame.as_ref().map(|frame| frame.code),
                Ended::Lost | Ended::Protocol | Ended::LoginEchoed | Ended::Limit(_) => None,
            },
        };
        tracing::info!(target:"dekopon_http_host::audit", {audit.event = "accounting.http.websocket",
            websocket.open_ms = evidence.open_ms, websocket.sent_bytes = evidence.sent_bytes,
            websocket.received_bytes = evidence.received_bytes, websocket.close_code = evidence.close_code,
            websocket.reply_failure = ?self.reply_failure, outcome = end.label()}, "accounting.http.websocket");
        Finished { ended, evidence }
    }

    async fn exchange<W: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        wire: WebSocketStream<W>,
        mut outbound: Receiver<Message>,
        inbound: Sender<Message, Backpressure>,
        mut stop: oneshot::Receiver<Stop>,
    ) -> (Ended, End) {
        let (mut sink, mut source) = wire.split();
        let mut tail = Vec::new();
        let open = Duration::from_millis(self.limits.max_open_ms.get());
        let silence = Duration::from_millis(self.limits.max_silent_ms.get());
        let mut last = self.opened;
        let mut flushing = None;
        let mut closing = None;
        let mut close_sent = false;
        let ended = loop {
            if self.opened.elapsed() >= open {
                break Ended::Limit(Limit::OpenMs);
            }
            if last.elapsed() >= silence {
                break Ended::Limit(Limit::SilentMs);
            }
            let read = async {
                let slot = if closing.is_none() {
                    Some(inbound.reserve().await)
                } else {
                    None
                };
                (slot, source.next().await)
            };
            tokio::select! {
                reason = &mut stop, if closing.is_none() => match reason {
                    Ok(Stop::CallEnded) | Err(_) => return (Ended::Lost, End::CallEnded),
                    Ok(Stop::Limit(limit)) => break Ended::Limit(limit),
                    Ok(Stop::Provider) => {
                        closing = Some(Instant::now());
                        outbound.close();
                    }
                },
                () = tokio::time::sleep(open.saturating_sub(self.opened.elapsed())) => break Ended::Limit(Limit::OpenMs),
                () = tokio::time::sleep(silence.saturating_sub(last.elapsed())) => break Ended::Limit(Limit::SilentMs),
                () = sleep_until(closing.unwrap_or(self.opened) + CLOSE_GRACE), if closing.is_some() => break Ended::Lost,
                result = sink.flush(), if flushing.is_some() => {
                    if let Err(error) = result { break wire_error(&error); }
                    if let Some(size) = flushing.take() {
                        self.sent += size;
                        last = Instant::now();
                    }
                }
                next = outbound.recv(), if flushing.is_none() && !close_sent => {
                    let frame = if let Some(message) = next {
                        flushing = Some(message.bytes().len() as u64);
                        match message {
                            Message::Binary(bytes) => ws::Message::Binary(bytes.into()),
                            Message::Text(text) => ws::Message::Text(text.into()),
                        }
                    } else {
                        flushing = Some(0);
                        close_sent = true;
                        ws::Message::Close(Some(ws::protocol::CloseFrame {
                            code: ws::protocol::frame::coding::CloseCode::Normal,
                            reason: "".into(),
                        }))
                    };
                    if let Err(error) = sink.feed(frame).await { break wire_error(&error); }
                }
                (slot, next) = read => {
                    let frame = match next {
                        Some(Ok(frame)) => frame,
                        Some(Err(error)) => break wire_error(&error),
                        None => break Ended::Lost,
                    };
                    let bytes = match &frame {
                        ws::Message::Text(text) => text.as_bytes(),
                        ws::Message::Binary(bytes) => bytes.as_ref(),
                        ws::Message::Close(frame) => frame.as_ref().map_or(&[][..], |frame| frame.reason.as_bytes()),
                        ws::Message::Ping(_) | ws::Message::Pong(_) | ws::Message::Frame(_) => continue,
                    };
                    let logins = Arc::clone(&self.secrets.borrow());
                    if !logins.is_empty() {
                        let secrets = SentSecrets { credential: None, earlier: &logins };
                        let Some(consumed) = secrets.scan_stream_chunk(&mut tail, bytes, secrets.overlap()) else {
                            break Ended::LoginEchoed;
                        };
                        tail.drain(..consumed);
                    }
                    if let ws::Message::Close(frame) = frame {
                        match timeout(CLOSE_GRACE, sink.flush()).await {
                            Ok(Ok(())) => (),
                            Ok(Err(error)) => self.reply_failure = Some(wire_error(&error)),
                            Err(_) => self.reply_failure = Some(Ended::Lost),
                        }
                        break Ended::Peer(frame.map(|f| CloseFrame {
                            code: f.code.into(),
                            reason: f.reason.to_string(),
                        }));
                    }
                    if bytes.len() as u64 > self.limits.max_received_bytes.get() - self.received {
                        break Ended::Limit(Limit::ReceivedBytes);
                    }
                    self.received += bytes.len() as u64;
                    last = Instant::now();
                    if let Some(Ok(slot)) = slot {
                        slot.send(match frame {
                            ws::Message::Binary(bytes) => Message::Binary(bytes.to_vec()),
                            ws::Message::Text(text) => Message::Text(text.to_string()),
                            ws::Message::Ping(_) | ws::Message::Pong(_) | ws::Message::Close(_) | ws::Message::Frame(_) => break Ended::Protocol,
                        });
                    }
                }
            }
        };
        let end = match &ended {
            Ended::Peer(_) | Ended::Lost if closing.is_some() => End::ProviderClosed,
            Ended::Peer(_) => End::PeerClosed,
            Ended::Lost => End::Lost,
            Ended::Limit(limit) => End::Limit(*limit),
            Ended::Protocol => End::Protocol,
            Ended::LoginEchoed => End::LoginEchoed,
        };
        (ended, end)
    }
}

#[cfg(test)]
mod tests;
