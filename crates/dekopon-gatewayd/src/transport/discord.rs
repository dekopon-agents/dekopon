mod missed;

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use dekopon_agent::{CancelVia, CommandWord, ToolOutcome};
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::{AttestedSubject, Redacted, Subject};
use futures_util::{SinkExt as _, StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use serde_json::{Value, json};
use tokio::{net::TcpStream, time::Instant};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};
use tracing::{Instrument as _, Span};

use super::{SeenIds, catchup, marks};

use crate::{
    asset::{AssetSourceRef, PendingAsset},
    config::DISCORD_ENDPOINT,
    progress::{ProgressDetail, ProgressText},
    transport::{
        AckToken, Arrival, AssetFetcher, CancelButton, CancelPress, CancelRequest, ChatDriver,
        ChatTransport, InboundMessage, InboundReaction, InputRefusal, LinkPreviews, LivenessTarget,
        MessageId, MessageRef, OutboundReply, ProgressLimits, ProgressMessage, RateLimitRetry,
        ReplyTarget, SteerAck, StopPlace, StreamLimits, StreamedText, TextStream, TextUnit,
        TransportError, TransportEvent, TransportIdentity, TypingLease, asset_buffer,
        bound_inbound, credential_client, floor_boundary, jitter_below,
        limits::discord::{
            ATTACHMENTS_PER_REPLY, MAX_ATTACHMENTS, MAX_DESCRIPTION, MAX_MESSAGE_CHARS,
        },
        receipt::{Part, Receipt, Sending},
        receive_span, record_conversation, reserve_for_chunk, retry_after_from_body, split_answer,
        split_message,
    },
};

const API_VERSION: u8 = 10;
const INTENTS: u64 = (1 << 9) | (1 << 12);
const MESSAGE_CONTENT_INTENT: u64 = 1 << 15;
const DEDUP_CAPACITY: usize = 4096;
pub(super) const READBACK_ROWS: usize = catchup::PAGES * missed::PAGE_SIZE;
const CHANNEL_SHAPE_CAPACITY: usize = 512;
const GUILD_ROLE_CAPACITY: usize = 128;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
const CHANNEL_LOOKUP_BUDGET: Duration = Duration::from_secs(6);
const MAX_WAITING_MESSAGES: usize = 32;
const REPLY_MESSAGE_TYPE: u64 = 19;
const MAX_ATTACHMENT_NAME_BYTES: usize = 128;
const IDENTIFY_INTERVAL: Duration = Duration::from_secs(5);
const REST_TIMEOUT: Duration = Duration::from_secs(30);
const LIVENESS_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const TYPING_REFRESH_INTERVAL: Duration = Duration::from_secs(8);
const MAX_REST_COOLDOWN: Duration = Duration::from_secs(300);
const MIN_EDIT_INTERVAL: Duration = Duration::from_secs(2);
const ANSWER_COLOR: u32 = 0xf28c28;
const LIVE_LINES: usize = 5;
const LIVE_CHARS: usize = 320;
const LIVENESS_REACTION: &str = "🍊";
const CANCEL_CUSTOM_ID_PREFIX: &str = "stop:";
const MAX_INTERACTION_TOKEN_BYTES: usize = 256;
const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(30);
const MAX_REST_COOLDOWN_WAITS: u8 = 2;

const DISCORD_CDN_HOSTS: [&str; 2] = ["cdn.discordapp.com", "media.discordapp.net"];
const FATAL_GATEWAY_CLOSE_CODES: [u16; 5] = [4004, 4010, 4011, 4012, 4013];
const DISALLOWED_INTENTS_CLOSE_CODE: u16 = 4014;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type ChannelLookup = BoxFuture<'static, (String, Option<ChannelShape>)>;

pub(crate) struct DiscordTransport {
    name: String,
    endpoint: String,
    token: Redacted<String>,
    http: reqwest::Client,
    driver: Arc<DiscordDriver>,
    gateway_url: Option<String>,
    session_starts: Option<SessionStarts>,
    socket: Option<Socket>,
    identity: TransportIdentity,
    sequence: Option<u64>,
    session_id: Option<String>,
    resume_gateway_url: Option<String>,
    heartbeat_interval: Option<Duration>,
    next_heartbeat: Option<Instant>,
    heartbeat_acked: bool,
    last_identify: Option<Instant>,
    message_content: MessageContent,
    channels: Lookups<ChannelShape>,
    resolving: FuturesUnordered<ChannelLookup>,
    waiting: HashMap<String, Vec<(String, DiscordMessage)>>,
    bot_roles: Lookups<BotRole>,
    pending: VecDeque<Pending>,
    seen: SeenIds,
    look: Option<catchup::Look<missed::Chat>>,
    mark_flush: Option<BoxFuture<'static, ()>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MessageContent {
    Withheld,
    Requested,
}

impl MessageContent {
    const fn intents(self) -> u64 {
        match self {
            Self::Withheld => INTENTS,
            Self::Requested => INTENTS | MESSAGE_CONTENT_INTENT,
        }
    }
}

#[derive(Clone, Copy)]
struct SessionStarts {
    remaining: u64,
    reset_at: Instant,
}

impl SessionStarts {
    // Discord resets the bot token when the limit is hit and does not say which login hits it, so
    // the last one is never sent.
    fn check(&self) -> Result<(), TransportError> {
        if self.remaining > 1 {
            Ok(())
        } else {
            Err(TransportError::SessionStartLimit {
                resets_in: self.reset_at.saturating_duration_since(Instant::now()),
            })
        }
    }
}

#[derive(Debug)]
enum PumpResult {
    Idle,
    Ready,
    Event(Pending),
}

#[derive(Debug)]
enum Pending {
    Message(Routed),
    Event(TransportEvent),
}

#[derive(Clone, Copy)]
enum Phase {
    Opening,
    Serving,
}

enum Routing<'a> {
    Live,
    History {
        conversation: &'a Conversation,
        role: Option<&'a BotRole>,
    },
}

struct DiscordMessage {
    user_id: String,
    channel_id: String,
    message_id: u64,
    text: String,
    control_text: Option<String>,
    assets: Vec<PendingAsset>,
    asset_overflow: bool,
    input_refusal: Option<InputRefusal>,
    addressed: bool,
    mentions_only_others: bool,
    received: Span,
    arrival: Option<Arrival>,
    unresolved_role: Option<UnresolvedRole>,
}

#[derive(Debug)]
struct Routed {
    message: Box<InboundMessage>,
    unresolved_role: Option<UnresolvedRole>,
}

#[derive(Debug)]
struct UnresolvedRole {
    mentioned: Vec<String>,
    own: String,
    quote: Option<String>,
}

impl Routed {
    fn resolve_role(&mut self, role: &BotRole, bot: Option<&str>) {
        let Some(unresolved) = self.unresolved_role.take() else {
            return;
        };
        if let BotRole::Managed { id } = role
            && unresolved.mentioned.contains(id)
        {
            self.message.addressed = Some(true);
            self.message.mentions_only_others = false;
            (self.message.text, self.message.control_text) =
                words(&unresolved.own, unresolved.quote.as_deref(), Some(id), bot);
        }
    }
}

fn words(
    own: &str,
    quote: Option<&str>,
    role: Option<&str>,
    bot: Option<&str>,
) -> (String, Option<String>) {
    let own = match (role, bot) {
        (Some(role), Some(bot)) => {
            std::borrow::Cow::Owned(own.replace(&format!("<@&{role}>"), &format!("<@{bot}>")))
        }
        (None, _) | (Some(_), None) => std::borrow::Cow::Borrowed(own),
    };
    // The quote stays out of the control text, so "stop" as a reply is still only a stop word.
    match quote {
        None => (bound_inbound(&own), None),
        Some(quote) if own.trim().is_empty() => (bound_inbound(quote), Some(String::new())),
        Some(quote) => (
            bound_inbound(&format!("{own}\n{quote}")),
            Some(bound_inbound(&own)),
        ),
    }
}

#[derive(Default)]
struct Content<'a> {
    own: &'a str,
    quote: Option<String>,
    assets: Vec<PendingAsset>,
    asset_overflow: bool,
}

enum Quoted<'a> {
    Reply(&'a Value),
    ReplyToDeleted,
    ReplyToUnavailable,
    Forward(&'a Value),
}

impl<'a> Quoted<'a> {
    fn of(message: &'a Value, bot: Option<&str>) -> Option<Self> {
        if let Some(snapshot) = forwarded(message) {
            return Some(Self::Forward(snapshot));
        }
        if message["type"].as_u64() != Some(REPLY_MESSAGE_TYPE) {
            return None;
        }
        match message.get("referenced_message") {
            None => Some(Self::ReplyToUnavailable),
            Some(Value::Null) => Some(Self::ReplyToDeleted),
            // The chat already holds the agent's own answers.
            Some(original) if bot.is_some() && original["author"]["id"].as_str() == bot => None,
            Some(original) => Some(Self::Reply(original)),
        }
    }

    fn body(&self) -> Option<&'a Value> {
        match self {
            Self::Reply(original) => Some(forwarded(original).unwrap_or(original)),
            Self::Forward(snapshot) => Some(snapshot),
            Self::ReplyToDeleted | Self::ReplyToUnavailable => None,
        }
    }

    fn block(&self) -> String {
        let label = |value: &Value| match value.as_str() {
            None | Some("") => "unavailable".to_owned(),
            Some(_) => value.to_string(),
        };
        let (opening, closing) = match self {
            Self::Reply(original) => (
                format!(
                    "[quoted Discord message, which this one replies to — author: {}; author id: {}]",
                    label(&original["author"]["username"]),
                    label(&original["author"]["id"])
                ),
                "[/quoted Discord message]",
            ),
            Self::ReplyToDeleted => (
                "[quoted Discord message, which this one replies to — it is gone]".to_owned(),
                "[/quoted Discord message]",
            ),
            Self::ReplyToUnavailable => (
                "[quoted Discord message, which this one replies to — it is unavailable]"
                    .to_owned(),
                "[/quoted Discord message]",
            ),
            Self::Forward(_) => (
                "[quoted Discord forward — author: unavailable]".to_owned(),
                "[/quoted Discord forward]",
            ),
        };
        let body = match self {
            Self::Reply(original) => forwarded(original)
                .map(|snapshot| Self::Forward(snapshot).block())
                .or_else(|| quoted_text(original)),
            Self::Forward(snapshot) => quoted_text(snapshot),
            Self::ReplyToDeleted | Self::ReplyToUnavailable => None,
        };
        match body {
            Some(body) => format!("{opening}\n{body}\n{closing}"),
            None => format!("{opening}\n{closing}"),
        }
    }
}

fn forwarded(message: &Value) -> Option<&Value> {
    Some(&message["message_snapshots"][0]["message"]).filter(|snapshot| snapshot.is_object())
}

fn quoted_text(message: &Value) -> Option<String> {
    if is_blank(message) {
        return Some("[quoted content unavailable]".to_owned());
    }
    message["content"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .map(str::to_owned)
}

fn is_blank(message: &Value) -> bool {
    message["content"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .is_empty()
        && attachment_count(message) == 0
}

fn attachment_count(message: &Value) -> usize {
    message["attachments"].as_array().map_or(0, Vec::len)
}

const SNOWFLAKE_LOW_BITS: u32 = 22;

pub(super) fn snowflake_time(id: u64) -> SystemTime {
    const DISCORD_EPOCH_MS: u64 = 1_420_070_400_000;
    SystemTime::UNIX_EPOCH + Duration::from_millis((id >> SNOWFLAKE_LOW_BITS) + DISCORD_EPOCH_MS)
}

pub(super) fn snowflake_before(cutoff: SystemTime) -> u64 {
    let Ok(since_epoch) = cutoff.duration_since(snowflake_time(0)) else {
        return 0;
    };
    let first_ms = since_epoch.as_nanos().div_ceil(1_000_000);
    u64::try_from((first_ms << SNOWFLAKE_LOW_BITS).saturating_sub(1)).unwrap_or(u64::MAX)
}

fn arrival(message_id: &str, received: Instant) -> Option<Arrival> {
    Arrival::new(
        snowflake_time(message_id.parse().ok()?)
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()?,
        received,
    )
}

impl DiscordTransport {
    pub(crate) fn new(
        name: String,
        endpoint: String,
        token: String,
        message_content: MessageContent,
    ) -> Result<Self, TransportError> {
        let http = client()?;
        let production = endpoint == DISCORD_ENDPOINT;
        Ok(Self {
            name: name.clone(),
            endpoint: endpoint.clone(),
            token: Redacted::new(token.clone()),
            http: http.clone(),
            driver: Arc::new(DiscordDriver {
                marks: Arc::new(marks::Marks::new(marks::Service::Discord, &name)),
                endpoint,
                token: Redacted::new(token),
                http,
                production,
                rest_cooldowns: dekopon_concurrency::Mutex::new(
                    "discord.rest_cooldowns",
                    Cooldowns::default(),
                ),
            }),
            gateway_url: None,
            session_starts: None,
            socket: None,
            identity: TransportIdentity::default(),
            sequence: None,
            session_id: None,
            resume_gateway_url: None,
            heartbeat_interval: None,
            next_heartbeat: None,
            heartbeat_acked: true,
            last_identify: None,
            message_content,
            channels: Lookups::new(CHANNEL_SHAPE_CAPACITY),
            resolving: FuturesUnordered::new(),
            waiting: HashMap::new(),
            bot_roles: Lookups::new(GUILD_ROLE_CAPACITY),
            pending: VecDeque::new(),
            seen: SeenIds::new(DEDUP_CAPACITY),
            look: None,
            mark_flush: None,
        })
    }

    async fn discover(&mut self) -> Result<(), TransportError> {
        let response = self
            .http
            .get(format!("{}/api/v{API_VERSION}/gateway/bot", self.endpoint))
            .header("authorization", format!("Bot {}", self.token.expose()))
            .send()
            .await
            .map_err(super::request_failed)?;
        let body = decode(response).await?;
        let gateway = body["url"].as_str().ok_or(TransportError::Response)?;
        // Validate the gateway URL before retaining it, since the bot token is sent to it on
        // Identify and Resume.
        let gateway = gateway_url(gateway, self.endpoint == DISCORD_ENDPOINT)?;
        let limit = &body["session_start_limit"];
        let remaining = limit["remaining"]
            .as_u64()
            .ok_or(TransportError::Response)?;
        let reset_after = limit["reset_after"]
            .as_u64()
            .ok_or(TransportError::Response)?;
        let max_concurrency = limit["max_concurrency"]
            .as_u64()
            .ok_or(TransportError::Response)?;
        if max_concurrency == 0 {
            return Err(TransportError::Response);
        }
        self.gateway_url = Some(gateway);
        self.session_starts = Some(SessionStarts {
            remaining,
            reset_at: Instant::now() + Duration::from_millis(reset_after),
        });
        Ok(())
    }

    async fn open(&mut self) -> Result<(), TransportError> {
        if self.gateway_url.is_none() || self.session_starts.is_none() {
            self.discover().await?;
        }
        let resuming = self.session_id.is_some() && self.sequence.is_some();
        if !resuming {
            self.clear_session();
            // Identify throttling is checked before opening the socket so a throttled attempt never
            // leaves a live connection without a heartbeat loop.
            self.prepare_identify().await?;
        }
        let raw_url = if resuming {
            self.resume_gateway_url
                .as_deref()
                .or(self.gateway_url.as_deref())
        } else {
            self.gateway_url.as_deref()
        }
        .ok_or(TransportError::Response)?;
        let url = gateway_url(raw_url, self.endpoint == DISCORD_ENDPOINT)?;
        let (socket, _) = tokio_tungstenite::connect_async(&url)
            .await
            .map_err(|source| TransportError::Request(Box::new(source)))?;
        self.socket = Some(socket);
        self.heartbeat_interval = None;
        self.next_heartbeat = None;
        self.heartbeat_acked = true;

        loop {
            let Some(frame) = self.read_payload(Phase::Opening).await? else {
                continue;
            };
            if frame["op"].as_u64() == Some(10) {
                self.configure_heartbeat(&frame["d"])?;
                break;
            }
        }

        if resuming {
            let payload = json!({
                "op": 6,
                "d": {
                    "token": self.token.expose(),
                    "session_id": self.session_id,
                    "seq": self.sequence,
                }
            });
            self.send(payload).await?;
        } else {
            self.consume_identify()?;
            let payload = json!({
                "op": 2,
                "d": {
                    "token": self.token.expose(),
                    "intents": self.message_content.intents(),
                    "properties": {
                        "os": std::env::consts::OS,
                        "browser": "dekopon-gatewayd",
                        "device": "dekopon-gatewayd",
                    }
                }
            });
            self.send(payload).await?;
        }

        loop {
            match self.pump(Phase::Opening).await? {
                PumpResult::Ready => {
                    let opened = (SystemTime::now(), Instant::now());
                    let bot = self
                        .identity
                        .user_id
                        .as_deref()
                        .ok_or(TransportError::Response)?;
                    let saved = self.driver.marks.snapshot_for_look(bot, opened);
                    self.look = Some(catchup::Look::open(
                        self.look.take(),
                        saved,
                        opened,
                        &self.name,
                        bot,
                    ));
                    return Ok(());
                }
                PumpResult::Event(event) => self.pending.push_back(event),
                PumpResult::Idle => {}
            }
        }
    }

    async fn prepare_identify(&mut self) -> Result<(), TransportError> {
        let now = Instant::now();
        if self
            .session_starts
            .is_some_and(|limit| now >= limit.reset_at)
        {
            self.discover().await?;
        }
        self.session_starts
            .ok_or(TransportError::Response)?
            .check()?;
        if let Some(previous) = self.last_identify {
            let next = previous + IDENTIFY_INTERVAL;
            if next > now {
                tokio::time::sleep_until(next).await;
            }
        }
        Ok(())
    }

    fn consume_identify(&mut self) -> Result<(), TransportError> {
        let Some(limit) = &mut self.session_starts else {
            return Err(TransportError::Response);
        };
        limit.check()?;
        limit.remaining -= 1;
        self.last_identify = Some(Instant::now());
        Ok(())
    }

    fn configure_heartbeat(&mut self, hello: &Value) -> Result<(), TransportError> {
        let milliseconds = hello["heartbeat_interval"]
            .as_u64()
            .ok_or(TransportError::Response)?;
        if milliseconds == 0 {
            return Err(TransportError::Response);
        }
        let interval = Duration::from_millis(milliseconds);
        let jitter = Duration::from_millis(jitter_below(milliseconds));
        self.heartbeat_interval = Some(interval);
        self.next_heartbeat = Some(Instant::now() + jitter);
        self.heartbeat_acked = true;
        Ok(())
    }

    async fn read_payload(&mut self, phase: Phase) -> Result<Option<Value>, TransportError> {
        loop {
            let frame = if let Some(deadline) = self.next_heartbeat {
                let result = {
                    let socket = self.socket.as_mut().ok_or(TransportError::Closed)?;
                    tokio::select! {
                        result = tokio::time::timeout_at(deadline, socket.next()) => result,
                        released = async {
                            match &mut self.look {
                                Some(look) => look.next(&self.driver, &mut self.bot_roles).await,
                                None => std::future::pending().await,
                            }
                        }, if matches!(phase, Phase::Serving) => {
                            self.release_look(released).await;
                            return Ok(None);
                        }
                        () = self.driver.marks.flush_on_change(&mut self.mark_flush) => {
                            return Ok(None);
                        }
                        Some((channel, shape)) = self.resolving.next() => {
                            self.finish_lookup(channel, shape)?;
                            return Ok(None);
                        }
                    }
                };
                match result {
                    Ok(frame) => frame,
                    Err(_) => {
                        if !self.heartbeat_acked {
                            return Err(TransportError::Closed);
                        }
                        self.send_heartbeat().await?;
                        if let Some(interval) = self.heartbeat_interval {
                            self.next_heartbeat = Some(Instant::now() + interval);
                        }
                        continue;
                    }
                }
            } else {
                self.socket
                    .as_mut()
                    .ok_or(TransportError::Closed)?
                    .next()
                    .await
            };

            match frame {
                Some(Ok(Message::Text(text))) => {
                    return serde_json::from_str::<Value>(&text)
                        .map(Some)
                        .map_err(TransportError::MalformedResponse);
                }
                Some(Ok(Message::Ping(payload))) => {
                    self.socket
                        .as_mut()
                        .ok_or(TransportError::Closed)?
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|source| TransportError::Request(Box::new(source)))?;
                }
                Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Binary(_))) => return Err(TransportError::Response),
                Some(Ok(Message::Close(frame))) => {
                    if let Some(frame) = frame {
                        let code = u16::from(frame.code);
                        if matches!(code, 4007 | 4009) {
                            self.clear_session();
                        }
                        if code == DISALLOWED_INTENTS_CLOSE_CODE {
                            return Err(TransportError::DisallowedIntents);
                        }
                        if FATAL_GATEWAY_CLOSE_CODES.contains(&code) {
                            return Err(TransportError::Service {
                                code: dekopon_core::RemoteText::numbered(
                                    "gateway-close-",
                                    i64::from(code),
                                ),
                            });
                        }
                    }
                    return Err(TransportError::Closed);
                }
                Some(Err(source)) => {
                    return Err(TransportError::Request(Box::new(source)));
                }
                None => return Err(TransportError::Closed),
            }
        }
    }

    async fn pump(&mut self, phase: Phase) -> Result<PumpResult, TransportError> {
        let Some(frame) = self.read_payload(phase).await? else {
            return Ok(PumpResult::Idle);
        };
        match frame["op"].as_u64().ok_or(TransportError::Response)? {
            0 => {
                if let Some(sequence) = frame["s"].as_u64() {
                    self.sequence = Some(sequence);
                }
                let event = frame["t"].as_str().ok_or(TransportError::Response)?;
                match event {
                    "READY" => {
                        let data = &frame["d"];
                        let session_id = data["session_id"]
                            .as_str()
                            .ok_or(TransportError::Response)?;
                        let resume = data["resume_gateway_url"]
                            .as_str()
                            .ok_or(TransportError::Response)?;
                        let user_id = data["user"]["id"]
                            .as_str()
                            .ok_or(TransportError::Response)?;
                        if !is_snowflake(user_id) {
                            return Err(TransportError::Response);
                        }
                        self.resume_gateway_url =
                            Some(gateway_url(resume, self.endpoint == DISCORD_ENDPOINT)?);
                        self.session_id = Some(session_id.to_owned());
                        self.identity = TransportIdentity {
                            user_id: Some(user_id.to_owned()),
                            // Discord mentions are identifier-based and the structured mentions
                            // array is authoritative; a mutable display name is never used as a
                            // fallback.
                            handle: None,
                        };
                        Ok(PumpResult::Ready)
                    }
                    "RESUMED" => Ok(PumpResult::Ready),
                    "MESSAGE_CREATE" => {
                        let received = receive_span(ChatTransportKind::Discord);
                        let routed = self
                            .routable_with(&frame["d"], &received, Routing::Live)
                            .instrument(received.clone())
                            .await?;
                        Ok(match routed {
                            Some(message) => PumpResult::Event(Pending::Message(message)),
                            None => PumpResult::Idle,
                        })
                    }
                    // The cancel-button acknowledgment must happen before the event reaches the
                    // routing loop, since that handoff blocks on a bounded queue and Discord fails
                    // the interaction after three seconds.
                    "INTERACTION_CREATE" => {
                        let received = receive_span(ChatTransportKind::Discord);
                        let press =
                            received.in_scope(|| self.cancel_press(&frame["d"], &received))?;
                        let Some((press, request)) = press else {
                            return Ok(PumpResult::Idle);
                        };
                        let driver = Arc::clone(&self.driver);
                        if let Err(error) = driver.ack(&press).instrument(received).await {
                            tracing::debug!(
                                event = "gateway_cancel_ack_failed",
                                transport = %self.name,
                                category = error.category(),
                                "gateway.cancel.ack.failed"
                            );
                        }
                        Ok(PumpResult::Event(Pending::Event(
                            TransportEvent::CancelRequested(request),
                        )))
                    }
                    _ => Ok(PumpResult::Idle),
                }
            }
            1 => {
                self.send_heartbeat().await?;
                if let Some(interval) = self.heartbeat_interval {
                    self.next_heartbeat = Some(Instant::now() + interval);
                }
                Ok(PumpResult::Idle)
            }
            7 => Err(TransportError::Closed),
            9 => {
                if frame["d"].as_bool() != Some(true) {
                    self.clear_session();
                }
                let seconds = 1 + jitter_below(5);
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                Err(TransportError::Closed)
            }
            10 => {
                self.configure_heartbeat(&frame["d"])?;
                Ok(PumpResult::Idle)
            }
            11 => {
                self.heartbeat_acked = true;
                Ok(PumpResult::Idle)
            }
            _ => Ok(PumpResult::Idle),
        }
    }

    async fn send_heartbeat(&mut self) -> Result<(), TransportError> {
        self.send(json!({ "op": 1, "d": self.sequence })).await?;
        self.heartbeat_acked = false;
        Ok(())
    }

    async fn send(&mut self, value: Value) -> Result<(), TransportError> {
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing a serde_json::Value cannot fail: it holds no non-string map keys \
                      and serde_json::Number rejects non-finite floats"
        )]
        let encoded = serde_json::to_string(&value).map_err(|_| TransportError::Response)?;
        self.socket
            .as_mut()
            .ok_or(TransportError::Closed)?
            .send(Message::text(encoded))
            .await
            .map_err(|source| TransportError::Request(Box::new(source)))
    }

    fn dropped(&self, received: &Span, reason: DropReason, origin: Option<(&str, &str)>) {
        let mention_roles = match reason {
            DropReason::ContentWithheld { mention_roles } => Some(mention_roles),
            DropReason::MessageType
            | DropReason::BotAuthored
            | DropReason::MalformedEnvelope
            | DropReason::SelfAuthored
            | DropReason::ConversationUnresolved => None,
        };
        let why = reason.as_str();
        received.record("drop.reason", why);
        received.record("mention.roles", mention_roles);
        let sender = origin.and_then(|(user, _)| Subject::discord_user(user).ok());
        let subject = sender.as_ref().map(tracing::field::display);
        let channel = origin.map(|(_, channel)| channel);
        let transport = self.name.as_str();
        match reason {
            DropReason::MessageType | DropReason::BotAuthored | DropReason::SelfAuthored => {
                tracing::debug!(
                    target: "dekopon_gatewayd::audit",
                    { audit.event = "gateway.message.dropped",
                    drop.reason = why,
                    transport,
                    subject,
                    channel, },
                    "gateway.message.dropped"
                );
            }
            DropReason::MalformedEnvelope
            | DropReason::ContentWithheld { .. }
            | DropReason::ConversationUnresolved => {
                tracing::info!(
                    target: "dekopon_gatewayd::audit",
                    { audit.event = "gateway.message.dropped",
                    drop.reason = why,
                    transport,
                    subject,
                    channel,
                    mention.roles = mention_roles, },
                    "gateway.message.dropped"
                );
            }
        }
    }

    async fn release_look(&mut self, released: catchup::Released<Conversation, Routed>) {
        let catchup::Released {
            chat,
            history,
            live,
            opened,
        } = released;
        let role = match &history {
            Some((conversation, _)) => conversation
                .container
                .as_deref()
                .and_then(|guild| self.bot_roles.get(guild)),
            None => {
                let guild = live.iter().find_map(|routed| {
                    routed.unresolved_role.as_ref()?;
                    routed.message.conversation.container.as_deref()
                });
                match guild {
                    Some(guild) => self.bot_role(guild).await,
                    None => None,
                }
            }
        };
        let mut lines = Vec::new();
        for mut routed in live {
            let missed = routed
                .message
                .tracking
                .line()
                .and_then(|line| line.sent())
                .is_some_and(|sent| sent <= opened.0);
            if routed.unresolved_role.is_some() {
                if let Some(role) = &role {
                    routed.resolve_role(role, self.identity.user_id.as_deref());
                } else if missed && routed.message.addressed != Some(true) {
                    continue;
                }
                if !self.keep_id(&routed) {
                    continue;
                }
            }
            let message = *routed.message;
            if missed {
                message
                    .tracking
                    .missed_at(marks::Service::Discord, opened.0);
            }
            lines.push(message);
        }
        if let Some((conversation, rows)) = history {
            for mut row in rows {
                row["guild_id"] = json!(conversation.container);
                let received = receive_span(ChatTransportKind::Discord);
                let routing = Routing::History {
                    conversation: &conversation,
                    role: role.as_ref(),
                };
                match self
                    .routable_with(&row, &received, routing)
                    .instrument(received.clone())
                    .await
                {
                    Ok(Some(Routed {
                        message,
                        unresolved_role,
                    })) => {
                        let mut message = *message;
                        if (unresolved_role.is_none() || message.addressed == Some(true))
                            && self.first_seen(&message)
                        {
                            message.received_at = opened.1;
                            message
                                .tracking
                                .missed_at(marks::Service::Discord, opened.0);
                            lines.push(message);
                        }
                    }
                    Ok(None) => {}
                    Err(error) => dekopon_core::warn_event!(
                        event: "gateway_discord_catchup_row_ignored", class: error.category(),
                        error: &error, transport = %self.name, channel = %chat.channel
                    ),
                }
            }
        }
        lines.sort_by_key(|message| {
            message
                .message_id
                .native_id()
                .and_then(|id| id.parse::<u64>().ok())
        });
        self.pending
            .push_back(Pending::Event(TransportEvent::Catchup {
                transport: self.name.clone(),
                chat,
                opened: opened.1,
                lines,
            }));
    }

    fn first_seen(&mut self, message: &InboundMessage) -> bool {
        message
            .message_id
            .native_id()
            .is_some_and(|id| self.seen.insert(id.to_owned()))
    }

    fn keep_id(&mut self, routed: &Routed) -> bool {
        if routed.unresolved_role.is_none() || routed.message.addressed == Some(true) {
            return self.first_seen(&routed.message);
        }
        routed
            .message
            .message_id
            .native_id()
            .is_some_and(|id| !self.seen.contains(id))
    }

    fn deliver(&mut self, pending: Pending) -> Option<TransportEvent> {
        let routed = match pending {
            Pending::Event(event) => return Some(event),
            Pending::Message(message) => message,
        };
        if routed.unresolved_role.is_none() && !self.keep_id(&routed) {
            return None;
        }
        let routed = match (&mut self.look, routed.message.tracking.line()) {
            (Some(look), Some(line)) => look.hold_line(&line, routed).err()?,
            (Some(_), None) | (None, _) => routed,
        };
        if routed.unresolved_role.is_some() && !self.keep_id(&routed) {
            return None;
        }
        Some(TransportEvent::Message(routed.message))
    }

    #[cfg(test)]
    async fn routable(
        &mut self,
        message: &Value,
        received: &Span,
    ) -> Result<Option<InboundMessage>, TransportError> {
        Ok(self
            .routable_with(message, received, Routing::Live)
            .await?
            .map(|routed| *routed.message))
    }

    async fn routable_with(
        &mut self,
        message: &Value,
        received: &Span,
        routing: Routing<'_>,
    ) -> Result<Option<Routed>, TransportError> {
        let received_at = Instant::now();
        let message_type = message["type"].as_u64().unwrap_or_default();
        if !matches!(message_type, 0 | REPLY_MESSAGE_TYPE) {
            self.dropped(received, DropReason::MessageType, None);
            return Ok(None);
        }
        let author = &message["author"];
        if author["bot"].as_bool() == Some(true) || !message["webhook_id"].is_null() {
            self.dropped(received, DropReason::BotAuthored, None);
            return Ok(None);
        }
        let (Some(user_id), Some(channel_id), Some(message_id)) = (
            author["id"].as_str(),
            message["channel_id"].as_str(),
            message["id"].as_str(),
        ) else {
            self.dropped(received, DropReason::MalformedEnvelope, None);
            return Ok(None);
        };
        let Some(id) =
            snowflake(message_id).filter(|_| is_snowflake(user_id) && is_snowflake(channel_id))
        else {
            self.dropped(received, DropReason::MalformedEnvelope, None);
            return Ok(None);
        };
        if self.driver.marks.discord_cut(channel_id, id) {
            return Ok(None);
        }
        let origin = Some((user_id, channel_id));
        if self.identity.user_id.as_deref() == Some(user_id) {
            self.dropped(received, DropReason::SelfAuthored, origin);
            return Ok(None);
        }
        let direct = message["guild_id"].is_null();
        let mention_roles = message["mention_roles"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let (content, input_refusal) = match self.read(message, channel_id, message_id) {
            Ok(content) => (content, None),
            Err(refusal) if direct => (Content::default(), Some(refusal)),
            Err(_) => {
                self.dropped(
                    received,
                    DropReason::ContentWithheld {
                        mention_roles: !mention_roles.is_empty(),
                    },
                    origin,
                );
                return Ok(None);
            }
        };

        let guild = message["guild_id"].as_str().filter(|id| is_snowflake(id));
        let found;
        let role = match routing {
            Routing::Live => {
                found = match guild.filter(|_| !mention_roles.is_empty()) {
                    Some(guild) => self.bot_role(guild).await,
                    None => None,
                };
                found.as_ref()
            }
            Routing::History { role, .. } => role,
        };
        let role_mention = match role {
            Some(BotRole::Managed { id })
                if mention_roles.iter().any(|role| role.as_str() == Some(id)) =>
            {
                Some(id)
            }
            Some(BotRole::Managed { .. } | BotRole::Absent) | None => None,
        };
        let (text, control_text) = words(
            content.own,
            content.quote.as_deref(),
            role_mention.map(String::as_str),
            self.identity.user_id.as_deref(),
        );
        let unresolved_role = (role.is_none() && guild.is_some() && !mention_roles.is_empty())
            .then(|| UnresolvedRole {
                mentioned: mention_roles
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|id| is_snowflake(id))
                    .map(str::to_owned)
                    .collect(),
                own: bound_inbound(content.own),
                quote: content.quote.as_deref().map(bound_inbound),
            });
        let mentions = message["mentions"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let addressed = direct
            || role_mention.is_some()
            || mentions
                .iter()
                .any(|mention| mention["id"].as_str() == self.identity.user_id.as_deref());
        let incoming = DiscordMessage {
            user_id: user_id.to_owned(),
            channel_id: channel_id.to_owned(),
            message_id: id,
            text,
            control_text,
            assets: content.assets,
            asset_overflow: content.asset_overflow,
            input_refusal,
            addressed,
            mentions_only_others: !addressed && !mentions.is_empty(),
            received: received.clone(),
            arrival: arrival(message_id, received_at),
            unresolved_role,
        };
        if let Routing::History { conversation, .. } = routing {
            return self.place(incoming, conversation.clone()).map(Some);
        }
        let conversation = match (direct, guild) {
            (true, _) => Conversation {
                kind: ConversationKind::DirectMessage,
                container: None,
                id: channel_id.to_owned(),
                thread: None,
            },
            (false, Some(guild)) => {
                if let Some(shape) = self.channels.get(channel_id) {
                    shape.conversation(guild.to_owned(), channel_id)
                } else if let Some(conversation) = self
                    .look
                    .as_ref()
                    .and_then(|look| look.guild_conversation(guild, channel_id))
                {
                    conversation.clone()
                } else {
                    self.defer(guild, incoming);
                    return Ok(None);
                }
            }
            (false, None) => {
                self.dropped(received, DropReason::ConversationUnresolved, origin);
                return Ok(None);
            }
        };
        self.place(incoming, conversation).map(Some)
    }

    fn read<'a>(
        &self,
        message: &'a Value,
        channel_id: &str,
        message_id: &str,
    ) -> Result<Content<'a>, InputRefusal> {
        let quoted = Quoted::of(message, self.identity.user_id.as_deref());
        // A reply needs something of its sender's own to act on; a forward is what it quotes.
        let unreadable = is_blank(message)
            && match &quoted {
                Some(Quoted::Forward(snapshot)) => is_blank(snapshot),
                Some(Quoted::Reply(_) | Quoted::ReplyToDeleted | Quoted::ReplyToUnavailable)
                | None => true,
            };
        if unreadable {
            return Err(InputRefusal::Unsupported);
        }
        let mut assets = pending_assets(
            &message["attachments"],
            &self.driver,
            channel_id,
            message_id,
        );
        let body = quoted.as_ref().and_then(Quoted::body);
        if let Some(body) = body {
            // A snapshot has no ids of its own, so its files carry the received message's.
            let quoted_assets = pending_assets(
                &body["attachments"],
                &self.driver,
                body["channel_id"].as_str().unwrap_or(channel_id),
                body["id"].as_str().unwrap_or(message_id),
            );
            let room = MAX_ATTACHMENTS.saturating_sub(assets.len());
            assets.extend(quoted_assets.into_iter().take(room));
        }
        Ok(Content {
            own: message["content"].as_str().unwrap_or_default(),
            quote: quoted.as_ref().map(Quoted::block),
            assets,
            asset_overflow: attachment_count(message) + body.map_or(0, attachment_count)
                > MAX_ATTACHMENTS,
        })
    }

    fn defer(&mut self, guild: &str, message: DiscordMessage) {
        if self.waiting.values().map(Vec::len).sum::<usize>() >= MAX_WAITING_MESSAGES {
            tracing::debug!(
                event = "gateway_conversation_unresolved",
                cause = "queue-full",
                "gateway.conversation.unresolved"
            );
            self.dropped(
                &message.received,
                DropReason::ConversationUnresolved,
                Some((&message.user_id, &message.channel_id)),
            );
            return;
        }
        let waiting = self.waiting.entry(message.channel_id.clone()).or_default();
        if waiting.is_empty() {
            let driver = Arc::clone(&self.driver);
            let channel = message.channel_id.clone();
            let name = self.name.clone();
            let deadline = Instant::now() + CHANNEL_LOOKUP_BUDGET;
            let lookup = async move {
                let resolve = driver.channel_shape(&channel, &name);
                let shape = match tokio::time::timeout_at(deadline, resolve).await {
                    Ok(shape) => shape,
                    Err(_) => {
                        tracing::debug!(
                            event = "gateway_conversation_unresolved",
                            transport = %name,
                            cause = "timeout",
                            "gateway.conversation.unresolved"
                        );
                        None
                    }
                };
                (channel, shape)
            };
            self.resolving
                .push(Box::pin(lookup.instrument(message.received.clone())));
        }
        waiting.push((guild.to_owned(), message));
    }

    fn finish_lookup(
        &mut self,
        channel: String,
        shape: Option<ChannelShape>,
    ) -> Result<(), TransportError> {
        let Some(waiting) = self.waiting.remove(&channel) else {
            return Ok(());
        };
        if let Some(shape) = &shape {
            self.channels.insert(channel.clone(), shape.clone());
        }
        for (guild, message) in waiting {
            let _entered = message.received.clone().entered();
            if let Some(shape) = &shape {
                let inbound = self.place(message, shape.conversation(guild, &channel))?;
                self.pending.push_back(Pending::Message(inbound));
            } else {
                self.dropped(
                    &message.received,
                    DropReason::ConversationUnresolved,
                    Some((&message.user_id, &channel)),
                );
            }
        }
        Ok(())
    }

    fn place(
        &self,
        message: DiscordMessage,
        conversation: Conversation,
    ) -> Result<Routed, TransportError> {
        let DiscordMessage {
            user_id,
            channel_id,
            message_id,
            text,
            control_text,
            assets,
            asset_overflow,
            input_refusal,
            addressed,
            mentions_only_others,
            received,
            arrival,
            unresolved_role,
        } = message;
        let id = message_id;
        let message_id = id.to_string();
        record_conversation(&received, &conversation);
        received.record("message.id", message_id.as_str());
        // The conversation id is minted once here and carried onto the button rather than
        // re-derived, because a thread's channel id differs from its keyed parent-thread identity.
        let conversation_id = conversation.key();
        let direct = conversation.kind == ConversationKind::DirectMessage;
        let tracking = crate::message_status::Tracking::default();
        tracking.mark_line(self.driver.marks.discord_line(&conversation, id));
        let message = InboundMessage {
            comment: None,
            control_text,
            request_name: None,
            slack_private_follow: false,
            slack_room_text: None,
            trigger_instructions: None,
            transport: self.name.clone(),
            transport_kind: ChatTransportKind::Discord,
            subject: Subject::discord_user(&user_id)
                .and_then(AttestedSubject::one)
                .map_err(TransportError::Subject)?,
            conversation,
            message_id: MessageId::Native(message_id.clone()),
            text,
            assets,
            addressed: Some(addressed),
            mentions_only_others,
            thread_continuation: None,
            reply: ReplyTarget::Discord {
                channel_id: channel_id.clone(),
                reply_to: (!direct).then(|| message_id.clone()),
            },
            liveness: Some(LivenessTarget::Discord {
                channel_id,
                message_id,
                conversation_id,
            }),
            receive_span: received,
            received_at: Instant::now(),
            arrival,
            tracking,
            asset_overflow,
            input_refusal,
        };
        Ok(Routed {
            message: Box::new(message),
            unresolved_role,
        })
    }

    async fn bot_role(&mut self, guild_id: &str) -> Option<BotRole> {
        if let Some(role) = self.bot_roles.get(guild_id) {
            return Some(role);
        }
        let bot = self.identity.user_id.as_deref()?;
        let body = self.driver.guild_roles(guild_id, &self.name).await.ok()?;
        let role = BotRole::read(&body, bot, &self.name)?;
        self.bot_roles.insert(guild_id.to_owned(), role.clone());
        Some(role)
    }

    fn cancel_press(
        &self,
        interaction: &Value,
        received: &Span,
    ) -> Result<Option<(CancelPress, CancelRequest)>, TransportError> {
        // Interaction type 3 is a message component and component type 2 is a button; anything else
        // is an application command or modal this gateway never registered.
        if interaction["type"].as_u64() != Some(3)
            || interaction["data"]["component_type"].as_u64() != Some(2)
        {
            received.record("drop.reason", "not-a-component-press");
            return Ok(None);
        }
        let custom_id = interaction["data"]["custom_id"]
            .as_str()
            .unwrap_or_default();
        let Some(conversation_id) = custom_id
            .strip_prefix(CANCEL_CUSTOM_ID_PREFIX)
            .filter(|conversation| is_conversation_key(conversation))
        else {
            received.record("drop.reason", "not-a-cancel-button");
            return Ok(None);
        };
        let presser = if interaction["member"].is_null() {
            &interaction["user"]
        } else {
            &interaction["member"]["user"]
        };
        let (Some(user_id), Some(interaction_id), Some(token), Some(message_id)) = (
            presser["id"].as_str(),
            interaction["id"].as_str(),
            interaction["token"].as_str(),
            interaction["message"]["id"].as_str(),
        ) else {
            received.record("drop.reason", "malformed-envelope");
            return Ok(None);
        };
        if !is_snowflake(user_id)
            || !is_snowflake(interaction_id)
            || !is_snowflake(message_id)
            || !is_interaction_token(token)
        {
            received.record("drop.reason", "malformed-envelope");
            return Ok(None);
        }
        let channel_id = key_channel(conversation_id);
        if interaction["channel_id"].as_str() != Some(channel_id) {
            received.record("drop.reason", "conversation-mismatch");
            return Ok(None);
        }
        if self.identity.user_id.as_deref() == Some(user_id) {
            received.record("drop.reason", "self-authored");
            return Ok(None);
        }
        received.record("message.id", message_id);
        let subject = Subject::discord_user(user_id).map_err(TransportError::Subject)?;
        let press = CancelPress {
            target: LivenessTarget::Discord {
                channel_id: channel_id.to_owned(),
                message_id: message_id.to_owned(),
                conversation_id: conversation_id.to_owned(),
            },
            subject: subject.canonical(),
            ack: AckToken::Discord {
                interaction_id: interaction_id.to_owned(),
                interaction_token: token.to_owned(),
            },
        };
        let request = CancelRequest {
            transport: self.name.clone(),
            place: StopPlace::Key(conversation_id.to_owned()),
            subject: subject.canonical(),
            via: CancelVia::Button,
        };
        Ok(Some((press, request)))
    }

    fn clear_session(&mut self) {
        self.sequence = None;
        self.session_id = None;
        self.resume_gateway_url = None;
    }
}

impl ChatTransport for DiscordTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            self.socket = None;
            if self.gateway_url.is_none() {
                self.discover().await?;
            }
            if let Err(error) = self.open().await {
                self.socket = None;
                return Err(error);
            }
            Ok(self.identity.clone())
        })
    }

    fn retryable(&self, error: &TransportError) -> bool {
        !is_fatal(error)
    }

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            self.socket = None;
            self.open().await?;
            Ok(self.identity.clone())
        })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                if let Some(event) = self.pending.pop_front() {
                    if let Some(event) = self.deliver(event) {
                        return Ok(event);
                    }
                    continue;
                }
                match self.pump(Phase::Serving).await {
                    Ok(PumpResult::Event(event)) => self.pending.push_back(event),
                    Ok(PumpResult::Ready | PumpResult::Idle) => {}
                    Err(error) => {
                        self.socket = None;
                        return Err(error);
                    }
                }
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

#[derive(Clone, Copy)]
enum DropReason {
    MessageType,
    BotAuthored,
    MalformedEnvelope,
    SelfAuthored,
    ContentWithheld { mention_roles: bool },
    ConversationUnresolved,
}

impl DropReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::MessageType => "message-type",
            Self::BotAuthored => "bot-authored",
            Self::MalformedEnvelope => "malformed-envelope",
            Self::SelfAuthored => "self-authored",
            Self::ContentWithheld { .. } => "content-withheld",
            Self::ConversationUnresolved => "conversation-unresolved",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ChannelShape {
    Channel,
    Thread { parent: String },
}

impl ChannelShape {
    fn conversation(&self, guild: String, channel: &str) -> Conversation {
        let (kind, id, thread) = match self {
            Self::Channel => (ConversationKind::Channel, channel.to_owned(), None),
            Self::Thread { parent } => (
                ConversationKind::Thread,
                parent.clone(),
                Some(channel.to_owned()),
            ),
        };
        Conversation {
            kind,
            container: Some(guild),
            id,
            thread,
        }
    }

    fn of(channel: &Value) -> Option<Self> {
        match channel["type"].as_u64()? {
            0 | 2 | 5 => Some(Self::Channel),
            10..=12 => channel["parent_id"]
                .as_str()
                .filter(|parent| is_snowflake(parent))
                .map(|parent| Self::Thread {
                    parent: parent.to_owned(),
                }),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum BotRole {
    Managed { id: String },
    Absent,
}

impl BotRole {
    fn read(roles: &Value, bot_user: &str, transport: &str) -> Option<Self> {
        let role = Self::of(roles, bot_user);
        if role.is_none() {
            tracing::debug!(
                event = "gateway_role_unresolved",
                transport,
                cause = "role-shape",
                "gateway.role.unresolved"
            );
        }
        role
    }

    fn of(roles: &Value, bot_user: &str) -> Option<Self> {
        let Some(role) = roles
            .as_array()?
            .iter()
            .find(|role| role["tags"]["bot_id"].as_str() == Some(bot_user))
        else {
            return Some(Self::Absent);
        };
        role["id"]
            .as_str()
            .filter(|id| is_snowflake(id))
            .map(|id| Self::Managed { id: id.to_owned() })
    }
}

struct Lookups<V> {
    order: VecDeque<String>,
    values: HashMap<String, V>,
    capacity: usize,
}

impl<V: Clone> Lookups<V> {
    fn new(capacity: usize) -> Self {
        Self {
            order: VecDeque::with_capacity(capacity),
            values: HashMap::with_capacity(capacity),
            capacity,
        }
    }

    fn get(&self, key: &str) -> Option<V> {
        self.values.get(key).cloned()
    }

    fn insert(&mut self, key: String, value: V) {
        if self.values.insert(key.clone(), value).is_none() {
            self.order.push_back(key);
            if self.order.len() > self.capacity
                && let Some(evicted) = self.order.pop_front()
            {
                self.values.remove(&evicted);
            }
        }
    }
}

enum LookupFailure {
    RateLimited,
    Transient,
    Permanent,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Call {
    Typing,
    React,
    Unreact,
    Post,
    Edit,
    Delete,
    FetchMessage,
    FetchHistory,
    FetchChannel,
    FetchRoles,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Route {
    call: Call,
    // The guild for `FetchRoles`, the channel for every other call.
    place: String,
}

impl Route {
    fn new(call: Call, place: &str) -> Self {
        Self {
            call,
            place: place.to_owned(),
        }
    }
}

#[derive(Clone, Copy)]
enum LimitScope {
    Route,
    Global,
}

#[derive(Default)]
struct Cooldowns {
    global: Option<Instant>,
    routes: HashMap<Route, Instant>,
}

#[cfg(test)]
impl DiscordTransport {
    pub(crate) fn cool_posts(&self, channel: &str, wait: Duration) {
        let mut cooldowns = self.driver.rest_cooldowns.lock();
        cooldowns.begin(&Route::new(Call::Post, channel), LimitScope::Route, wait);
    }
}

impl Cooldowns {
    fn begin(&mut self, route: &Route, scope: LimitScope, wait: Duration) {
        let now = Instant::now();
        let until = now + wait;
        self.routes.retain(|_, end| *end > now);
        match scope {
            LimitScope::Global => self.global = self.global.max(Some(until)),
            LimitScope::Route => {
                self.routes
                    .entry(route.clone())
                    .and_modify(|end| *end = until.max(*end))
                    .or_insert(until);
            }
        }
    }

    fn until(&self, route: &Route) -> Option<Instant> {
        self.global.max(self.routes.get(route).copied())
    }

    fn remaining(&self, route: &Route) -> Option<Duration> {
        self.until(route)?
            .checked_duration_since(Instant::now())
            .filter(|wait| !wait.is_zero())
    }
}

pub(crate) struct DiscordDriver {
    marks: Arc<marks::Marks>,
    endpoint: String,
    token: Redacted<String>,
    http: reqwest::Client,
    production: bool,
    rest_cooldowns: dekopon_concurrency::Mutex<Cooldowns>,
}

#[async_trait]
impl ChatDriver for DiscordDriver {
    fn catchup_marks(&self) -> Option<&Arc<marks::Marks>> {
        Some(&self.marks)
    }

    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(ATTACHMENTS_PER_REPLY, super::HELD_REPLY)
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let mut receipt = Receipt::of(&reply);
        self.send(target, reply, &mut receipt).await
    }

    async fn send(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        receipt: &mut Receipt,
    ) -> Result<(), TransportError> {
        let ReplyTarget::Discord {
            channel_id,
            reply_to,
        } = target
        else {
            return Err(TransportError::Misaddressed);
        };
        if !is_snowflake(channel_id) || reply_to.as_deref().is_some_and(|id| !is_snowflake(id)) {
            return Err(TransportError::Misaddressed);
        }
        let mut reply = reply;
        let reference = |body: &mut Value| {
            if let Some(message_id) = reply_to {
                body["message_reference"] = json!({
                    "message_id": message_id,
                    "fail_if_not_exists": false,
                });
            }
        };
        if receipt.is_answer() && !reply.images.is_empty() {
            let mut posts = answer_posts(&reply);
            for (index, image) in std::mem::take(&mut reply.images).into_iter().enumerate() {
                receipt.check_stop()?;
                if let Err(error) = super::hydration::validate_file_type(image.media_type()) {
                    receipt.refused(index, error)?;
                    continue;
                }
                let images = super::hydration::ImageQueue::single(index, image);
                let (mut body, caption) = match posts.as_mut_slice() {
                    [post] if index == 0 => (std::mem::take(&mut post.body), Some(post.confirms)),
                    _ => (text_body(""), None),
                };
                if !receipt.has_confirmed() {
                    reference(&mut body);
                }
                let mut sending = receipt.sending(Part::File { index, caption });
                let result = self
                    .create_message_with_images(channel_id, &body, images, &mut sending)
                    .await;
                if let Err(error) = sending.finish(result) {
                    if receipt.file_failed(index, error)?.is_break() {
                        break;
                    }
                } else if caption.is_some() {
                    reply.footer = None;
                    reply.steps = None;
                }
            }
            receipt.remaining_text(&mut reply.text)?;
            if reply.text.is_empty() {
                return Ok(());
            }
        }
        super::hydration::validate_file_types(&reply.images)?;
        let posts = answer_posts(&reply);
        let mut images = super::hydration::ImageQueue::new(reply.images);
        for (index, Post { mut body, confirms }) in posts.into_iter().enumerate() {
            if index == 0 && !receipt.has_confirmed() {
                reference(&mut body);
            }
            let mut sending = receipt.sending(if images.is_empty() {
                Part::Words(confirms)
            } else {
                Part::Batch(confirms)
            });
            let result = if images.is_empty() {
                self.create_message(channel_id, &body, &mut sending).await
            } else {
                self.create_message_with_images(
                    channel_id,
                    &body,
                    std::mem::take(&mut images),
                    &mut sending,
                )
                .await
            };
            sending.finish(result)?;
        }
        Ok(())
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

#[async_trait]
impl TypingLease for DiscordDriver {
    fn renew_every(&self) -> Duration {
        TYPING_REFRESH_INTERVAL
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let (channel_id, _, _) = discord_coordinates(target)?;
        self.liveness_empty(
            &Route::new(Call::Typing, channel_id),
            self.http.post(format!(
                "{}/api/v{API_VERSION}/channels/{channel_id}/typing",
                self.endpoint
            )),
        )
        .await
    }
}

#[async_trait]
impl InboundReaction for DiscordDriver {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        let (channel_id, message_id, _) = discord_coordinates(target)?;
        let url = format!(
            "{}/api/v{API_VERSION}/channels/{channel_id}/messages/{message_id}/reactions/{}/@me",
            self.endpoint,
            percent_encoded(LIVENESS_REACTION)
        );
        let (call, request) = if present {
            (Call::React, self.http.put(url))
        } else {
            (Call::Unreact, self.http.delete(url))
        };
        self.liveness_empty(&Route::new(call, channel_id), request)
            .await
    }
}

#[async_trait]
impl SteerAck for DiscordDriver {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let (channel_id, message_id, _) = discord_coordinates(target)?;
        self.liveness_empty(&Route::new(Call::React, channel_id), self.http.put(format!(
            "{}/api/v{API_VERSION}/channels/{channel_id}/messages/{message_id}/reactions/{}/@me",
            self.endpoint,
            percent_encoded("👀")
        )))
        .await
    }
}

#[async_trait]
impl ProgressMessage for DiscordDriver {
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
        let content = one_message(text.as_str()).ok_or(TransportError::Response)?;
        self.post_liveness_message(target, text_body(&content), cancel, LinkPreviews::Disabled)
            .await
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        let content = one_message(text.as_str()).ok_or(TransportError::Response)?;
        self.edit_liveness_message(message, text_body(&content), cancel, LinkPreviews::Disabled)
            .await
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        let (channel_id, _, _) = discord_coordinates(&message.target)?;
        if !is_snowflake(&message.id) {
            return Err(TransportError::Misaddressed);
        }
        self.liveness_empty(
            &Route::new(Call::Delete, channel_id),
            self.http.delete(format!(
                "{}/api/v{API_VERSION}/channels/{channel_id}/messages/{}",
                self.endpoint, message.id
            )),
        )
        .await
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        self.finalize_in_place(message, reply, LinkPreviews::Enabled)
            .await
    }
}

#[async_trait]
impl TextStream for DiscordDriver {
    fn limits(&self) -> StreamLimits {
        StreamLimits {
            min_interval: MIN_EDIT_INTERVAL,
            max_chars: usize::MAX,
        }
    }

    fn live_card(&self, detail: ProgressDetail) -> Option<LiveCard> {
        Some(LiveCard {
            detail,
            ..LiveCard::default()
        })
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let body = live_body(text);
        match message {
            Some(message) => {
                self.edit_liveness_message(message, body, cancel, LinkPreviews::Default)
                    .await?;
                Ok(message.clone())
            }
            None => {
                self.post_liveness_message(target, body, cancel, LinkPreviews::Default)
                    .await
            }
        }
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
        self.finalize_in_place(message, reply, LinkPreviews::Default)
            .await
    }
}

#[async_trait]
impl CancelButton for DiscordDriver {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        let LivenessTarget::Discord { .. } = &press.target else {
            return Err(TransportError::Response);
        };
        let AckToken::Discord {
            interaction_id,
            interaction_token,
        } = &press.ack
        else {
            return Err(TransportError::Response);
        };
        if !is_snowflake(interaction_id) || !is_interaction_token(interaction_token) {
            return Err(TransportError::Response);
        }
        let body = json!({"type": 6});
        let response = self
            .http
            .post(format!(
                "{}/api/v{API_VERSION}/interactions/{interaction_id}/{interaction_token}/callback",
                self.endpoint
            ))
            .header("content-type", "application/json")
            .body(encode(&body)?)
            .timeout(LIVENESS_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(super::request_failed)?;
        if response.status().is_success() {
            return Ok(());
        }
        Err(TransportError::Service {
            code: dekopon_core::RemoteText::numbered(
                "http-",
                i64::from(response.status().as_u16()),
            ),
        })
    }
}

impl DiscordDriver {
    async fn channel_shape(&self, channel: &str, transport: &str) -> Option<ChannelShape> {
        let path = format!("channels/{channel}");
        let route = Route::new(Call::FetchChannel, channel);
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            while let Some(wait) = self.rest_cooldown(&route) {
                tokio::time::sleep(wait).await;
            }
            let timeout = if attempt == 0 {
                LOOKUP_TIMEOUT
            } else {
                CHANNEL_LOOKUP_BUDGET
            };
            match self
                .lookup(
                    &route,
                    &path,
                    transport,
                    "gateway_conversation_unresolved",
                    timeout,
                )
                .await
            {
                Ok(body) => {
                    let shape = ChannelShape::of(&body);
                    if shape.is_none() {
                        tracing::debug!(
                            event = "gateway_conversation_unresolved",
                            transport,
                            cause = "channel-type",
                            "gateway.conversation.unresolved"
                        );
                    }
                    return shape;
                }
                Err(LookupFailure::Permanent) => return None,
                Err(LookupFailure::RateLimited | LookupFailure::Transient) => {}
            }
        }
        None
    }

    async fn lookup(
        &self,
        route: &Route,
        path: &str,
        transport: &str,
        event: &'static str,
        timeout: Duration,
    ) -> Result<Value, LookupFailure> {
        if self.rest_cooldown(route).is_some() {
            tracing::debug!(
                event,
                transport,
                cause = "rest-cooldown",
                "gateway.discord.lookup.failed"
            );
            return Err(LookupFailure::RateLimited);
        }
        let response = self
            .http
            .get(format!("{}/api/v{API_VERSION}/{path}", self.endpoint))
            .header("authorization", format!("Bot {}", self.token.expose()))
            .timeout(timeout)
            .send()
            .await
            .map_err(|source| {
                tracing::debug!(
                    event, transport, cause = "request", cause_type = %source,
                    "gateway.discord.lookup.failed"
                );
                LookupFailure::Transient
            })?;
        let status = response.status();
        if status.is_success() {
            return decode(response).await.map_err(|source| {
                tracing::debug!(
                    event, transport, cause = "body", cause_type = %dekopon_core::error_chain(&source),
                    "gateway.discord.lookup.failed"
                );
                LookupFailure::Transient
            });
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
            && let Err(source) = self.rate_limit(route, response).await
        {
            tracing::debug!(
                event, transport, cause = "rate-limit", cause_type = %dekopon_core::error_chain(&source),
                "gateway.discord.lookup.failed"
            );
            return Err(LookupFailure::Transient);
        }
        tracing::debug!(
            event,
            transport,
            cause = "status",
            status = status.as_u16(),
            "gateway.discord.lookup.failed"
        );
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            Err(LookupFailure::RateLimited)
        } else if status.is_server_error() || status == reqwest::StatusCode::REQUEST_TIMEOUT {
            Err(LookupFailure::Transient)
        } else {
            Err(LookupFailure::Permanent)
        }
    }

    async fn guild_roles(&self, guild: &str, transport: &str) -> Result<Value, LookupFailure> {
        self.lookup(
            &Route::new(Call::FetchRoles, guild),
            &format!("guilds/{guild}/roles"),
            transport,
            "gateway_role_unresolved",
            LOOKUP_TIMEOUT,
        )
        .await
    }

    async fn liveness_send(
        &self,
        route: &Route,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, TransportError> {
        if self.rest_cooldown(route).is_some() {
            return Err(TransportError::ProgressCooldown);
        }
        let response = request
            .header("authorization", format!("Bot {}", self.token.expose()))
            .timeout(LIVENESS_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(super::request_failed)?;
        if response.status().as_u16() == 429 {
            if let Err(error) = self.rate_limit(route, response).await {
                if route.call != Call::Edit {
                    return Err(error);
                }
                if let TransportError::Request(source) = &error
                    && source
                        .downcast_ref::<reqwest::Error>()
                        .is_some_and(reqwest::Error::is_timeout)
                {
                    return Err(error);
                }
                tracing::debug!(
                    event = "gateway_discord_rate_limit_unreadable",
                    cause = error.category(),
                    "gateway.discord.rate_limit.unreadable"
                );
            }
            return Err(TransportError::Service {
                code: "http-429".into(),
            });
        }
        Ok(response)
    }

    async fn liveness_empty(
        &self,
        route: &Route,
        request: reqwest::RequestBuilder,
    ) -> Result<(), TransportError> {
        let response = self.liveness_send(route, request).await?;
        if response.status().is_success() {
            return Ok(());
        }
        if route.call == Call::Edit {
            return Err(TransportError::ReplyRefused {
                status: response.status().as_u16(),
                service_code: None,
            });
        }
        Err(TransportError::Service {
            code: dekopon_core::RemoteText::numbered(
                "http-",
                i64::from(response.status().as_u16()),
            ),
        })
    }

    async fn post_liveness_message(
        &self,
        target: &LivenessTarget,
        mut body: Value,
        cancel: bool,
        previews: LinkPreviews,
    ) -> Result<MessageRef, TransportError> {
        let (channel_id, inbound_message_id, conversation_id) = discord_coordinates(target)?;
        body["components"] = cancel_components(cancel, conversation_id);
        if let LinkPreviews::Disabled = previews {
            body["flags"] = json!(4);
        }
        body["message_reference"] = json!({
            "message_id": inbound_message_id,
            "fail_if_not_exists": false,
        });
        let response = decode(
            self.liveness_send(
                &Route::new(Call::Post, channel_id),
                self.http
                    .post(format!(
                        "{}/api/v{API_VERSION}/channels/{channel_id}/messages",
                        self.endpoint
                    ))
                    .header("content-type", "application/json")
                    .body(encode(&body)?),
            )
            .await?,
        )
        .await?;
        let id = response["id"]
            .as_str()
            .filter(|id| is_snowflake(id))
            .ok_or(TransportError::Response)?;
        if response["channel_id"].as_str() != Some(channel_id) {
            return Err(TransportError::Response);
        }
        Ok(MessageRef {
            target: target.clone(),
            id: id.to_owned(),
        })
    }

    async fn edit_liveness_message(
        &self,
        message: &MessageRef,
        mut body: Value,
        cancel: bool,
        previews: LinkPreviews,
    ) -> Result<(), TransportError> {
        let (channel_id, _, conversation_id) = discord_coordinates(&message.target)?;
        if !is_snowflake(&message.id) {
            return Err(TransportError::Misaddressed);
        }
        body["components"] = cancel_components(cancel, conversation_id);
        match previews {
            LinkPreviews::Default => {}
            LinkPreviews::Disabled => body["flags"] = json!(4),
            LinkPreviews::Enabled => body["flags"] = json!(0),
        }
        self.liveness_empty(
            &Route::new(Call::Edit, channel_id),
            self.http
                .patch(format!(
                    "{}/api/v{API_VERSION}/channels/{channel_id}/messages/{}",
                    self.endpoint, message.id
                ))
                .header("content-type", "application/json")
                .body(encode(&body)?),
        )
        .await
    }

    async fn finalize_in_place(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
        previews: LinkPreviews,
    ) -> Result<(), TransportError> {
        if !reply.images.is_empty() {
            return Err(TransportError::Service {
                code: "answer-has-attachments".into(),
            });
        }
        let mut posts = answer_posts(reply).into_iter();
        let mut body = posts.next().ok_or(TransportError::Response)?.body;
        if posts.next().is_some() {
            return Err(TransportError::Service {
                code: "answer-too-long".into(),
            });
        }
        if body.get("embeds").is_none() {
            body["embeds"] = json!([]);
        }
        self.edit_liveness_message(message, body, false, previews)
            .await
    }

    async fn create_message(
        &self,
        channel_id: &str,
        body: &Value,
        sending: &mut Sending<'_>,
    ) -> Result<(), TransportError> {
        let url = format!(
            "{}/api/v{API_VERSION}/channels/{channel_id}/messages",
            self.endpoint
        );
        let route = Route::new(Call::Post, channel_id);
        let encoded = encode(body)?;
        let mut retry = RateLimitRetry::Once;
        loop {
            let response = self.post_message(&route, &url, &encoded, sending).await?;
            let Some(response) = self.post_result(&route, response, &mut retry).await? else {
                continue;
            };
            let response_id = response["id"].as_str().ok_or(TransportError::Response)?;
            let response_channel = response["channel_id"]
                .as_str()
                .ok_or(TransportError::Response)?;
            if !is_snowflake(response_id) || response_channel != channel_id {
                return Err(TransportError::Response);
            }
            return Ok(());
        }
    }

    async fn create_message_with_images(
        &self,
        channel_id: &str,
        body: &Value,
        mut images: super::hydration::ImageQueue,
        sending: &mut Sending<'_>,
    ) -> Result<(), TransportError> {
        let url = format!(
            "{}/api/v{API_VERSION}/channels/{channel_id}/messages",
            self.endpoint
        );
        let route = Route::new(Call::Post, channel_id);
        let attachments = images.filenames();
        let mut payload = body.clone();
        payload["attachments"] = Value::Array(
            attachments
                .iter()
                .enumerate()
                .map(|(index, filename)| {
                    json!({
                        "id": index,
                        "filename": filename,
                        "description": "Attachment",
                    })
                })
                .collect(),
        );
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing a serde_json::Value cannot fail: it holds no non-string map keys \
                      and serde_json::Number rejects non-finite floats"
        )]
        let payload = serde_json::to_string(&payload).map_err(|_| TransportError::Response)?;
        let mut retry = RateLimitRetry::Once;
        loop {
            let read = images.read_all().await?;
            let mut form = reqwest::multipart::Form::new().text("payload_json", payload.clone());
            for (index, image) in read.into_iter().enumerate() {
                #[allow(
                    clippy::map_err_ignore,
                    reason = "mime_str only rejects strings that are not a media type, and \
                              GeneratedImage::media_type returns a fixed IANA type"
                )]
                let part = reqwest::multipart::Part::bytes(image.bytes)
                    .file_name(image.filename)
                    .mime_str(&image.media_type)
                    .map_err(|_| TransportError::Response)?;
                form = form.part(format!("files[{index}]"), part);
            }
            let response = self
                .send_rest(
                    &route,
                    self.http
                        .post(&url)
                        .header("authorization", format!("Bot {}", self.token.expose()))
                        .multipart(form),
                    Some(sending),
                )
                .await?;
            let Some(response) = self.post_result(&route, response, &mut retry).await? else {
                continue;
            };
            let response_id = response["id"].as_str().ok_or(TransportError::Response)?;
            let response_channel = response["channel_id"]
                .as_str()
                .ok_or(TransportError::Response)?;
            let accepted_images = response["attachments"].as_array().is_some_and(|accepted| {
                accepted.len() == attachments.len()
                    && accepted
                        .iter()
                        .all(|value| value["id"].as_str().is_some_and(is_snowflake))
            });
            if !is_snowflake(response_id) || response_channel != channel_id || !accepted_images {
                return Err(TransportError::Response);
            }
            return Ok(());
        }
    }

    async fn post_result(
        &self,
        route: &Route,
        response: reqwest::Response,
        retry: &mut RateLimitRetry,
    ) -> Result<Option<Value>, TransportError> {
        let status = response.status();
        if status.is_success() {
            return decode(response).await.map(Some);
        }
        let read = response.bytes().await.map_err(super::request_failed);
        let body = super::reply_body(status, read)?;
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
            && let Some(wait) = self.record_rate_limit(route, &body)
            && wait <= MAX_RATE_LIMIT_WAIT
            && retry.take()
        {
            return Ok(None);
        }
        Err(TransportError::ReplyRefused {
            status: status.as_u16(),
            service_code: body["code"].as_i64(),
        })
    }

    async fn post_message(
        &self,
        route: &Route,
        url: &str,
        encoded: &[u8],
        sending: &mut Sending<'_>,
    ) -> Result<reqwest::Response, TransportError> {
        self.send_rest(
            route,
            self.http
                .post(url)
                .header("authorization", format!("Bot {}", self.token.expose()))
                .header("content-type", "application/json")
                .body(encoded.to_vec()),
            Some(sending),
        )
        .await
    }

    async fn send_rest(
        &self,
        route: &Route,
        request: reqwest::RequestBuilder,
        sending: Option<&mut Sending<'_>>,
    ) -> Result<reqwest::Response, TransportError> {
        for _ in 0..MAX_REST_COOLDOWN_WAITS {
            let Some(wait) = self.rest_cooldown(route) else {
                break;
            };
            if wait > MAX_RATE_LIMIT_WAIT {
                break;
            }
            #[cfg(test)]
            tracing::info!(event = "rate_limit_wait");
            tokio::time::sleep(wait).await;
        }
        if self.rest_cooldown(route).is_some() {
            return Err(TransportError::RestCooldown);
        }
        match sending {
            Some(sending) => sending.send(request).await,
            None => request.send().await,
        }
        .map_err(super::request_failed)
    }

    async fn rate_limit(
        &self,
        route: &Route,
        response: reqwest::Response,
    ) -> Result<Duration, TransportError> {
        let bytes = response.bytes().await.map_err(super::request_failed)?;
        let body =
            serde_json::from_slice::<Value>(&bytes).map_err(TransportError::MalformedResponse)?;
        self.record_rate_limit(route, &body)
            .ok_or(TransportError::Response)
    }

    fn record_rate_limit(&self, route: &Route, body: &Value) -> Option<Duration> {
        let retry = retry_after_from_body(body, MAX_REST_COOLDOWN)?;
        let scope = if body["global"] == true {
            LimitScope::Global
        } else {
            LimitScope::Route
        };
        self.rest_cooldowns.lock().begin(route, scope, retry.wait);
        Some(retry.wait)
    }

    fn rest_cooldown(&self, route: &Route) -> Option<Duration> {
        self.rest_cooldowns.lock().remaining(route)
    }

    fn allows_asset_url(&self, raw: &str) -> bool {
        allowed_asset_url(raw, self.production)
    }
}

impl AssetFetcher for DiscordDriver {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::Discord {
            attachment_id,
            channel_id,
            message_id,
            url,
        } = source
        else {
            return Box::pin(async { Err(TransportError::Response) });
        };
        let attachment_id = attachment_id.clone();
        let channel_id = channel_id.clone();
        let message_id = message_id.clone();
        let url = url.clone();
        Box::pin(async move {
            match self.download_asset(&url, max_bytes).await {
                Ok(bytes) => Ok(bytes),
                // Discord attachment URLs are signed and expire, so the source message is refreshed
                // only on statuses meaning the signature is stale; the bot token never reaches the
                // CDN.
                Err(TransportError::Service { code })
                    if matches!(code.as_str(), "http-401" | "http-403" | "http-404") =>
                {
                    let refreshed = self
                        .refresh_asset_url(&channel_id, &message_id, &attachment_id)
                        .await?;
                    self.download_asset(&refreshed, max_bytes).await
                }
                Err(error) => Err(error),
            }
        })
    }
}

impl DiscordDriver {
    async fn download_asset(&self, url: &str, max_bytes: u64) -> Result<Vec<u8>, TransportError> {
        if !self.allows_asset_url(url) {
            return Err(TransportError::Response);
        }
        let mut response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(super::request_failed)?;
        if !response.status().is_success() {
            return Err(TransportError::Service {
                code: dekopon_core::RemoteText::numbered(
                    "http-",
                    i64::from(response.status().as_u16()),
                ),
            });
        }
        let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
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
    }

    async fn refresh_asset_url(
        &self,
        channel_id: &str,
        message_id: &str,
        attachment_id: &str,
    ) -> Result<String, TransportError> {
        if !is_snowflake(channel_id) || !is_snowflake(message_id) || !is_snowflake(attachment_id) {
            return Err(TransportError::Response);
        }
        let response = self
            .http
            .get(format!(
                "{}/api/v{API_VERSION}/channels/{channel_id}/messages/{message_id}",
                self.endpoint
            ))
            .header("authorization", format!("Bot {}", self.token.expose()))
            .send()
            .await
            .map_err(super::request_failed)?;
        if response.status().as_u16() == 429 {
            self.rate_limit(&Route::new(Call::FetchMessage, channel_id), response)
                .await?;
            return Err(TransportError::Service {
                code: "http-429".into(),
            });
        }
        let body = decode(response).await?;
        let url = body["attachments"]
            .as_array()
            .and_then(|attachments| {
                attachments.iter().find_map(|attachment| {
                    (attachment["id"].as_str() == Some(attachment_id))
                        .then(|| attachment["url"].as_str())
                        .flatten()
                })
            })
            .ok_or(TransportError::Response)?;
        if !self.allows_asset_url(url) {
            return Err(TransportError::Response);
        }
        Ok(url.to_owned())
    }
}

fn pending_assets(
    attachments: &Value,
    driver: &DiscordDriver,
    channel_id: &str,
    message_id: &str,
) -> Vec<PendingAsset> {
    let Some(attachments) = attachments.as_array() else {
        return Vec::new();
    };
    attachments
        .iter()
        .take(MAX_ATTACHMENTS)
        .map(|attachment| {
            let name = attachment["filename"]
                .as_str()
                .unwrap_or(crate::asset::UNNAMED_FILE);
            let name = name[..floor_boundary(name, MAX_ATTACHMENT_NAME_BYTES)].to_owned();
            let source = attachment["id"]
                .as_str()
                .zip(attachment["url"].as_str())
                .filter(|(id, url)| is_snowflake(id) && driver.allows_asset_url(url));
            PendingAsset {
                name,
                mime: attachment["content_type"]
                    .as_str()
                    .unwrap_or_default()
                    .split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_ascii_lowercase(),
                size: attachment["size"].as_u64(),
                source: source.map(|(attachment_id, url)| AssetSourceRef::Discord {
                    attachment_id: attachment_id.to_owned(),
                    channel_id: channel_id.to_owned(),
                    message_id: message_id.to_owned(),
                    url: url.to_owned(),
                }),
            }
        })
        .collect()
}

fn discord_coordinates(target: &LivenessTarget) -> Result<(&str, &str, &str), TransportError> {
    let LivenessTarget::Discord {
        channel_id,
        message_id,
        conversation_id,
    } = target
    else {
        return Err(TransportError::Misaddressed);
    };
    if !is_snowflake(channel_id)
        || !is_snowflake(message_id)
        || !is_conversation_key(conversation_id)
    {
        return Err(TransportError::Misaddressed);
    }
    Ok((channel_id, message_id, conversation_id))
}

fn is_conversation_key(value: &str) -> bool {
    value.split_once(':').map_or_else(
        || is_snowflake(value),
        |(parent, thread)| is_snowflake(parent) && is_snowflake(thread),
    )
}

fn key_channel(conversation_id: &str) -> &str {
    conversation_id
        .split_once(':')
        .map_or(conversation_id, |(_, thread)| thread)
}

fn text_body(content: &str) -> Value {
    json!({
        "content": content,
        "allowed_mentions": allowed_mentions_none(),
    })
}

#[derive(Clone, Debug, Default)]
pub(crate) struct LiveCard {
    detail: ProgressDetail,
    tail: Option<String>,
    earlier: usize,
    recent: VecDeque<(CommandWord, Option<ToolOutcome>)>,
}

impl LiveCard {
    pub(crate) fn start(&mut self, word: &CommandWord) -> bool {
        if self.detail == ProgressDetail::Off {
            return false;
        }
        if self.recent.len() == 3 {
            self.recent.pop_front();
            self.earlier += 1;
        }
        self.recent.push_back((word.clone(), None));
        true
    }

    pub(crate) fn finish(&mut self, word: &CommandWord, outcome: ToolOutcome) -> bool {
        if let Some((_, result)) = self
            .recent
            .iter_mut()
            .find(|(name, result)| name == word && result.is_none())
        {
            *result = Some(outcome);
            true
        } else {
            false
        }
    }

    fn summary(&self) -> Option<String> {
        if self.recent.is_empty() {
            return None;
        }
        let mut parts = Vec::new();
        if self.earlier > 0 {
            parts.push(format!("{} earlier", self.earlier));
        }
        for (word, outcome) in &self.recent {
            parts.push(format!(
                "{} {}",
                word.as_str(),
                outcome.map_or("running", ToolOutcome::label)
            ));
        }
        Some(parts.join(" · "))
    }

    pub(crate) fn final_summary(&self) -> Option<String> {
        (self.detail != ProgressDetail::Off).then(|| {
            self.summary()
                .unwrap_or_else(|| "Answered directly".to_owned())
        })
    }

    pub(crate) fn overflow(&mut self, text: &dekopon_model::ModelText) {
        self.tail = Some(live_tail(text.as_str()).to_owned());
    }

    pub(crate) fn clear_tail(&mut self) {
        self.tail = None;
    }
}

fn live_tail(full: &str) -> &str {
    let start = full
        .char_indices()
        .rev()
        .nth(LIVE_CHARS)
        .map_or(0, |(i, c)| i + c.len_utf8());
    &full[start..]
}

fn live_body(text: &StreamedText) -> Value {
    let full = text.text.as_str().trim_end();
    let overflow = text.card.as_ref().and_then(|card| card.tail.as_deref());
    let tail = overflow.map_or_else(|| live_tail(full), str::trim_end);
    let visible = tail
        .rmatch_indices('\n')
        .nth(LIVE_LINES - 1)
        .map_or(tail, |(i, _)| &tail[i + 1..]);
    let description = if visible.is_empty() {
        "Working…".to_owned()
    } else if visible.len() < full.len() || overflow.is_some() {
        format!("…{visible}")
    } else {
        visible.to_owned()
    };
    let mut status = format!("{} s", text.elapsed.as_secs());
    if let Some(steps) = text.card.as_ref().and_then(LiveCard::summary) {
        status.push_str(" · ");
        status.push_str(&steps);
    }
    json!({
        "embeds": [{"description": description, "footer": {"text": status}}],
        "allowed_mentions": allowed_mentions_none(),
    })
}

struct Post {
    body: Value,
    confirms: usize,
}

fn answer_posts(reply: &OutboundReply) -> Vec<Post> {
    let footer = reply.footer.as_ref();
    if reply.steps.is_none() && reply.text.encode_utf16().count() <= MAX_MESSAGE_CHARS {
        if footer.is_none() && !reply.images.is_empty() && reply.text.trim().is_empty() {
            return vec![Post {
                body: text_body(""),
                confirms: 0,
            }];
        }
        let suffix = footer.map(crate::progress::Footer::discord_suffix);
        let chunks = crate::progress::Footer::chunks(
            &reply.text,
            suffix.as_deref(),
            MAX_MESSAGE_CHARS,
            TextUnit::Utf16,
        );
        if let [chunk] = chunks.as_slice() {
            return vec![Post {
                body: text_body(&chunk.text),
                confirms: chunk.confirms,
            }];
        }
    }
    let mut posts = split_answer(&reply.text, MAX_DESCRIPTION, TextUnit::Utf16)
        .into_iter()
        .map(|chunk| Post {
            body: json!({
                "content": "",
                "embeds": [{"color": ANSWER_COLOR, "description": chunk.text}],
                "allowed_mentions": allowed_mentions_none(),
            }),
            confirms: chunk.confirms,
        })
        .collect::<Vec<_>>();
    if let Some(last) = posts.last_mut() {
        let embed = &mut last.body["embeds"][0];
        if let Some(steps) = &reply.steps {
            embed["fields"] = json!([{"name": "Steps", "value": steps}]);
        }
        if let Some(footer) = footer {
            embed["footer"] = json!({"text": footer.line()});
        }
    }
    posts
}

fn allowed_mentions_none() -> Value {
    json!({
        "parse": [],
        "users": [],
        "roles": [],
        "replied_user": false,
    })
}

fn cancel_components(cancel: bool, conversation_id: &str) -> Value {
    if !cancel {
        return json!([]);
    }
    json!([{
        "type": 1,
        "components": [{
            "type": 2,
            "style": 4,
            "label": "Stop",
            "custom_id": format!("{CANCEL_CUSTOM_ID_PREFIX}{conversation_id}"),
        }],
    }])
}

fn one_message(text: &str) -> Option<String> {
    split_message(text, MAX_MESSAGE_CHARS, TextUnit::Utf16)
        .into_iter()
        .next()
}

#[allow(
    clippy::map_err_ignore,
    reason = "serializing a serde_json::Value cannot fail: it holds no non-string map keys and \
              serde_json::Number rejects non-finite floats"
)]
fn encode(body: &Value) -> Result<Vec<u8>, TransportError> {
    serde_json::to_vec(body).map_err(|_| TransportError::Response)
}

fn percent_encoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

fn is_interaction_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_INTERACTION_TOKEN_BYTES
        && value.bytes().all(|byte| {
            byte.is_ascii_graphic() && !matches!(byte, b'/' | b'?' | b'#' | b'%' | b'\\')
        })
}

fn is_snowflake(value: &str) -> bool {
    snowflake(value).is_some()
}

pub(super) fn snowflake(value: &str) -> Option<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|parsed| *parsed != 0 && parsed.to_string() == value)
}

fn is_fatal(error: &TransportError) -> bool {
    matches!(error, TransportError::DisallowedIntents)
        || matches!(
            error,
            TransportError::Service { code }
                if code == "http-401"
                    || code == "http-403"
                    || code
                        .strip_prefix("gateway-close-")
                        .and_then(|code| code.parse::<u16>().ok())
                        .is_some_and(|code| FATAL_GATEWAY_CLOSE_CODES.contains(&code))
        )
}

fn gateway_url(raw: &str, production: bool) -> Result<String, TransportError> {
    #[allow(
        clippy::map_err_ignore,
        reason = "url::ParseError names a syntax rule in a fixed string, and the three checks \
                  below reject a well-formed but unacceptable gateway URL as the same \
                  TransportError::Response; the distinction an operator acts on is whether \
                  Discord's URL was refused at all"
    )]
    let mut url = reqwest::Url::parse(raw).map_err(|_| TransportError::Response)?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(TransportError::Response);
    }
    let valid = if production {
        let host = url.host_str().unwrap_or_default();
        url.scheme() == "wss"
            && (host == "gateway.discord.gg"
                || (host.starts_with("gateway-") && host.ends_with(".discord.gg")))
    } else {
        url.scheme() == "ws" && is_loopback_host(url.host_str())
    };
    if !valid {
        return Err(TransportError::Response);
    }
    url.query_pairs_mut()
        .clear()
        .append_pair("v", &API_VERSION.to_string())
        .append_pair("encoding", "json");
    Ok(url.into())
}

fn allowed_asset_url(raw: &str, production: bool) -> bool {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    if production {
        url.scheme() == "https"
            && url
                .host_str()
                .is_some_and(|host| DISCORD_CDN_HOSTS.contains(&host))
    } else {
        url.scheme() == "http" && is_loopback_host(url.host_str())
    }
}

fn is_loopback_host(host: Option<&str>) -> bool {
    let Some(host) = host else {
        return false;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn client() -> Result<reqwest::Client, TransportError> {
    credential_client(REST_TIMEOUT)
        .user_agent(concat!(
            "dekopon-gatewayd/",
            env!("CARGO_PKG_VERSION"),
            " (+https://github.com/dekopon-agents/dekopon)"
        ))
        .build()
        .map_err(super::request_failed)
}

async fn decode(response: reqwest::Response) -> Result<Value, TransportError> {
    let status = response.status();
    let bytes = response.bytes().await.map_err(super::request_failed)?;
    let body =
        serde_json::from_slice::<Value>(&bytes).map_err(TransportError::MalformedResponse)?;
    if status.is_success() {
        return Ok(body);
    }
    let code = body["code"].as_i64().filter(|code| *code != 0).map_or_else(
        || dekopon_core::RemoteText::numbered("http-", i64::from(status.as_u16())),
        |code| dekopon_core::RemoteText::numbered("", code),
    );
    Err(TransportError::Service { code })
}

#[cfg(test)]
mod unit_tests {
    use std::{sync::Arc, time::Duration};

    use dekopon_agent::{CancelVia, ProgressEvent, ProgressSink, attachment::GeneratedImage};
    use dekopon_broker_protocol::ChatTransportKind;
    use dekopon_core::Redacted;
    use dekopon_test_support::{CaptureLayer, Record};
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        time::Instant,
    };
    use tracing::Instrument as _;
    use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

    use super::{
        CANCEL_CUSTOM_ID_PREFIX, Call, ChannelShape, ConversationKind, Cooldowns, DiscordDriver,
        DiscordTransport, InboundReaction as _, LimitScope, LinkPreviews, MAX_MESSAGE_CHARS,
        MessageContent, Route, SessionStarts, SteerAck as _, TextUnit, TypingLease as _,
        allowed_asset_url, cancel_components, client, gateway_url, is_fatal, is_interaction_token,
        percent_encoded, split_message,
    };
    use crate::{
        config::{
            IndicatorSurface, LivenessMode, LivenessSettings, ResolvedLiveness, WorkingReaction,
        },
        progress::{
            Footer, KeepAlive, ProgressDetail, ProgressInputs, ProgressPolicy, ProgressText,
            Templates, Terminal, Visibility,
        },
        session::{Admit, CancelOutcome, SessionCancellation, SessionGate},
        transport::{
            AckToken, CancelPress, ChatDriver as _, LivenessTarget, MessageRef, OutboundReply,
            ReplyTarget, TransportError, TransportIdentity, receive_span,
        },
    };

    const MAX_CUSTOM_ID_BYTES: usize = 100;

    #[derive(Debug)]
    struct Recorded {
        method: String,
        path: String,
        head: String,
        body: Value,
    }

    fn loopback(replies: Vec<(u16, String)>) -> (String, tokio::task::JoinHandle<Vec<Recorded>>) {
        loopback_observed(replies, |_| {})
    }

    fn loopback_observed(
        replies: Vec<(u16, String)>,
        mut observe: impl FnMut(&Recorded) + Send + 'static,
    ) -> (String, tokio::task::JoinHandle<Vec<Recorded>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the stand-in");
        let address = listener.local_addr().expect("the bound address");
        listener
            .set_nonblocking(true)
            .expect("a non-blocking listener");
        let listener = tokio::net::TcpListener::from_std(listener).expect("a tokio listener");
        let server = tokio::spawn(async move {
            let mut recorded = Vec::new();
            for (status, body) in replies {
                let (mut stream, _) = listener.accept().await.expect("one connection per request");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 8192];
                loop {
                    let read = stream.read(&mut buffer).await.expect("read");
                    assert!(read > 0, "a complete request arrives");
                    request.extend_from_slice(&buffer[..read]);
                    let Some(split) = request.windows(4).position(|window| window == b"\r\n\r\n")
                    else {
                        continue;
                    };
                    let head_end = split + 4;
                    let head = String::from_utf8_lossy(&request[..head_end]).into_owned();
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let line = line.to_ascii_lowercase();
                            line.strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap_or_default();
                    if request.len() < head_end + length {
                        continue;
                    }
                    let mut words = head.split_whitespace();
                    let method = words.next().expect("a method").to_owned();
                    let path = words.next().expect("a path").to_owned();
                    let body = if length == 0 {
                        Value::Null
                    } else {
                        serde_json::from_slice(&request[head_end..head_end + length])
                            .expect("a JSON request body")
                    };
                    let request = Recorded {
                        method,
                        path,
                        head,
                        body,
                    };
                    observe(&request);
                    recorded.push(request);
                    break;
                }
                let response = format!(
                    "HTTP/1.1 {status} OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.expect("write");
            }
            recorded
        });
        (format!("http://{address}"), server)
    }

    fn transport(name: &str) -> DiscordTransport {
        DiscordTransport::new(
            name.to_owned(),
            UNREACHABLE.to_owned(),
            "test-token".to_owned(),
            MessageContent::Withheld,
        )
        .expect("transport builds")
    }

    const UNREACHABLE: &str = "http://127.0.0.1:1";

    fn driver(endpoint: &str) -> DiscordDriver {
        DiscordDriver {
            marks: Arc::new(super::marks::Marks::new(
                super::marks::Service::Discord,
                "discord",
            )),
            endpoint: endpoint.to_owned(),
            token: Redacted::new("bot-secret".to_owned()),
            http: client().expect("the shared client builds"),
            production: false,
            rest_cooldowns: dekopon_concurrency::Mutex::new(
                "discord.rest_cooldowns",
                Cooldowns::default(),
            ),
        }
    }

    fn target() -> LivenessTarget {
        LivenessTarget::Discord {
            channel_id: "100".to_owned(),
            message_id: "200".to_owned(),
            conversation_id: "100".to_owned(),
        }
    }

    fn progress_message() -> MessageRef {
        MessageRef {
            target: target(),
            id: "555".to_owned(),
        }
    }

    fn progress_text(text: &str) -> ProgressText {
        ProgressText::for_test(text)
    }

    #[test]
    fn gateway_and_asset_urls_are_origin_bounded() {
        assert!(gateway_url("wss://gateway.discord.gg", true).is_ok());
        assert!(gateway_url("wss://gateway-us-east1-b.discord.gg", true).is_ok());
        assert!(gateway_url("wss://gateway.discord.gg.evil.test", true).is_err());
        assert!(gateway_url("ws://127.0.0.1:9000", false).is_ok());
        assert!(gateway_url("ws://127.0.0.1@evil.test", false).is_err());

        assert!(allowed_asset_url(
            "https://cdn.discordapp.com/attachments/1/2/file.png?ex=1",
            true
        ));
        assert!(!allowed_asset_url(
            "https://cdn.discordapp.com.evil.test/attachments/1/2/file.png",
            true
        ));
        assert!(!allowed_asset_url(
            "https://cdn.discordapp.com@evil.test/attachments/1/2/file.png",
            true
        ));
    }

    #[test]
    fn fatal_gateway_close_codes_stop_instead_of_reconnecting_forever() {
        for code in [4004, 4010, 4011, 4012, 4013] {
            assert!(is_fatal(&TransportError::Service {
                code: dekopon_core::RemoteText::numbered("gateway-close-", i64::from(code)),
            }));
        }
        assert!(is_fatal(&TransportError::DisallowedIntents));
        assert!(!is_fatal(&TransportError::Service {
            code: "gateway-close-4009".into(),
        }));
        for code in ["http-401", "http-403"] {
            assert!(is_fatal(&TransportError::Service { code: code.into() }));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn identify_allowance_is_consumed_only_at_the_send_boundary() {
        let mut transport = transport("discord");
        transport.session_starts = Some(SessionStarts {
            remaining: 2,
            reset_at: Instant::now() + Duration::from_secs(3 * 60 * 60),
        });

        transport
            .prepare_identify()
            .await
            .expect("one Identify is spare");
        assert_eq!(transport.session_starts.expect("limit").remaining, 2);
        transport
            .consume_identify()
            .expect("the send boundary consumes it");
        assert_eq!(transport.session_starts.expect("limit").remaining, 1);
        let prepared = transport.prepare_identify().await;
        for refused in [prepared, transport.consume_identify()] {
            let refused = refused.expect_err("the last Identify is never sent");
            assert!(!is_fatal(&refused), "recovery waits for the reset");
            assert!(refused.to_string().ends_with("it resets in 3h"));
        }
        assert_eq!(transport.session_starts.expect("limit").remaining, 1);
    }

    #[test]
    fn long_answers_split_without_losing_text() {
        let answer = format!("{}\n{}", "a".repeat(1_999), "🦀".repeat(2_001));
        let chunks = split_message(&answer, MAX_MESSAGE_CHARS, TextUnit::Utf16);
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.encode_utf16().count() <= 2_000)
        );
        assert_eq!(chunks.concat(), answer);
    }

    #[tokio::test]
    async fn steering_ack_puts_eyes_on_the_inbound_message() {
        let (endpoint, server) = loopback(vec![(204, String::new())]);
        driver(&endpoint)
            .steer_ack()
            .expect("steering ack")
            .seen(&target())
            .await
            .expect("eyes accepted");
        let recorded = server.await.expect("server joins");
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].method, "PUT");
        assert_eq!(
            recorded[0].path,
            "/api/v10/channels/100/messages/200/reactions/%F0%9F%91%80/@me"
        );
    }

    #[tokio::test]
    async fn typing_and_the_reaction_are_the_calls_discord_documents() {
        let (endpoint, server) = loopback(vec![
            (204, String::new()),
            (204, String::new()),
            (204, String::new()),
        ]);
        let driver = driver(&endpoint);

        driver
            .typing()
            .expect("Discord renews a typing lease")
            .renew(&target())
            .await
            .expect("the pulse is accepted");
        let reaction = driver.reaction().expect("Discord reacts to the question");
        reaction.set(&target(), true).await.expect("added");
        reaction.set(&target(), false).await.expect("removed");

        let recorded = server.await.expect("the stand-in joins");
        assert_eq!(recorded[0].method, "POST");
        assert_eq!(recorded[0].path, "/api/v10/channels/100/typing");
        assert!(
            recorded[0]
                .head
                .to_ascii_lowercase()
                .contains("authorization: bot bot-secret")
        );
        assert_eq!(recorded[1].method, "PUT");
        assert_eq!(
            recorded[1].path,
            "/api/v10/channels/100/messages/200/reactions/%F0%9F%8D%8A/@me"
        );
        assert_eq!(recorded[2].method, "DELETE");
        assert_eq!(recorded[2].path, recorded[1].path);
    }

    #[tokio::test]
    async fn a_progress_message_is_posted_edited_and_deleted() {
        let (endpoint, server) = loopback(vec![
            (200, json!({ "id": "555", "channel_id": "100" }).to_string()),
            (200, "{}".to_owned()),
            (204, String::new()),
        ]);
        let driver = driver(&endpoint);
        let progress = driver.progress().expect("Discord posts progress messages");

        let message = progress
            .post(&target(), &progress_text("Working on it…"), true)
            .await
            .expect("the progress message is posted");
        assert_eq!(message, progress_message());
        progress
            .edit(&message, &progress_text("Running gpt-image…"), true)
            .await
            .expect("the same message is rewritten");
        progress.delete(&message).await.expect("and removed");

        let recorded = server.await.expect("the stand-in joins");
        assert_eq!(recorded[0].method, "POST");
        assert_eq!(recorded[0].path, "/api/v10/channels/100/messages");
        assert_eq!(recorded[0].body["content"], "Working on it…");
        assert_eq!(
            recorded[0].body["message_reference"]["message_id"], "200",
            "the surface answers the question it was asked"
        );
        let button = &recorded[0].body["components"][0]["components"][0];
        assert_eq!(button["type"], 2);
        assert_eq!(button["style"], 4, "a stop control is danger-styled");
        assert_eq!(button["custom_id"], format!("{CANCEL_CUSTOM_ID_PREFIX}100"));
        assert_eq!(recorded[1].method, "PATCH");
        assert_eq!(recorded[1].path, "/api/v10/channels/100/messages/555");
        assert_eq!(recorded[1].body["content"], "Running gpt-image…");
        for request in &recorded[..2] {
            assert_eq!(
                request.body["allowed_mentions"]["parse"],
                json!([]),
                "no edit of gateway text may ping a channel"
            );
        }
        assert_eq!(recorded[2].method, "DELETE");
        assert_eq!(recorded[2].path, "/api/v10/channels/100/messages/555");
    }

    #[tokio::test]
    async fn progress_finalization_clears_the_stored_suppression_flag() {
        use parking_lot::Mutex;
        use std::sync::Arc;

        let states = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&states);
        let mut flags = 0;
        let (endpoint, server) = loopback_observed(
            vec![
                (200, json!({"id": "555", "channel_id": "100"}).to_string()),
                (200, "{}".to_owned()),
                (200, "{}".to_owned()),
            ],
            move |request| {
                if let Some(updated) = request.body["flags"].as_u64() {
                    flags = updated;
                }
                observed.lock().push(flags);
            },
        );
        let driver = driver(&endpoint);
        let progress = driver.progress().unwrap();
        let text = progress_text("https://example.com…");
        let message = progress.post(&target(), &text, false).await.unwrap();
        progress.edit(&message, &text, false).await.unwrap();
        progress
            .finalize(&message, &OutboundReply::text("https://example.com"))
            .await
            .unwrap();
        let recorded = server.await.unwrap();
        for request in &recorded[..2] {
            assert_eq!(request.body["flags"], 4);
            assert_eq!(request.body["allowed_mentions"]["parse"], json!([]));
        }
        assert_eq!(*states.lock(), [4, 4, 0]);
    }

    fn start_stream(
        driver: Arc<DiscordDriver>,
        cancellation: SessionCancellation,
    ) -> (ProgressPolicy, Arc<crate::progress::ProgressAdapter>) {
        let settings = LivenessSettings {
            mode: LivenessMode::Native,
            typing: IndicatorSurface::Off,
            stream: true,
            cancel_button: true,
            ..LivenessSettings::default()
        };
        start_progress(driver, cancellation, settings)
    }

    fn start_progress(
        driver: Arc<DiscordDriver>,
        cancellation: SessionCancellation,
        settings: LivenessSettings,
    ) -> (ProgressPolicy, Arc<crate::progress::ProgressAdapter>) {
        let (policy, sink) = ProgressPolicy::start(ProgressInputs {
            turn: std::sync::Arc::default(),
            driver,
            target: Some(target()),
            reply: ReplyTarget::Discord {
                channel_id: "100".into(),
                reply_to: Some("200".into()),
            },
            transport: "dev".into(),
            detail: ProgressDetail::Plain,
            liveness: Arc::new(ResolvedLiveness {
                settings,
                keep_alive: KeepAlive::default(),
                templates: Templates::resolve(&crate::config::TemplateOverrides::default()).0,
                strangers: crate::config::StrangerReply::default(),
            }),
            settings,
            keep_alive: KeepAlive::default(),
            cancellation,
            max_duration: None,
            visibility: Visibility::Normal,
            answer: crate::progress::AnswerPlace::Progress,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "example".into(),
            max_steps: 8,
        });
        (policy, sink)
    }

    fn message_only() -> LivenessSettings {
        LivenessSettings {
            mode: LivenessMode::Native,
            typing: IndicatorSurface::Off,
            working: WorkingReaction::Off,
            stream: false,
            ..LivenessSettings::default()
        }
    }

    async fn tool_started(word: &str) -> ProgressEvent {
        crate::progress::producer_events("checking", None, Some(word))
            .await
            .into_iter()
            .find(|event| matches!(event, ProgressEvent::ToolStarted { .. }))
            .expect("the call starts")
    }

    #[tokio::test]
    async fn updates_held_back_by_a_rate_limit_are_skipped_and_the_next_one_is_sent() {
        let (held, newest) = (tool_started("probe").await, tool_started("search").await);
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let posted = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&posted);
        let (endpoint, server) = loopback_observed(
            vec![
                (429, json!({"retry_after":1}).to_string()),
                (200, json!({"id":"555","channel_id":"100"}).to_string()),
                (200, "{}".into()),
            ],
            move |request| {
                if request.body["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("search"))
                {
                    notify.notify_one();
                }
            },
        );
        let driver = Arc::new(driver(&endpoint));
        let turn = tracing::info_span!("turn", progress.cooldown_skips = tracing::field::Empty);
        let (mut policy, sink) = turn.in_scope(|| {
            start_progress(
                Arc::clone(&driver),
                SessionCancellation::new(),
                message_only(),
            )
        });
        for _ in 0..4 {
            sink.emit(held.clone());
        }
        let post = Route::new(Call::Post, "100");
        tokio::time::timeout(Duration::from_secs(5), async {
            while driver.rest_cooldown(&post).is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            while let Some(wait) = driver.rest_cooldown(&post) {
                tokio::time::sleep(wait).await;
            }
            sink.emit(newest);
            posted.notified().await;
        })
        .await
        .expect("the update after the wait is sent");
        let answer = Terminal::Answered(OutboundReply::text("answer"));
        assert!(policy.terminal(answer).await.accepted());
        let requests = server.await.unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| &*request.method)
                .collect::<Vec<_>>(),
            ["POST", "POST", "PATCH"]
        );
        assert_eq!(requests[2].body["content"], "answer");
        let skips: Vec<_> = capture
            .records()
            .iter()
            .filter_map(|record| record.field("progress.cooldown_skips").map(str::to_owned))
            .collect();
        assert_eq!(skips, ["3"]);
    }

    #[tokio::test]
    async fn two_refusals_end_the_progress_of_the_turn() {
        let started = tool_started("probe").await;
        let refused = json!({"code":50013}).to_string();
        let (asked, mut asks) = tokio::sync::mpsc::unbounded_channel();
        let (endpoint, server) = loopback_observed(
            vec![
                (403, refused.clone()),
                (403, refused),
                (200, json!({"id":"555","channel_id":"100"}).to_string()),
            ],
            move |_| asked.send(()).unwrap(),
        );
        let (mut policy, sink) = start_progress(
            Arc::new(driver(&endpoint)),
            SessionCancellation::new(),
            message_only(),
        );
        for _ in 0..3 {
            sink.emit(started.clone());
        }
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(5), asks.recv())
                .await
                .unwrap();
        }
        let third = tokio::time::timeout(Duration::from_millis(200), asks.recv()).await;
        assert!(third.is_err(), "progress has ended, so nothing is sent");
        let answer = Terminal::Answered(OutboundReply::text("answer"));
        assert!(policy.terminal(answer).await.accepted());
        let requests = server.await.unwrap();
        assert!(
            requests[..2]
                .iter()
                .all(|request| request.body["content"].as_str().unwrap().contains("probe"))
        );
        assert_eq!(requests[2].body["content"], "answer");
    }

    fn model_text(fragment: &str) -> dekopon_model::ModelText {
        let chunk = json!({"choices": [{"delta": {"content": fragment}}]});
        let events = dekopon_model::events_from_transcript(
            &format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            dekopon_model::TranscriptDialect::ChatCompletions,
        )
        .unwrap();
        dekopon_test_support::scripted_text(&events)
    }

    fn delta(fragment: &str, cumulative_chars: usize) -> ProgressEvent {
        ProgressEvent::TextDelta {
            turn: 2,
            text: model_text(fragment),
            cumulative_chars,
        }
    }

    #[tokio::test]
    async fn the_live_tail_expands_in_place() {
        let events = crate::progress::producer_events("checking", None, Some("probe")).await;
        let [_, started, finished] = events.as_slice() else {
            panic!("expected a tool call")
        };
        let ProgressEvent::ToolFinished { outcome, .. } = finished else {
            panic!("expected an outcome")
        };
        let changed = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&changed);
        let (endpoint, server) = loopback_observed(
            vec![
                (200, json!({"id":"555","channel_id":"100"}).to_string()),
                (200, "{}".into()),
                (200, "{}".into()),
            ],
            move |_| notify.notify_one(),
        );
        let (mut policy, sink) =
            start_stream(Arc::new(driver(&endpoint)), SessionCancellation::new());
        let first = format!("{}🦀", "a".repeat(2199));
        let last = format!("{}\n1\n2\n3\n4\n5\n6", "b".repeat(1288));
        let answer = format!("{first}{last}");
        assert_eq!(answer.chars().count(), 3500);
        sink.emit(started.clone());
        sink.emit(delta(&first, 2200));
        tokio::time::timeout(Duration::from_secs(5), changed.notified())
            .await
            .unwrap();
        sink.emit(finished.clone());
        for _ in 0..3 {
            sink.emit(started.clone());
            sink.emit(finished.clone());
        }
        sink.emit(delta(&last, 3500));
        tokio::time::timeout(Duration::from_secs(5), changed.notified())
            .await
            .unwrap();
        let line = "queue 3 s · 42 tokens";
        let reply = OutboundReply::text(&answer).with_footer(Some(Footer::Custom(line.into())));
        assert!(policy.terminal(Terminal::Answered(reply)).await.accepted());
        assert_eq!(policy.accepted_text().as_ref(), Some(&answer));
        let requests = server.await.unwrap();
        assert_eq!(requests[0].method, "POST");
        for edit in &requests[1..] {
            assert_eq!(edit.method, "PATCH");
            assert_eq!(edit.path, "/api/v10/channels/100/messages/555");
        }
        for request in &requests {
            assert_eq!(request.body["allowed_mentions"]["parse"], json!([]));
        }
        for request in &requests[..2] {
            assert_eq!(
                request.body["components"][0]["components"][0]["custom_id"],
                "stop:100"
            );
        }
        let first = &requests[0].body["embeds"][0];
        assert_eq!(first["description"], format!("…{}🦀", "a".repeat(319)));
        assert!(
            first["footer"]["text"]
                .as_str()
                .unwrap()
                .ends_with(" s · probe running")
        );
        let second = &requests[1].body["embeds"][0];
        assert_eq!(second["description"], "…2\n3\n4\n5\n6");
        let summary = format!(
            "1 earlier · probe {0} · probe {0} · probe {0}",
            outcome.label()
        );
        let (seconds, steps) = second["footer"]["text"]
            .as_str()
            .unwrap()
            .split_once(" s · ")
            .unwrap();
        assert!(seconds.parse::<u64>().unwrap() >= 2);
        assert_eq!(steps, summary);
        let final_body = &requests[2].body;
        assert_eq!(final_body["components"], json!([]));
        let embed = &final_body["embeds"][0];
        assert_eq!(embed["description"], answer);
        assert_eq!(embed["fields"], json!([{"name":"Steps", "value":summary}]));
        assert_eq!(embed["footer"]["text"], line);
    }

    #[tokio::test]
    async fn a_multibyte_answer_keeps_scrolling_past_the_delta_budget() {
        let changed = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&changed);
        let (endpoint, server) = loopback_observed(
            vec![
                (200, json!({"id":"555","channel_id":"100"}).to_string()),
                (200, "{}".into()),
            ],
            move |_| notify.notify_one(),
        );
        let (mut policy, sink) =
            start_stream(Arc::new(driver(&endpoint)), SessionCancellation::new());
        let answer = format!("{}end", "語".repeat(3997));
        sink.emit(delta("old turn", 8));
        sink.text_overflow(3, &model_text(&answer), &model_text(&answer));
        tokio::time::timeout(Duration::from_secs(5), changed.notified())
            .await
            .unwrap();
        policy
            .terminal(Terminal::Answered(OutboundReply::text(&answer)))
            .await;
        let requests = server.await.unwrap();
        assert_eq!(
            requests[0].body["embeds"][0]["description"],
            format!("…{}end", "語".repeat(317))
        );
        assert_eq!(requests[1].body["embeds"][0]["description"], answer);
    }

    async fn request(
        listener: &tokio::net::TcpListener,
        path: &str,
    ) -> (tokio::net::TcpStream, String) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (actual, _, body) = crate::tests::read_http_request_parts(&mut stream)
            .await
            .unwrap();
        assert_eq!(actual, format!("/api/v10/channels/{path}"));
        (stream, body)
    }

    async fn respond(mut stream: tokio::net::TcpStream, status: u16, body: Value) {
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn a_channel_retry_keeps_heartbeats_and_cached_replies_moving() {
        use crate::transport::{ChatTransport as _, TransportEvent};
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::{
            MaybeTlsStream, WebSocketStream,
            tungstenite::{Message, protocol::Role},
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut transport = transport("dev");
        transport.endpoint = format!("http://{address}");
        transport.driver = Arc::new(driver(&transport.endpoint));
        transport
            .channels
            .insert("300".into(), ChannelShape::Channel);
        let client = tokio::net::TcpStream::connect(address).await.unwrap();
        transport.socket = Some(
            WebSocketStream::from_raw_socket(MaybeTlsStream::Plain(client), Role::Client, None)
                .await,
        );
        transport
            .configure_heartbeat(&json!({"heartbeat_interval":60000}))
            .unwrap();
        transport.next_heartbeat = Some(Instant::now() + Duration::from_secs(60));
        let (server, _) = listener.accept().await.unwrap();
        let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let gateway = async {
            for id in ["201", "200", "202"] {
                let TransportEvent::Message(inbound) = transport.next().await.unwrap() else {
                    panic!("expected a message")
                };
                assert_eq!(inbound.message_id.native_id(), Some(id));
                transport
                    .driver
                    .reply(&inbound.reply, OutboundReply::text("answer"))
                    .await
                    .unwrap();
            }
        };
        let discord = async {
            let dispatch = |id: &str, channel: &str| {
                let data = message(json!({"guild_id":"400", "id":id, "channel_id":channel}));
                let sequence = id.parse::<u64>().unwrap();
                let frame = json!({"op":0, "t":"MESSAGE_CREATE", "s":sequence, "d":data});
                Message::text(frame.to_string())
            };
            let answer = async |channel: &str, id: &str| {
                let (post, body) = request(&listener, &format!("{channel}/messages")).await;
                let body: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(body["message_reference"]["message_id"], id);
                respond(post, 200, json!({"id":"500", "channel_id":channel})).await;
            };
            peer.send(dispatch("200", "100")).await.unwrap();
            let (first, _) = request(&listener, "100").await;
            peer.send(Message::text(r#"{"op":1}"#)).await.unwrap();
            let heartbeat = peer.next().await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(heartbeat.to_text().unwrap()).unwrap(),
                json!({"op":1,"d":200})
            );
            peer.send(Message::text(r#"{"op":11}"#)).await.unwrap();
            peer.send(dispatch("201", "300")).await.unwrap();
            peer.send(dispatch("202", "100")).await.unwrap();
            answer("300", "201").await;
            respond(first, 503, json!({})).await;
            let (retry, _) = request(&listener, "100").await;
            respond(retry, 200, json!({"type":0})).await;
            answer("100", "200").await;
            answer("100", "202").await;
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(gateway, discord)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_stalled_channel_body_and_a_rate_limit_can_both_be_retried() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let driver = driver(&format!("http://{}", listener.local_addr().unwrap()));
        let discord = async {
            let (mut stalled, _) = request(&listener, "100").await;
            stalled
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                .await
                .unwrap();
            let (second, _) = request(&listener, "100").await;
            let earliest_retry = Instant::now() + Duration::from_secs(1);
            respond(second, 429, json!({"retry_after":1})).await;
            let (third, _) = request(&listener, "100").await;
            assert!(Instant::now() >= earliest_retry);
            respond(third, 200, json!({"type":11, "parent_id":"50"})).await;
        };
        let (shape, ()) = tokio::time::timeout(super::CHANNEL_LOOKUP_BUDGET, async {
            tokio::join!(driver.channel_shape("100", "dev"), discord)
        })
        .await
        .unwrap();
        assert_eq!(
            shape,
            Some(ChannelShape::Thread {
                parent: "50".into()
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_cooldown_longer_than_the_lookup_budget_releases_the_queue() {
        let mut transport = transport("dev");
        let route = Route::new(Call::FetchChannel, "100");
        transport
            .driver
            .record_rate_limit(&route, &json!({"retry_after":30}))
            .unwrap();
        for id in 1..=super::MAX_WAITING_MESSAGES + 1 {
            transport
                .routable(
                    &message(json!({"id": id.to_string(), "guild_id":"400"})),
                    &tracing::Span::none(),
                )
                .await
                .unwrap();
        }
        assert_eq!(transport.waiting["100"].len(), super::MAX_WAITING_MESSAGES);
        assert_eq!(transport.resolving.len(), 1);
        let (channel, shape) = futures_util::StreamExt::next(&mut transport.resolving)
            .await
            .unwrap();
        assert!(shape.is_none());
        assert!(transport.driver.rest_cooldown(&route).is_some());
        transport.finish_lookup(channel, shape).unwrap();
        assert!(transport.waiting.is_empty());
        assert!(transport.pending.is_empty());
    }

    #[tokio::test]
    async fn a_final_global_429_blocks_every_call_and_a_shorter_limit_cannot_clear_it() {
        let (endpoint, server) = loopback(vec![
            (429, json!({"retry_after":0}).to_string()),
            (429, json!({"retry_after":60, "global":true}).to_string()),
            (429, json!({"retry_after":1, "global":true}).to_string()),
        ]);
        let driver = driver(&endpoint);
        let post = driver
            .create_message(
                "100",
                &json!({}),
                &mut super::Receipt::default().sending(super::Part::Words(0)),
            )
            .await;
        assert!(matches!(
            post,
            Err(TransportError::ReplyRefused {
                status: 429,
                service_code: None,
            })
        ));
        let until = driver
            .rest_cooldowns
            .lock()
            .global
            .expect("the final limit is shared");
        let refresh = driver.refresh_asset_url("300", "200", "400").await;
        assert!(matches!(refresh, Err(TransportError::Service { code }) if code == "http-429"));
        assert_eq!(driver.rest_cooldowns.lock().global, Some(until));
        let other = driver
            .create_message(
                "300",
                &json!({}),
                &mut super::Receipt::default().sending(super::Part::Words(0)),
            )
            .await
            .unwrap_err();
        assert!(matches!(other, TransportError::RestCooldown));
        assert_eq!(other.category(), "rest-cooldown");
        let edit = driver
            .progress()
            .unwrap()
            .finalize(&progress_message(), &OutboundReply::text("answer"))
            .await;
        assert!(
            matches!(edit, Err(TransportError::ProgressCooldown)),
            "{edit:?}"
        );
        let lookup = driver.channel_shape("500", "dev");
        let held = tokio::time::timeout(Duration::from_millis(100), lookup).await;
        assert!(held.is_err(), "{held:?}");
        assert_eq!(server.await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn a_limit_in_one_channel_leaves_answers_and_lookups_elsewhere_moving() {
        let (endpoint, server) = loopback(vec![
            (429, json!({"retry_after":60, "global":false}).to_string()),
            (200, json!({"id":"500","channel_id":"300"}).to_string()),
            (200, json!({"type":0}).to_string()),
        ]);
        let driver = driver(&endpoint);
        let reply = async |channel: &str| {
            let target = ReplyTarget::Discord {
                channel_id: channel.into(),
                reply_to: None,
            };
            driver.reply(&target, OutboundReply::text("answer")).await
        };
        assert!(matches!(
            reply("100").await,
            Err(TransportError::ReplyRefused { status: 429, .. })
        ));
        let elsewhere = tokio::time::timeout(Duration::from_secs(5), async {
            (reply("300").await, driver.channel_shape("500", "dev").await)
        })
        .await;
        assert!(
            matches!(elsewhere, Ok((Ok(()), Some(ChannelShape::Channel)))),
            "{elsewhere:?}"
        );
        assert!(matches!(
            reply("100").await,
            Err(TransportError::RestCooldown)
        ));
        assert_eq!(server.await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn a_limit_holds_only_its_own_kind_of_call() {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&asked);
        let limited = json!({"retry_after":60, "global":false}).to_string();
        let (endpoint, server) = loopback_observed(vec![(429, limited); 20], move |_| {
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        let driver = driver(&endpoint);
        let (target, message) = (target(), progress_message());
        let text = OutboundReply::text("answer");
        let lookup = async |call, path: &str| {
            let route = Route::new(call, "100");
            let limit = super::LOOKUP_TIMEOUT;
            driver.lookup(&route, path, "dev", "event", limit).await
        };
        let round = async || {
            let progress = driver.progress().unwrap();
            assert!(lookup(Call::FetchChannel, "channels/100").await.is_err());
            assert!(lookup(Call::FetchRoles, "guilds/100/roles").await.is_err());
            assert!(
                driver
                    .create_message(
                        "100",
                        &json!({}),
                        &mut super::Receipt::default().sending(super::Part::Words(0))
                    )
                    .await
                    .is_err()
            );
            [
                driver.set(&target, true).await,
                driver.set(&target, false).await,
                progress.finalize(&message, &text).await,
                progress.delete(&message).await,
                driver.renew(&target).await,
            ]
        };
        for limited in round().await {
            assert!(
                matches!(&limited, Err(TransportError::Service { code }) if code == "http-429"),
                "{limited:?}"
            );
        }
        assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 8);
        let live = driver
            .post_liveness_message(&target, json!({}), false, LinkPreviews::Default)
            .await
            .map(|_| ());
        let held = round().await;
        for held in held.into_iter().chain([driver.seen(&target).await, live]) {
            assert!(
                matches!(held, Err(TransportError::ProgressCooldown)),
                "{held:?}"
            );
        }
        assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 8);
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_keeps_its_longest_end_and_leaves_the_map_once_over() {
        let mut waits = Cooldowns::default();
        let [first, second] = ["100", "300"].map(|channel| Route::new(Call::Post, channel));
        waits.begin(&first, LimitScope::Route, Duration::from_secs(60));
        waits.begin(&first, LimitScope::Route, Duration::from_secs(1));
        assert_eq!(waits.remaining(&first), Some(Duration::from_secs(60)));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(waits.remaining(&first), None);
        waits.begin(&second, LimitScope::Route, Duration::from_secs(1));
        assert_eq!(waits.routes.keys().collect::<Vec<_>>(), [&second]);
    }

    #[tokio::test]
    async fn a_stalled_upload_does_not_block_other_channels() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let driver = driver(&endpoint);
        let target = |channel: &str| ReplyTarget::Discord {
            channel_id: channel.into(),
            reply_to: None,
        };
        let image = || GeneratedImage::from_png(b"\x89PNG\r\n\x1a\n".to_vec()).unwrap();
        let slow = target("100");
        let upload = driver.reply(&slow, OutboundReply::with_images("photo", vec![image()]));
        let (started, wait) = tokio::sync::oneshot::channel();
        let other = async {
            wait.await.unwrap();
            driver
                .reply(&target("300"), OutboundReply::text("answer"))
                .await
                .unwrap();
            driver.refresh_asset_url("300", "200", "400").await.unwrap();
            driver
                .reply(
                    &target("300"),
                    OutboundReply::with_images("other", vec![image()]),
                )
                .await
                .unwrap();
        };
        let discord = async {
            let (held, body) = request(&listener, "100/messages").await;
            assert!(body.contains("asset-1.png"));
            started.send(()).unwrap();
            let (post, body) = request(&listener, "300/messages").await;
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap()["content"],
                "answer"
            );
            respond(post, 200, json!({"id":"500","channel_id":"300"})).await;
            let (refresh, _) = request(&listener, "300/messages/200").await;
            respond(
                refresh,
                200,
                json!({"attachments":[{"id":"400","url":format!("{endpoint}/fresh")}]}),
            )
            .await;
            let (second, body) = request(&listener, "300/messages").await;
            assert!(body.contains("asset-1.png"));
            for (stream, channel) in [(second, "300"), (held, "100")] {
                respond(stream, 200, json!({"id":"501","channel_id":channel, "attachments":[{"id":"400","filename":"asset-1.png"}]})).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(upload, other, discord)
        })
        .await
        .unwrap()
        .0
        .unwrap();
    }

    #[tokio::test]
    async fn long_replies_keep_order_and_end_with_one_summary_and_footer() {
        let (endpoint, server) = loopback(vec![
            (200, json!({"id":"555","channel_id":"100"}).to_string()),
            (200, json!({"id":"556","channel_id":"100"}).to_string()),
        ]);
        let first = "🦀".repeat(2048);
        let mut reply = OutboundReply::text(format!("{first}last"))
            .with_footer(Some(Footer::Custom("42 tokens".into())));
        reply.steps = Some("probe succeeded".into());
        driver(&endpoint)
            .reply(
                &ReplyTarget::Discord {
                    channel_id: "100".into(),
                    reply_to: Some("200".into()),
                },
                reply,
            )
            .await
            .unwrap();
        let posts = server.await.unwrap();
        let head = &posts[0].body["embeds"][0];
        assert_eq!(head["description"], first);
        assert!(head.get("fields").is_none() && head.get("footer").is_none());
        assert_eq!(posts[0].body["message_reference"]["message_id"], "200");
        assert!(posts[1].body.get("message_reference").is_none());
        let last = &posts[1].body["embeds"][0];
        assert_eq!(last["description"], "last");
        assert_eq!(
            last["fields"],
            json!([{"name":"Steps","value":"probe succeeded"}])
        );
        assert_eq!(last["footer"]["text"], "42 tokens");
    }

    #[tokio::test]
    async fn a_text_bounded_to_one_message_is_one_post() {
        let target = ReplyTarget::Discord {
            channel_id: "100".to_owned(),
            reply_to: None,
        };
        let whole = "x".repeat(super::MAX_DESCRIPTION);
        assert_eq!(target.bound_to_one_message(&whole), whole);
        for long in [format!("up:\n\n{whole}"), "😀".repeat(2_049)] {
            let text = target.bound_to_one_message(&long);
            assert!(text.contains("truncated by the gateway"), "{text}");
            // The stand-in answers one request, so a second post would fail.
            let (endpoint, server) =
                loopback(vec![(200, r#"{"id":"300","channel_id":"100"}"#.to_owned())]);
            driver(&endpoint)
                .reply(&target, OutboundReply::text(text.clone()))
                .await
                .unwrap();
            let posted = server.await.unwrap();
            assert_eq!(posted[0].body["embeds"][0]["description"], text);
        }
    }

    #[tokio::test]
    async fn a_discord_final_edit_is_unconfirmed_only_when_the_429_body_times_out() {
        use crate::transport::PostFate;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let driver = driver(&format!("http://{}", listener.local_addr().unwrap()));
        let message = progress_message();
        let reply = OutboundReply::text("the answer");
        let edit = async |body: &[u8]| {
            let finalize = driver.finalize_in_place(&message, &reply, LinkPreviews::Default);
            tokio::pin!(finalize);
            let (mut socket, _) = tokio::select! {
                request = request(&listener, "100/messages/555") => request,
                result = &mut finalize => panic!("expected an edit request, got {result:?}"),
            };
            socket
                .write_all(b"HTTP/1.1 429 Busy\r\nContent-Length: 1\r\n\r\n")
                .await
                .unwrap();
            socket.write_all(body).await.unwrap();
            finalize.await.unwrap_err()
        };

        let stalled = edit(b"").await;
        assert_eq!(stalled.fate(), PostFate::Unconfirmed, "{stalled:?}");
        assert!(matches!(&stalled, TransportError::Request(source)
            if source.downcast_ref::<reqwest::Error>()
                .is_some_and(|error| error.is_timeout() && error.is_decode())));

        let malformed = edit(b"{").await;
        assert_eq!(malformed.fate(), PostFate::Refused, "{malformed:?}");
        assert!(matches!(&malformed, TransportError::Service { code } if code == "http-429"));
    }

    #[tokio::test]
    async fn an_answer_finalizes_in_place_or_says_why_it_cannot() {
        let (endpoint, server) = loopback(vec![(200, "{}".to_owned())]);
        let driver = driver(&endpoint);
        let progress = driver.progress().expect("Discord posts progress messages");

        progress
            .finalize(&progress_message(), &OutboundReply::text("the answer"))
            .await
            .expect("the answer replaces the progress message");

        let too_long = progress
            .finalize(
                &progress_message(),
                &OutboundReply::text("x".repeat(super::MAX_DESCRIPTION + 1)),
            )
            .await
            .expect_err("an answer past the ceiling is more than one message");
        assert!(
            matches!(&too_long, TransportError::Service { code } if code == "answer-too-long"),
            "{too_long:?}"
        );

        let png = GeneratedImage::from_png(b"\x89PNG\r\n\x1a\n".to_vec()).expect("a PNG fixture");
        let attached = progress
            .finalize(
                &progress_message(),
                &OutboundReply::with_images("here it is", vec![png]),
            )
            .await
            .expect_err("only a fresh Create Message uploads attachments");
        assert!(
            matches!(&attached, TransportError::Service { code } if code == "answer-has-attachments"),
            "{attached:?}"
        );

        let recorded = server.await.expect("the stand-in joins");
        assert_eq!(
            recorded.len(),
            1,
            "a refusal that cannot land in place sends nothing"
        );
        assert_eq!(recorded[0].method, "PATCH");
        assert_eq!(recorded[0].body["content"], "the answer");
        assert_eq!(
            recorded[0].body["components"],
            json!([]),
            "the stop control goes with the answer"
        );
    }

    #[tokio::test]
    async fn only_the_requesters_stop_changes_the_partial_answer_and_controls() {
        let mut transport = transport("dev");
        let incoming = transport
            .routable(
                &message(json!({})),
                &receive_span(ChatTransportKind::Discord),
            )
            .await
            .unwrap()
            .unwrap();
        let gate = SessionGate::new(1);
        let Admit::Admitted(admission, _, _) = gate.admit(
            &crate::tests::journal_route(),
            incoming,
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("admitted the question")
        };
        let (posted, mut posts) = tokio::sync::mpsc::channel(4);
        let (endpoint, server) = loopback_observed(
            vec![
                (200, json!({"id": "555", "channel_id": "100"}).to_string()),
                (204, String::new()),
                (204, String::new()),
                (200, "{}".into()),
            ],
            move |request| posted.try_send(request.body.clone()).unwrap(),
        );
        let driver = Arc::new(driver(&endpoint));
        let (mut policy, sink) = start_stream(Arc::clone(&driver), admission.cancellation());
        sink.emit(delta("partial", 7));
        let live = tokio::time::timeout(Duration::from_secs(5), posts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live["embeds"][0]["description"], "partial");
        let button = &live["components"][0]["components"][0];
        assert_eq!(button["label"], "Stop");
        for (id, user, expected) in [
            ("300", "43", CancelOutcome::OtherSubject),
            ("301", "42", CancelOutcome::Cancelled),
        ] {
            let (press, request) = transport
                .cancel_press(
                    &json!({
                        "id": id, "token":"interaction-token-1", "type":3, "channel_id":"100",
                        "data": {"component_type":2, "custom_id":button["custom_id"]},
                        "message":{"id":"555"}, "member":{"user":{"id":user}}
                    }),
                    &receive_span(ChatTransportKind::Discord),
                )
                .unwrap()
                .unwrap();
            driver.cancel_button().unwrap().ack(&press).await.unwrap();
            assert_eq!(posts.recv().await.unwrap(), json!({"type":6}));
            assert_eq!(gate.cancel(&request).running, expected);
            assert_eq!(admission.cancellation().source().is_some(), user == "42");
        }
        let requests = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        policy.terminal(Terminal::Silent).await;
        for ack in &requests[1..3] {
            assert_eq!(ack.method, "POST");
            assert!(!ack.head.to_ascii_lowercase().contains("authorization"));
        }
        assert_eq!(
            requests[1].path,
            "/api/v10/interactions/300/interaction-token-1/callback"
        );
        assert_eq!(requests[3].method, "PATCH");
        assert_eq!(requests[3].path, "/api/v10/channels/100/messages/555");
        assert_eq!(
            requests[3].body["content"],
            format!("partial\n\n{}", crate::session::STOPPED_REPLY)
        );
        assert_eq!(requests[3].body["embeds"], json!([]));
        assert_eq!(requests[3].body["components"], json!([]));
    }

    #[tokio::test]
    async fn an_acknowledgment_token_that_is_not_discords_is_refused() {
        let driver = driver(UNREACHABLE);
        let button = driver.cancel_button().expect("Discord has a stop button");

        for ack in [
            AckToken::Slack {
                envelope_id: "other".into(),
            },
            AckToken::Telegram {
                callback_query_id: "9".to_owned(),
            },
            AckToken::Discord {
                interaction_id: "300".to_owned(),
                interaction_token: "../../channels/100/messages".to_owned(),
            },
            AckToken::Discord {
                interaction_id: "not-a-snowflake".to_owned(),
                interaction_token: "interaction-token-1".to_owned(),
            },
        ] {
            let refused = button
                .ack(&CancelPress {
                    target: target(),
                    subject: "drn:discord:user::42".to_owned(),
                    ack,
                })
                .await
                .expect_err("the acknowledgment is refused");
            assert_eq!(refused.category(), "response");
        }

        assert!(is_interaction_token("aW50ZXJhY3Rpb246MTIz.abc-_~"));
        assert!(!is_interaction_token(""));
        assert!(!is_interaction_token("has space"));
        assert!(!is_interaction_token("has/slash"));
    }

    #[test]
    fn only_this_gateways_button_becomes_a_cancel_request() {
        let mut transport = transport("elote");
        transport.identity = TransportIdentity {
            user_id: Some("999".to_owned()),
            handle: None,
        };
        let press = |overrides: Value| {
            let mut interaction = json!({
                "id": "300",
                "token": "interaction-token-1",
                "type": 3,
                "channel_id": "100",
                "data": { "component_type": 2, "custom_id": "stop:100" },
                "message": { "id": "555" },
                "member": { "user": { "id": "42" } },
            });
            for (key, value) in overrides.as_object().expect("an object of overrides") {
                interaction[key] = value.clone();
            }
            interaction
        };

        let span = receive_span(ChatTransportKind::Discord);
        let (pressed, request) = transport
            .cancel_press(&press(json!({})), &span)
            .expect("a well-formed envelope")
            .expect("this gateway's own button");
        assert_eq!(request.transport, "elote");
        assert_eq!(
            request.place,
            crate::transport::StopPlace::Key("100".to_owned())
        );
        assert_eq!(request.subject, "drn:discord:user::42");
        assert_eq!(request.via, CancelVia::Button);
        assert_eq!(pressed.subject, request.subject);
        assert_eq!(
            pressed.ack,
            AckToken::Discord {
                interaction_id: "300".to_owned(),
                interaction_token: "interaction-token-1".to_owned(),
            }
        );
        assert_eq!(
            pressed.target,
            LivenessTarget::Discord {
                channel_id: "100".to_owned(),
                message_id: "555".to_owned(),
                conversation_id: "100".to_owned(),
            },
            "the press names the message the button was on"
        );

        let direct = press(json!({ "member": null, "user": { "id": "42" } }));
        assert!(
            transport
                .cancel_press(&direct, &span)
                .expect("a well-formed envelope")
                .is_some()
        );

        for ignored in [
            press(json!({ "type": 2 })),
            press(json!({ "data": { "component_type": 2, "custom_id": "vote:100" } })),
            press(json!({ "channel_id": "101" })),
            press(json!({ "token": null })),
            press(json!({ "member": { "user": { "id": "999" } } })),
        ] {
            assert!(
                transport
                    .cancel_press(&ignored, &span)
                    .expect("a refusal is not a transport failure")
                    .is_none(),
                "{ignored} should not stop a run"
            );
        }
    }

    #[tokio::test]
    async fn a_stop_pressed_in_a_thread_names_the_conversation_routing_minted() {
        let mut transport = transport("elote");
        transport.identity = TransportIdentity {
            user_id: Some("999".to_owned()),
            handle: None,
        };
        transport.channels.insert(
            "100".to_owned(),
            ChannelShape::Thread {
                parent: "50".to_owned(),
            },
        );
        let span = receive_span(ChatTransportKind::Discord);
        let routed = transport
            .routable(
                &message(json!({ "guild_id": "300", "mentions": [{ "id": "999" }] })),
                &span,
            )
            .instrument(span.clone())
            .await
            .expect("a routable message")
            .expect("the thread places the message");
        drop(span);
        let target = routed.liveness.clone().expect("a live Discord message");

        let (endpoint, server) = loopback(vec![(
            200,
            json!({ "id": "555", "channel_id": "100" }).to_string(),
        )]);
        driver(&endpoint)
            .progress()
            .expect("Discord posts progress messages")
            .post(&target, &progress_text("Working on it…"), true)
            .await
            .expect("the progress message is posted");
        let recorded = server.await.expect("the stand-in joins");
        let custom_id = recorded[0].body["components"][0]["components"][0]["custom_id"]
            .as_str()
            .expect("the button carries a custom_id")
            .to_owned();

        let span = receive_span(ChatTransportKind::Discord);
        let (_, request) = transport
            .cancel_press(
                &json!({
                    "id": "300",
                    "token": "interaction-token-1",
                    "type": 3,
                    "channel_id": "100",
                    "data": { "component_type": 2, "custom_id": custom_id },
                    "message": { "id": "555" },
                    "member": { "user": { "id": "42" } },
                }),
                &span,
            )
            .expect("a well-formed envelope")
            .expect("this gateway's own button");

        assert_eq!(
            request.place,
            crate::transport::StopPlace::Key(routed.conversation.key())
        );
        assert_eq!(routed.conversation.key(), "50:100");
        assert_eq!(request.via, CancelVia::Button);
    }

    #[test]
    fn a_stop_buttons_custom_id_fits_discords_ceiling() {
        let components = cancel_components(true, &format!("{0}:{0}", u64::MAX));
        let widest = components[0]["components"][0]["custom_id"]
            .as_str()
            .expect("the button carries a custom_id");
        assert!(widest.starts_with(CANCEL_CUSTOM_ID_PREFIX), "{widest}");
        assert!(widest.len() <= MAX_CUSTOM_ID_BYTES, "{widest}");
        assert_eq!(percent_encoded("🍊"), "%F0%9F%8D%8A");
        assert_eq!(percent_encoded("a-b_c.d~e"), "a-b_c.d~e");
    }

    #[tokio::test]
    async fn every_dropped_message_records_why_on_its_receive_span() {
        let mut transport = transport("elote");
        transport.identity = TransportIdentity {
            user_id: Some("999".to_owned()),
            handle: None,
        };
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();

        for (dropped, reason, level) in [
            (message(json!({ "type": 6 })), "message-type", "DEBUG"),
            (
                message(json!({ "author": { "id": "7", "bot": true } })),
                "bot-authored",
                "DEBUG",
            ),
            (
                message(json!({ "channel_id": null })),
                "malformed-envelope",
                "INFO",
            ),
            (
                message(json!({ "author": { "id": "999" } })),
                "self-authored",
                "DEBUG",
            ),
            (
                message(json!({ "guild_id": "300", "content": "  " })),
                "content-withheld",
                "INFO",
            ),
            (
                message(json!({
                    "guild_id": "300", "content": "",
                    "sticker_items": [{ "id": "500", "name": "wave", "format_type": 1 }]
                })),
                "content-withheld",
                "INFO",
            ),
        ] {
            capture.clear();
            let span = receive_span(ChatTransportKind::Discord);
            let routed = transport
                .routable(&dropped, &span)
                .instrument(span.clone())
                .await
                .expect("a drop is not a transport failure");
            assert!(routed.is_none(), "{dropped} routed");
            drop(span);
            assert_reason(&capture, reason);
            let events = capture.events_where(
                "dekopon_gatewayd::audit",
                &[
                    ("audit.event", "gateway.message.dropped"),
                    ("drop.reason", reason),
                ],
            );
            assert_eq!(events.len(), 1, "{events:?}");
            assert!(matches!(&events[0], Record::Event { level: actual, .. } if *actual == level));
        }

        capture.clear();
        let span = receive_span(ChatTransportKind::Discord);
        let routed = transport
            .routable(
                &message(json!({
                    "guild_id": "300", "content": "", "mention_roles": ["301"],
                    "type": 19, "referenced_message": { "content": "readable" }
                })),
                &span,
            )
            .instrument(span.clone())
            .await
            .expect("a drop is not a transport failure");
        assert!(routed.is_none(), "a withheld role mention routed");
        drop(span);
        assert!(capture.records().iter().any(|record| {
            matches!(
                record,
                Record::Span {
                    name: "transport.receive",
                    ..
                }
            ) && record.field("mention.roles") == Some("true")
        }));
        let events = capture.events_where(
            "dekopon_gatewayd::audit",
            &[
                ("audit.event", "gateway.message.dropped"),
                ("drop.reason", "content-withheld"),
            ],
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].field("mention.roles"), Some("true"));
        assert_eq!(events[0].field("subject"), Some("drn:discord:user::42"));

        let span = receive_span(ChatTransportKind::Discord);
        assert!(
            transport
                .routable(&message(json!({})), &span)
                .instrument(span.clone())
                .await
                .expect("a routable message")
                .is_some(),
            "an ordinary message routes"
        );
        drop(span);
    }

    #[tokio::test]
    async fn arrival_ends_at_receipt_and_leaves_out_the_role_and_channel_lookups() {
        const LOOKUP: Duration = Duration::from_millis(300);
        let (endpoint, _roles) = loopback_observed(vec![(200, "[]".to_owned())], |_| {
            std::thread::sleep(LOOKUP);
        });
        let mut transport = DiscordTransport::new(
            "elote".to_owned(),
            endpoint,
            "test-token".to_owned(),
            MessageContent::Withheld,
        )
        .unwrap();
        transport.identity = TransportIdentity {
            user_id: Some("999".to_owned()),
            handle: None,
        };
        let sent = std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            - Duration::from_secs(60);
        let id = (u64::try_from(sent.as_millis()).unwrap() - 1_420_070_400_000) << 22;
        let deferred = transport
            .routable(
                &message(json!({
                    "id": id.to_string(), "guild_id": "300", "mention_roles": ["301"]
                })),
                &tracing::Span::none(),
            )
            .await
            .unwrap();
        assert!(deferred.is_none());
        tokio::time::sleep(LOOKUP).await;
        transport
            .finish_lookup("100".to_owned(), Some(ChannelShape::Channel))
            .unwrap();
        let Some(super::Pending::Message(placed)) = transport.pending.pop_front() else {
            panic!("the resolved channel places the message");
        };
        let arrival = placed.message.arrival.unwrap();
        assert!(arrival.took >= Duration::from_secs(60), "{arrival:?}");
        assert!(
            arrival.elapsed() - arrival.took >= LOOKUP * 2,
            "{arrival:?}"
        );
    }

    #[tokio::test]
    async fn a_guild_message_that_cannot_be_placed_is_dropped_as_conversation_unresolved() {
        let mut transport = transport("elote");
        transport.identity = TransportIdentity {
            user_id: Some("999".to_owned()),
            handle: None,
        };
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();

        let span = receive_span(ChatTransportKind::Discord);
        let routed = transport
            .routable(
                &message(json!({ "guild_id": "300", "mentions": [{ "id": "999" }] })),
                &span,
            )
            .instrument(span.clone())
            .await
            .expect("a drop is not a transport failure");
        assert!(
            routed.is_none(),
            "a guild message was placed without a lookup"
        );
        let (channel, shape) = futures_util::StreamExt::next(&mut transport.resolving)
            .await
            .unwrap();
        assert!(shape.is_none());
        transport.finish_lookup(channel, shape).unwrap();
        drop(span);
        assert_reason(&capture, "conversation-unresolved");

        transport.channels.insert(
            "100".to_owned(),
            ChannelShape::Thread {
                parent: "50".to_owned(),
            },
        );
        let span = receive_span(ChatTransportKind::Discord);
        let routed = transport
            .routable(
                &message(json!({
                    "id": "201",
                    "guild_id": "300",
                    "mentions": [{ "id": "999" }]
                })),
                &span,
            )
            .instrument(span.clone())
            .await
            .expect("a routable message")
            .expect("the cached shape places the message");
        assert_eq!(routed.conversation.kind, ConversationKind::Thread);
        assert_eq!(routed.conversation.container.as_deref(), Some("300"));
        assert_eq!(routed.conversation.id, "50");
        assert_eq!(routed.conversation.thread.as_deref(), Some("100"));
        assert_eq!(routed.conversation.key(), "50:100");
    }

    fn message(overrides: Value) -> Value {
        let mut message = json!({
            "type": 0,
            "id": "200",
            "channel_id": "100",
            "content": "hello",
            "author": { "id": "42" },
            "attachments": [],
        });
        for (key, value) in overrides.as_object().expect("an object of overrides") {
            message[key] = value.clone();
        }
        message
    }

    fn files(name: &str, ids: std::ops::Range<u64>) -> Value {
        ids.map(|id| {
            json!({
                "id": id.to_string(), "filename": name, "content_type": "image/png",
                "size": 4, "url": format!("{UNREACHABLE}/{id}")
            })
        })
        .collect()
    }

    async fn direct(overrides: Value) -> super::InboundMessage {
        let mut transport = transport("elote");
        transport.identity.user_id = Some("999".to_owned());
        transport
            .routable(&message(overrides), &tracing::Span::none())
            .await
            .expect("a direct message is no transport failure")
            .expect("a direct message is never dropped")
    }

    #[tokio::test]
    async fn a_reply_quotes_what_discord_sends_of_the_message_it_answers() {
        const REPLIED: &str = "[quoted Discord message, which this one replies to — ";
        let author = json!({ "id": "43", "username": "alice\"]\n" });
        for (original, quote) in [
            (
                json!({ "author": author, "content": "stop <@999>" }),
                format!(
                    "\n{REPLIED}author: \"alice\\\"]\\n\"; author id: \"43\"]\nstop <@999>\n[/quoted Discord message]"
                ),
            ),
            (
                json!({ "author": { "id": "43" }, "content": "", "attachments": [] }),
                format!(
                    "\n{REPLIED}author: unavailable; author id: \"43\"]\n[quoted content unavailable]\n[/quoted Discord message]"
                ),
            ),
            (
                json!({
                    "author": { "id": "43", "username": "bob" }, "content": "",
                    "message_reference": { "type": 1, "channel_id": "101", "message_id": "198" },
                    "message_snapshots": [{ "message": { "content": "news", "attachments": [] } }]
                }),
                format!(
                    "\n{REPLIED}author: \"bob\"; author id: \"43\"]\n[quoted Discord forward — author: unavailable]\nnews\n[/quoted Discord forward]\n[/quoted Discord message]"
                ),
            ),
            (
                Value::Null,
                format!("\n{REPLIED}it is gone]\n[/quoted Discord message]"),
            ),
            (
                json!({ "author": { "id": "999", "bot": true }, "content": "my answer" }),
                String::new(),
            ),
        ] {
            let reply = direct(json!({ "type": 19, "referenced_message": original })).await;
            assert_eq!(reply.text, format!("hello{quote}"));
            assert_eq!(reply.control_text(), "hello");
        }
        let unknown = direct(json!({ "type": 19 })).await;
        assert_eq!(
            unknown.text,
            format!("hello\n{REPLIED}it is unavailable]\n[/quoted Discord message]")
        );
    }

    #[tokio::test]
    async fn quoted_files_keep_their_source_and_count_toward_the_limit_of_one_message() {
        let reply = |own: u64, quoted: u64| {
            direct(json!({
                "type": 19, "attachments": files("own.png", 500..500 + own),
                "referenced_message": {
                    "id": "199", "channel_id": "100", "author": { "id": "43" },
                    "content": "", "attachments": files("theirs.png", 600..600 + quoted)
                }
            }))
        };
        let source = |inbound: &super::InboundMessage, index: usize| {
            let Some(super::AssetSourceRef::Discord {
                channel_id,
                message_id,
                url,
                ..
            }) = inbound.assets[index].source.clone()
            else {
                panic!("a Discord source");
            };
            (channel_id, message_id, url)
        };
        let full = reply(4, 6).await;
        assert_eq!(full.assets.len(), 10);
        assert_eq!(full.refusal(), None);
        assert_eq!(source(&full, 3).1, "200");
        assert_eq!(
            source(&full, 4),
            (
                "100".to_owned(),
                "199".to_owned(),
                format!("{UNREACHABLE}/600")
            )
        );
        assert!(!full.text.contains("unavailable]"), "{}", full.text);

        let over = reply(5, 6).await;
        assert_eq!(over.assets.len(), 10);
        assert_eq!(over.refusal(), Some(super::InputRefusal::TooMuch));

        let forward = direct(json!({
            "content": "",
            "message_reference": { "type": 1, "channel_id": "101", "message_id": "198" },
            "message_snapshots": [{ "message": {
                "content": "", "attachments": files("theirs.png", 600..601)
            } }]
        }))
        .await;
        assert_eq!(
            source(&forward, 0),
            (
                "100".to_owned(),
                "200".to_owned(),
                format!("{UNREACHABLE}/600")
            )
        );
        assert_eq!(forward.refusal(), None);
    }

    #[tokio::test]
    async fn a_long_quote_is_cut_before_the_senders_own_words() {
        let reply = direct(json!({
            "type": 19,
            "referenced_message": {
                "author": { "id": "43" },
                "content": "x".repeat(crate::transport::MAX_INBOUND_TEXT_BYTES)
            }
        }))
        .await;
        assert!(reply.text.starts_with("hello\n[quoted"));
        assert!(reply.text.ends_with("[message truncated by the gateway]"));
    }

    fn assert_reason(capture: &CaptureLayer, reason: &str) {
        assert!(
            capture.records().iter().any(|record| {
                matches!(
                    record,
                    Record::Span {
                        name: "transport.receive",
                        ..
                    }
                ) && record.field("drop.reason") == Some(reason)
            }),
            "expected drop.reason={reason}"
        );
    }

    #[tokio::test]
    async fn a_routed_message_carries_its_liveness_coordinates() {
        let mut publishing = transport("elote");
        publishing.identity.user_id = Some("999".to_owned());

        let span = receive_span(ChatTransportKind::Discord);
        let routed = publishing
            .routable(&message(json!({})), &span)
            .instrument(span.clone())
            .await
            .expect("a routable message")
            .expect("the message routes");
        assert_eq!(
            routed.liveness,
            Some(LivenessTarget::Discord {
                channel_id: "100".to_owned(),
                message_id: "200".to_owned(),
                conversation_id: "100".to_owned(),
            })
        );
    }

    #[tokio::test]
    async fn a_finalized_answer_ends_with_its_footer_subtext() {
        let (endpoint, server) = loopback(vec![(200, "{}".to_owned())]);
        let driver = driver(&endpoint);
        let reply = OutboundReply::text("done").with_footer(Some(crate::progress::Footer::new(
            &["model-a".into()],
            1,
            Duration::from_millis(7999),
        )));
        driver
            .progress()
            .unwrap()
            .finalize(&progress_message(), &reply)
            .await
            .unwrap();
        let posted = server.await.unwrap();
        assert_eq!(
            posted[0].body["content"],
            "done\n\n-# model-a · 1 step · 8 s"
        );
    }
}
