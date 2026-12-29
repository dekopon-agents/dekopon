mod call;
pub(crate) mod card;
mod cell;
mod message;
mod missed;
pub(crate) mod plan;
pub(crate) mod question;
mod reactions;
mod removal;
mod request;
mod stream;

use super::{
    catchup, marks,
    receipt::{self, Attempt, Sending},
};

use call::{Call, Failed, Pauses, Retry};
pub(crate) use message::Sent;
use reactions::{Answer, Reaction};
pub(crate) use reactions::{AnswerTurn, SlackTrigger};
use removal::{Again, Mark, Removals, WorkingCards, request_error, timed_out};
pub(crate) use removal::{Removal, WorkingCard};
use stream::ReaderStop;
pub(crate) use stream::StreamFailure;

use dekopon_concurrency::{Mutex, Queue, Refuse, Sender};
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use dekopon_agent::CancelVia;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::{AttestedSubject, Redacted, Subject};
use dekopon_model_token_governor::UnixMillis;
use dekopon_process::CancelSignal;
use futures_util::{SinkExt as _, StreamExt as _, future::BoxFuture};
use serde_json::{Value, json};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};
use tracing::{Instrument as _, Span};

use crate::{
    asset::{AssetSourceRef, PendingAsset},
    config::{SLACK_ENDPOINT, SlackExperience},
    progress::ProgressText,
    session::SessionCancellation,
    transport::{
        AckToken, Arrival, AssetFetcher, CancelButton, CancelPress, CancelRequest, ChatDriver,
        ChatHistory, ChatTransport, InboundMessage, InboundReaction, LivenessTarget,
        MAX_INBOUND_TEXT_BYTES, MessageId, MessageRef, MoveHistory, MoveLookup, MoveMarker,
        MoveScan, MovedFrom, NativeStatus, OutboundReply, PostFate, ProgressLimits,
        ProgressMessage, ReplyTarget, SeenIds, SlackRoomText, Status, StatusText, SteerAck,
        StopPlace, ThreadClaim, ThreadContinuation, ThreadOwnership, TransportError,
        TransportEvent, TransportIdentity, asset_buffer, bound_inbound, credential_client,
        floor_boundary,
        limits::slack::{
            ATTACHMENTS_PER_REPLY, MARKDOWN_MAX_CHARS, MAX_ATTACHMENTS, MAX_IMAGE_BLOCKS,
            NOTIFICATION_MAX_LENGTH, PLAIN_MAX_CHARS,
        },
        receive_span, record_conversation, reserve_for_chunk,
    },
};

const DEDUP_CAPACITY: usize = 1024;
const OWNED_THREAD_CAPACITY: usize = 1024;
const REQUEST_SUBTYPES: [&str; 3] = ["file_share", "me_message", "thread_broadcast"];
const MAX_ATTACHMENT_NAME_BYTES: usize = 128;
const MAX_IMAGE_ALT_BYTES: usize = 1024;
const MAX_IMAGE_URL_BYTES: usize = 2048;
const SLACK_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const LIVENESS_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const SESSION_STATUS_RENEWAL: Duration = Duration::from_mins(30);
const LIVENESS_DEADLINE: Duration = Duration::from_secs(90);
const LIVENESS_REACTION: &str = "tangerine";
pub(crate) const PROGRESS_MAX_CHARS: usize = 4_000;
const PROGRESS_MIN_EDIT_INTERVAL: Duration = Duration::from_secs(3);
const MAX_READER_STOPS: usize = 64;
const MAX_PROGRESS_COOLDOWN: Duration = Duration::from_secs(60);
const DEFAULT_PROGRESS_COOLDOWN: Duration = Duration::from_secs(5);
const CANCEL_ACTION_ID: &str = "dekopon-cancel";
const MAX_TRACKED_REACTIONS: usize = 256;
const MAX_TRACKED_CHANNEL_KINDS: usize = 512;
const HISTORY_PAGE_LIMIT: usize = 200;
const MOVE_READ_PAGES: usize = 10;
const MOVE_LISTING_PAGES: usize = 40;
const _: () = assert!(
    MOVE_LISTING_PAGES * HISTORY_PAGE_LIMIT <= dekopon_broker_protocol::MAX_CARRIED_THREADS
);
const MOVE_SOURCE_REQUESTS: usize = 30;
// The source's row came 60 ms before the destination's in the study.
const MOVE_CONFIRM_WINDOW: Duration = Duration::from_secs(5);
const LATE_FORWARD_CAPACITY: usize = 256;

fn slack_message_identity<'a>(
    frame: &'a Value,
    installed_team: Option<&'a str>,
) -> Option<(&'a str, &'a str, &'a str, &'a str)> {
    let event = &frame["payload"]["event"];
    if !matches!(event["type"].as_str(), Some("message" | "app_mention")) {
        return None;
    }
    let message = if event["subtype"] == "message_changed" {
        &event["message"]
    } else {
        event
    };
    Some((
        frame["payload"]["team_id"].as_str().or(installed_team)?,
        event["channel"].as_str()?,
        message["ts"].as_str()?,
        message["user"].as_str()?,
    ))
}

struct Receipt {
    trace: Option<dekopon_telemetry::TraceContextParts>,
    observation: Observation,
}

#[derive(Clone)]
struct Observation {
    received_at: tokio::time::Instant,
    invitations: Arc<[u64]>,
    catchup: Option<SystemTime>,
}

#[cfg(test)]
pub(crate) const DELIVERY_PROBE: &str = r#"{"type":"test_probe"}"#;

struct Socket {
    #[cfg(test)]
    probe: Option<tokio::sync::oneshot::Receiver<super::PendingDelivery>>,
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    first_envelope: Option<UnixMillis>,
}

pub(crate) fn group_scope(team: &str, room: &str) -> String {
    format!("group/{team}/{room}")
}

pub(crate) struct SlackTransport {
    name: String,
    endpoint: String,
    app_token: Redacted<String>,
    http: reqwest::Client,
    replier: Arc<SlackReplier>,
    socket: Option<Socket>,
    look: Option<catchup::Look<missed::Chat>>,
    look_kinds: <missed::Chat as catchup::Readback>::Cache,
    mark_flush: Option<BoxFuture<'static, ()>>,
    identity: TransportIdentity,
    team_id: Option<String>,
    seen: SeenIds,
    receipts: Tracked<Receipt>,
    channel_kinds: Tracked<SlackChannelKind>,
    pending: VecDeque<TransportEvent>,
    reader_stops: dekopon_concurrency::Receiver<ReaderStop>,
    late_forwards: Tracked<LateForward>,
    experience: SlackExperience,
    deadline: Duration,
    thread_ownership: Arc<SlackThreadOwnership>,
    generation: Option<crate::gateway::CurrentGeneration>,
}

impl SlackTransport {
    pub(crate) fn new(
        name: String,
        endpoint: String,
        app_token: String,
        bot_token: String,
        experience: SlackExperience,
    ) -> Result<Self, TransportError> {
        let http = credential_client(SLACK_REQUEST_TIMEOUT)
            .build()
            .map_err(super::request_failed)?;
        let thread_ownership = Arc::new(SlackThreadOwnership::new(OWNED_THREAD_CAPACITY));
        let (stop_reader, reader_stops) = Queue::refusing("slack.reader_stops", MAX_READER_STOPS);
        Ok(Self {
            name: name.clone(),
            endpoint: endpoint.clone(),
            app_token: Redacted::new(app_token),
            http: http.clone(),
            replier: Arc::new(SlackReplier {
                marks: Arc::new(marks::Marks::new(marks::Service::Slack, &name)),
                name,
                endpoint,
                bot_token: Redacted::new(bot_token),
                http,
                experience,
                agent_status_available: AtomicBool::new(true),
                assistant_status_available: AtomicBool::new(true),
                reaction_available: AtomicBool::new(true),
                questions: Mutex::new("slack.questions", Tracked::new(DEDUP_CAPACITY)),
                questions_asked: AtomicU64::new(0),
                cards_drawn: AtomicU64::new(0),
                added_reactions: Arc::new(Mutex::new(
                    "slack.added_reactions",
                    Tracked::new(MAX_TRACKED_REACTIONS),
                )),
                working_threads: Arc::new(Mutex::new(
                    "slack.working_threads",
                    Tracked::new(OWNED_THREAD_CAPACITY),
                )),
                answers: Mutex::new("slack.answers", Tracked::new(DEDUP_CAPACITY)),
                posted: Mutex::new("slack.posted", Tracked::new(DEDUP_CAPACITY)),
                pauses: Arc::new(Pauses::new()),
                removals: Removals::new(),
                working_cards: WorkingCards::default(),
                reader_stops: stop_reader,
            }),
            socket: None,
            look: None,
            look_kinds: Default::default(),
            mark_flush: None,
            identity: TransportIdentity::default(),
            team_id: None,
            seen: SeenIds::new(DEDUP_CAPACITY),
            receipts: Tracked::new(DEDUP_CAPACITY),
            channel_kinds: Tracked::new(MAX_TRACKED_CHANNEL_KINDS),
            pending: VecDeque::new(),
            reader_stops,
            late_forwards: Tracked::new(LATE_FORWARD_CAPACITY),
            experience,
            deadline: LIVENESS_DEADLINE,
            thread_ownership,
            generation: None,
        })
    }

    pub(crate) fn with_generation(mut self, generation: crate::gateway::CurrentGeneration) -> Self {
        self.generation = Some(generation);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    async fn auth_test(&mut self) -> Result<(String, String), TransportError> {
        let body = post_form(
            &self.replier.pauses,
            &self.http,
            &self.endpoint,
            "auth.test",
            self.replier.bot_token.expose(),
        )
        .await?;
        let user_id = body["user_id"].as_str().ok_or(TransportError::Response)?;
        let team_id = body["team_id"].as_str().ok_or(TransportError::Response)?;
        Ok((user_id.to_owned(), team_id.to_owned()))
    }

    async fn open(&mut self) -> Result<(), TransportError> {
        let body = post_form(
            &self.replier.pauses,
            &self.http,
            &self.endpoint,
            "apps.connections.open",
            self.app_token.expose(),
        )
        .await?;
        let url = body["url"].as_str().ok_or(TransportError::Response)?;
        // The handshake and greeting share one deadline because a URL that accepts a connection but
        // never completes TLS or never greets would otherwise hang this transport indefinitely.
        let socket = match timeout(self.deadline, open_socket(url)).await {
            Ok(socket) => socket?,
            Err(_) => {
                dekopon_core::warn_event!(
                    event: "gateway_transport_silent",
                    class: "open-timeout",
                    transport = %self.name,
                    phase = "open"
                );
                return Err(TransportError::Closed);
            }
        };
        self.socket = Some(socket);
        let opened = (SystemTime::now(), tokio::time::Instant::now());
        let team = self.team_id.as_deref().ok_or(TransportError::Response)?;
        let saved = self.replier.marks.snapshot_for_look(team, opened);
        self.look = Some(catchup::Look::open(
            self.look.take(),
            saved,
            opened,
            &self.name,
            team,
        ));
        self.look_kinds.clear();
        Ok(())
    }

    async fn pump(&mut self) -> Result<(), TransportError> {
        let deadline = self.deadline;
        let socket = self.socket.as_mut().ok_or(TransportError::Closed)?;
        #[cfg(test)]
        if let Some(probe) = socket.probe.take() {
            let pending = timeout(deadline, probe).await.unwrap().unwrap();
            socket
                .stream
                .send(Message::binary(serde_json::to_vec(&pending).unwrap()))
                .await
                .unwrap();
        }
        let frame = tokio::select! {
            biased;
            released = async {
                match &mut self.look {
                    Some(look) => look.next(&self.replier, &mut self.look_kinds).await,
                    None => std::future::pending().await,
                }
            } => {
                self.release_look(released).await?;
                return Ok(());
            }
            () = self.replier.marks.flush_on_change(&mut self.mark_flush) => {
                return Ok(());
            }
            Some(stop) = self.reader_stops.recv() => {
                let request = self.reader_stopped(&stop)?;
                self.pending.push_back(TransportEvent::CancelRequested(request));
                return Ok(());
            }
            frame = timeout(deadline, socket.stream.next()) => frame,
        };
        let frame = match frame {
            Ok(Some(Ok(Message::Text(text)))) => text,
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_)))) => {
                return Ok(());
            }
            Ok(Some(Ok(Message::Frame(_)))) => return Ok(()),
            Ok(Some(Ok(Message::Close(_))) | None) => return Err(TransportError::Closed),
            Ok(Some(Err(source))) => return Err(TransportError::Request(Box::new(source))),
            Err(_) => {
                dekopon_core::warn_event!(
                    event: "gateway_transport_silent",
                    class: "read-timeout",
                    transport = %self.name,
                    phase = "read"
                );
                return Err(TransportError::Closed);
            }
        };
        #[cfg(test)]
        if frame.as_str() == DELIVERY_PROBE {
            let (reply, probe) = tokio::sync::oneshot::channel();
            socket.probe = Some(probe);
            self.pending.push_back(TransportEvent::Probe(reply));
            return Ok(());
        }
        let read_at = UnixMillis::now();
        let frame =
            serde_json::from_str::<Value>(&frame).map_err(TransportError::MalformedResponse)?;

        let envelope = frame["envelope_id"].as_str();
        let received = envelope.map_or_else(Span::none, |_| {
            let first = socket.first_envelope.get_or_insert(read_at);
            let span = receive_span(ChatTransportKind::Slack);
            span.record("slack.connection.first_envelope_unix_ms", first.0);
            span.record(
                "slack.retry_attempt",
                frame["retry_attempt"].as_i64().filter(|n| *n >= 0),
            );
            if let Some(reason) = frame["retry_reason"].as_str() {
                span.record(
                    "slack.retry_reason",
                    dekopon_core::bounded_attribute(reason).as_ref(),
                );
            }
            span
        });
        let observed = self.observe_receipt(&frame, &received);
        if let Some(envelope) = envelope {
            let ack = json!({ "envelope_id": envelope }).to_string();
            self.socket
                .as_mut()
                .ok_or(TransportError::Closed)?
                .stream
                .send(Message::text(ack))
                .instrument(received.clone())
                .await
                .map_err(|source| TransportError::Request(Box::new(source)))?;
        }
        if frame["type"].as_str() == Some("interactive") {
            if let Some(press) = self.question_press(&frame, &received)? {
                self.pending
                    .push_back(TransportEvent::Question(Box::new(press)));
                return Ok(());
            }
            return self
                .cancel_pressed(&frame)
                .instrument(received.clone())
                .await;
        }
        self.accept_observed(&frame, &received, observed)
            .instrument(received.clone())
            .await
    }

    async fn cancel_pressed(&mut self, frame: &Value) -> Result<(), TransportError> {
        let Some((press, request)) = self.cancel_press(frame)? else {
            return Ok(());
        };
        let replier = Arc::clone(&self.replier);
        let Some(button) = ChatDriver::cancel_button(&*replier) else {
            return Ok(());
        };
        if let Err(error) = button.ack(&press).await {
            dekopon_core::warn_event!(
                event: "gateway_progress_degraded",
                class: error.category(),
                error: &error,
                transport = %self.name,
                surface = "cancel-ack"
            );
        }
        self.pending
            .push_back(TransportEvent::CancelRequested(request));
        Ok(())
    }

    fn cancel_press(
        &self,
        frame: &Value,
    ) -> Result<Option<(CancelPress, CancelRequest)>, TransportError> {
        let payload = &frame["payload"];
        if payload["type"].as_str() != Some("block_actions") {
            return Ok(None);
        }
        let Some(envelope_id) = frame["envelope_id"].as_str() else {
            return Ok(None);
        };
        let Some(conversation_id) = payload["actions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|action| action["action_id"].as_str() == Some(CANCEL_ACTION_ID))
            .and_then(|action| action["value"].as_str())
            .filter(|value| !value.is_empty())
        else {
            return Ok(None);
        };
        let (Some(channel), Some(user), Some(message_ts)) = (
            payload["channel"]["id"].as_str(),
            payload["user"]["id"].as_str(),
            payload["message"]["ts"].as_str(),
        ) else {
            return Ok(None);
        };
        let Some(team) = payload["team"]["id"].as_str().or(self.team_id.as_deref()) else {
            return Ok(None);
        };
        let thread_ts = payload["message"]["thread_ts"]
            .as_str()
            .unwrap_or(message_ts);
        let subject = Subject::slack_user(team, user)
            .map_err(TransportError::Subject)?
            .to_string();
        Ok(Some((
            CancelPress {
                target: LivenessTarget::Slack {
                    channel_id: channel.to_owned(),
                    thread_ts: thread_ts.to_owned(),
                    message_ts: message_ts.to_owned(),
                    initiator_user_id: user.to_owned(),
                    initiator_team_id: team.to_owned(),
                    conversation_id: conversation_id.to_owned(),
                },
                subject: subject.clone(),
                ack: AckToken::Slack {
                    envelope_id: envelope_id.to_owned(),
                },
            },
            CancelRequest {
                transport: self.name.clone(),
                place: StopPlace::Key(conversation_id.to_owned()),
                subject,
                via: CancelVia::Button,
            },
        )))
    }

    fn observe_receipt(&mut self, frame: &Value, received: &Span) -> Option<Observation> {
        let payload = &frame["payload"];
        let event = &payload["event"];
        let team = payload["team_id"].as_str().or(self.team_id.as_deref());
        let key = if let Some((team, channel, ts, user)) = slack_message_identity(frame, team) {
            received.record("message.id", ts);
            if let Ok(subject) = Subject::slack_user(team, user) {
                received.record("subject", tracing::field::display(subject));
            }
            format!("message:{team}:{channel}:{ts}:{user}")
        } else if event["type"].as_str() == Some("reaction_added") {
            reactions::receipt_key(team?, payload)?
        } else {
            return None;
        };
        if let Some(first) = self.receipts.get(&key) {
            if let Some(parent) = first.trace
                && let Err(error) = dekopon_telemetry::parent_remote(received, parent)
            {
                tracing::debug!(%error, "failed to join Slack receipt trace");
            }
            return Some(first.observation.clone());
        }
        let invitations = if event["type"].as_str() == Some("reaction_added") {
            self.generation
                .as_ref()
                .and_then(crate::gateway::CurrentGeneration::follow_table)
                .map_or_else(Arc::default, |table| {
                    table.active_invitations(SystemTime::now())
                })
        } else {
            Arc::default()
        };
        let observation = Observation {
            received_at: tokio::time::Instant::now(),
            invitations,
            catchup: None,
        };
        self.receipts.insert(
            key,
            Receipt {
                trace: dekopon_telemetry::span_trace_context(received),
                observation: observation.clone(),
            },
        );
        Some(observation)
    }

    #[cfg(test)]
    async fn accept(&mut self, frame: &Value, received: &Span) -> Result<(), TransportError> {
        let observed = Some(Observation {
            received_at: tokio::time::Instant::now(),
            invitations: self
                .generation
                .as_ref()
                .and_then(crate::gateway::CurrentGeneration::follow_table)
                .map_or_else(Arc::default, |table| {
                    table.active_invitations(SystemTime::now())
                }),
            catchup: None,
        });
        self.accept_observed(frame, received, observed).await
    }

    #[cfg(test)]
    async fn routable(
        &mut self,
        team: &str,
        event: &Value,
        received: &Span,
    ) -> Result<Option<InboundMessage>, TransportError> {
        let observed = Some(Observation {
            received_at: tokio::time::Instant::now(),
            invitations: Arc::default(),
            catchup: None,
        });
        self.routable_observed(team, event, received, observed)
            .await
    }

    async fn accept_observed(
        &mut self,
        frame: &Value,
        received: &Span,
        observed: Option<Observation>,
    ) -> Result<(), TransportError> {
        match frame["type"].as_str() {
            Some("disconnect") => {
                self.socket = None;
                return Err(TransportError::Closed);
            }
            Some("events_api") => {}
            _ => return Ok(()),
        }

        let payload = &frame["payload"];
        let team = payload["team_id"]
            .as_str()
            .or(self.team_id.as_deref())
            .ok_or(TransportError::Response)?
            .to_owned();
        let event = &payload["event"];
        if matches!(event["type"].as_str(), Some("message" | "app_mention")) {
            record_attachment_shape(event, received);
        }
        if event["type"].as_str() == Some("reaction_added") {
            self.reaction_added(&team, payload, received, observed)
                .await?;
        } else if self.experience == SlackExperience::Agent
            && event["type"].as_str() == Some("agent_session_stopped")
        {
            if let Some(stopped) = self.session_stopped(&team, event)? {
                self.pending
                    .push_back(TransportEvent::CancelRequested(stopped));
            }
        } else {
            match self.late_forward(&team, event, received) {
                LateEvent::Forward(late) => self.deliver_late_forward(*late),
                LateEvent::Held => {}
                LateEvent::Unrelated => {
                    if let Some(message) = self
                        .routable_observed(&team, event, received, observed)
                        .await?
                    {
                        received.record("message.id", message.message_id.to_string().as_str());
                        self.remember_for_late_forward(&team, event, &message);
                        let result = match &mut self.look {
                            Some(look) => look.hold(Box::new(message)),
                            None => Err(Box::new(message)),
                        };
                        if let Err(message) = result {
                            self.pending.push_back(TransportEvent::Message(message));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn release_look(
        &mut self,
        released: catchup::Released<SlackChannelKind, InboundMessage>,
    ) -> Result<(), TransportError> {
        let team = self.team_id.clone().ok_or(TransportError::Response)?;
        let catchup::Released {
            chat,
            history,
            mut live,
            opened,
        } = released;
        if let Some((kind, rows)) = history {
            for mut row in rows {
                row["channel"] = json!(chat.channel);
                row["channel_type"] = json!(kind.channel_type());
                let received = receive_span(ChatTransportKind::Slack);
                let observed = Some(Observation {
                    received_at: opened.1,
                    invitations: Arc::default(),
                    catchup: Some(opened.0),
                });
                match self
                    .routable_observed(&team, &row, &received, observed)
                    .instrument(received.clone())
                    .await
                {
                    Ok(Some(message)) => {
                        received.record("message.id", message.message_id.native_id());
                        live.push(message);
                    }
                    Ok(None) => {}
                    Err(error) => dekopon_core::warn_event!(
                        event: "gateway_slack_catchup_row_ignored",
                        class: error.category(),
                        error: &error,
                        transport = %self.name,
                        channel = %chat.channel,
                    ),
                }
            }
        }
        live.sort_by(|a, b| a.message_id.native_id().cmp(&b.message_id.native_id()));
        self.pending.push_back(TransportEvent::Catchup {
            transport: self.name.clone(),
            chat,
            opened: opened.1,
            lines: live,
        });
        Ok(())
    }

    async fn reaction_added(
        &mut self,
        team: &str,
        payload: &Value,
        received: &Span,
        observed: Option<Observation>,
    ) -> Result<(), TransportError> {
        let Some(reaction) = Reaction::parse(payload, self.identity.user_id.as_deref()) else {
            return Ok(());
        };
        let event = &payload["event"];
        let Reaction {
            channel, ts, user, ..
        } = reaction;
        match reaction.gesture {
            reactions::Gesture::Leave => {}
            reactions::Gesture::Wake | reactions::Gesture::Rate(_) => {
                return self
                    .answer_reaction(team, payload, reaction, received, observed.as_ref())
                    .await;
            }
        }
        let Some(generation) = self.generation.clone() else {
            return Ok(());
        };
        if generation.follow_table().is_none() {
            return Ok(());
        }
        let message = match self
            .replier
            .lookup("reactions.get", &[("channel", channel), ("timestamp", ts)])
            .await
        {
            Ok(body) => body,
            Err(error) => {
                tracing::debug!(event = "gateway_follow_reaction_ignored", cause = "message-unresolved", error = %error, "gateway.follow.reaction.ignored");
                return Ok(());
            }
        };
        let target = &message["message"];
        if message["type"].as_str() != Some("message")
            || message["channel"].as_str() != Some(channel)
            || target["ts"].as_str() != Some(ts)
            || target["user"].as_str() != self.identity.user_id.as_deref()
        {
            return Ok(());
        }
        let root = target["thread_ts"]
            .as_str()
            .filter(|root| canonical_timestamp(root));
        let Some(posted_in) = self
            .channel_kind(team, channel, event, received, None)
            .await
        else {
            return Ok(());
        };
        if root.is_none() && posted_in != SlackChannelKind::Mpim {
            return Ok(());
        }
        let conversation = Conversation {
            kind: posted_in.conversation_kind(root.is_some()),
            container: Some(team.to_ascii_lowercase()),
            id: channel.to_ascii_lowercase(),
            thread: Some(root.unwrap_or(ts).to_owned()),
        };
        let active = generation.load();
        let Some(route) = active
            .routes
            .follow_routes(&self.name, &conversation)
            .next()
        else {
            return Ok(());
        };
        let Some(first) = observed else {
            return Ok(());
        };
        // The first receipt decides, so a redelivered thumbs down cannot end a newer invitation.
        let invitation = generation
            .follow_table()
            .map(|table| table.ticket(&route.follow_key(&conversation), SystemTime::now()))
            .and_then(crate::follow::FollowTicket::invitation)
            .filter(|invitation| first.invitations.contains(invitation));
        if !self.human_reactor(user).await {
            return Ok(());
        }
        let subject = Subject::slack_user(team, user)
            .and_then(AttestedSubject::one)
            .map_err(TransportError::Subject)?;
        self.pending.push_back(TransportEvent::FollowLeave {
            subject: Box::new(subject),
            transport: self.name.clone(),
            conversation,
            invitation,
            received_at: first.received_at,
            received: received.clone(),
        });
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one ingress path resolves Slack identity, admission, and native reply placement"
    )]
    async fn routable_observed(
        &mut self,
        team: &str,
        event: &Value,
        received: &Span,
        observed: Option<Observation>,
    ) -> Result<Option<InboundMessage>, TransportError> {
        let (Some(user), Some(channel), Some(ts)) = (
            event["user"].as_str(),
            event["channel"].as_str(),
            event["ts"].as_str(),
        ) else {
            return Ok(None);
        };
        let delivery_key = format!("{team}:{channel}:{ts}");
        if self.seen.contains(&delivery_key) {
            return Ok(None);
        }
        if !matches!(event["type"].as_str(), Some("message" | "app_mention"))
            || !event["bot_id"].is_null()
            || self.identity.user_id.as_deref() == Some(user)
            || event["subtype"]
                .as_str()
                .is_some_and(|kind| !REQUEST_SUBTYPES.contains(&kind))
            || !has_request_content(event)
        {
            return Ok(None);
        }
        let top_text = event["text"].as_str().unwrap_or_default();
        // Slack sets thread_ts equal to the message's own ts on a post threaded later; treating
        // that as a reply would self-parent it.
        let thread_ts = event["thread_ts"]
            .as_str()
            .filter(|thread| *thread != ts)
            .map(str::to_owned);
        let root_ts = thread_ts.clone().unwrap_or_else(|| ts.to_owned());
        // Keep the mention-text fallback: the plain message event can win Slack's dedup race before
        // the authoritative app_mention event arrives.
        let explicitly_addressed = event["type"].as_str() == Some("app_mention")
            || self.identity.is_addressed(&bound_inbound(top_text));
        if self.replier.marks.covered(channel, &root_ts, ts) {
            return Ok(None);
        }
        let mention_ts = explicitly_addressed.then_some(ts);
        let Some(posted_in) = self
            .channel_kind(team, channel, event, received, mention_ts)
            .await
        else {
            return Ok(None);
        };
        let kind = posted_in.conversation_kind(thread_ts.is_some());
        // Image alt text is peer-chosen, so it alone never carries an unaddressed message into a
        // room, where it could ride a follow or an inherited thread.
        if !explicitly_addressed
            && kind != ConversationKind::DirectMessage
            && !has_typed_content(event)
        {
            return Ok(None);
        }
        let mut conversation = Conversation {
            kind,
            container: Some(team.to_ascii_lowercase()),
            id: channel.to_ascii_lowercase(),
            thread: Some(root_ts.clone()),
        };
        let generation = self
            .generation
            .as_ref()
            .map(crate::gateway::CurrentGeneration::load);
        let subject = Subject::slack_user(team, user).map_err(TransportError::Subject)?;
        let trigger_instructions = (!explicitly_addressed && kind == ConversationKind::Channel)
            .then(|| {
                let (_, route) = generation.as_ref()?.routes.find(&self.name, &conversation, &subject)?;
                let trigger = route.trigger.as_ref()?;
                trigger.pattern.is_match(&bound_inbound(top_text)).then(|| {
                    let frame = "[gateway: message matched a route trigger. Use only the poster's authority.]";
                    trigger.instructions.as_ref().map_or_else(|| frame.to_owned(), |instructions| {
                        format!("{frame}\n\n{instructions}")
                    })
                })
            })
            .flatten();
        let ambient = trigger_instructions.is_some();
        let follow_route = generation.as_ref().and_then(|active| {
            active
                .routes
                .follow_routes(&self.name, &conversation)
                .next()
        });
        let projection = project_message(event, top_text);
        // Use the original receipt so a redelivered stop cannot cancel newer work.
        let catchup = observed.as_ref().and_then(|first| first.catchup);
        let received_at = observed
            .as_ref()
            .filter(|_| follow_route.is_some() || catchup.is_some())
            .map_or_else(tokio::time::Instant::now, |first| first.received_at);
        let mut addressed = explicitly_addressed;
        let bot = self.identity.user_id.as_deref();
        let poster_text = bound_inbound(top_text);
        let mentions_agent =
            explicitly_addressed || user_mentions(&poster_text).any(|id| Some(id) == bot);
        let mentions_only_others = !mentions_agent && mentions_another_user(&poster_text, bot);
        let continuation = (kind != ConversationKind::DirectMessage
            && self.experience == SlackExperience::Agent)
            .then(|| {
                let claim = ThreadClaim::Slack {
                    team_id: team.to_owned(),
                    channel_id: channel.to_owned(),
                    thread_ts: root_ts.clone(),
                    user_id: user.to_owned(),
                };
                let inherited = !mentions_agent
                    && !ambient
                    && !mentions_only_others
                    && self.thread_ownership.owns(&claim);
                ThreadContinuation { claim, inherited }
            });
        // The thread becomes its asker's only once their turn starts, and until then a plain stop
        // must still reach the request that waits for a place.
        let stop = thread_ts.is_some()
            && generation.as_ref().is_some_and(|active| {
                active
                    .stop_cause(Some(&self.identity), &projection.control, false)
                    .is_some()
            });
        // The chat's queue decides whether anybody listens to an untagged line there.
        let followable = follow_route.is_some()
            && match kind {
                ConversationKind::Thread | ConversationKind::GroupDirectMessage => true,
                ConversationKind::Channel | ConversationKind::DirectMessage => false,
            };
        // Nobody owns a thread of a group direct message that a route can follow.
        let thread_continuation = continuation
            .filter(|_| kind != ConversationKind::GroupDirectMessage || follow_route.is_none());
        if kind != ConversationKind::DirectMessage {
            // Slack sends a mention twice, and only the first is read, so a line that goes on
            // untagged would hide its own mention.
            addressed = match self.experience {
                SlackExperience::Agent => mentions_agent,
                SlackExperience::Classic if followable => mentions_agent,
                SlackExperience::Classic => explicitly_addressed,
            };
            let inherited = thread_continuation
                .as_ref()
                .is_some_and(|continuation| continuation.inherited);
            if !addressed && !inherited && !followable && !ambient && !stop {
                return Ok(None);
            }
        }
        let reply_thread = match (kind, self.experience) {
            (ConversationKind::DirectMessage, SlackExperience::Classic) => None,
            _ => Some(root_ts.clone()),
        };
        // The joined thread must come from reply_thread, not thread_ts, since Slack omits thread_ts
        // on a thread's own opening message, which would misfile that first turn if read directly.
        conversation.thread.clone_from(&reply_thread);
        let subject = AttestedSubject::one(subject).map_err(TransportError::Subject)?;
        self.seen.insert(delivery_key);
        record_conversation(received, &conversation);
        // The conversation key is minted once and carried rather than re-derived, since a Stop
        // button spelling it a second way would name no session at all.
        let conversation_id = conversation.key();
        let tracking = crate::message_status::Tracking::default();
        if let Some(opened) = catchup {
            tracking.missed_at(marks::Service::Slack, opened);
        }
        if let Some(line) = self
            .replier
            .marks
            .slack_line(channel, posted_in, &root_ts, ts)
        {
            tracking.mark_line(line);
        }
        Ok(Some(InboundMessage {
            trigger_instructions: trigger_instructions.map(SlackTrigger::Message),
            transport: self.name.clone(),
            transport_kind: ChatTransportKind::Slack,
            subject,
            conversation,
            message_id: MessageId::Native(ts.to_owned()),
            comment: None,
            control_text: Some(projection.control),
            request_name: None,
            slack_private_follow: false,
            // Any private-channel turn carries its room text, since its turn may start the follow
            // that makes its thread a room, and that room's journal must begin with it.
            slack_room_text: (kind == ConversationKind::GroupDirectMessage
                || posted_in == SlackChannelKind::PrivateChannel)
                .then(|| match projection.before_preview {
                    Some(authored) => SlackRoomText::WithPreview(authored),
                    None => SlackRoomText::Authored(projection.text.clone()),
                }),
            text: projection.text,
            assets: projection.assets,
            addressed: Some(addressed),
            mentions_only_others,
            thread_continuation,
            reply: ReplyTarget::Slack {
                channel: channel.to_owned(),
                thread_ts: reply_thread,
            },
            liveness: Some(LivenessTarget::Slack {
                channel_id: channel.to_owned(),
                thread_ts: root_ts,
                message_ts: ts.to_owned(),
                initiator_user_id: user.to_owned(),
                // Someone from another workspace in a shared channel has a team of their own.
                initiator_team_id: event["user_team"].as_str().unwrap_or(team).to_owned(),
                conversation_id,
            }),
            receive_span: received.clone(),
            received_at,
            arrival: observed.and_then(|first| arrival(ts, first.received_at)),
            tracking,
            asset_overflow: projection.asset_overflow,
            input_refusal: None,
        }))
    }

    fn remember_for_late_forward(&mut self, team: &str, event: &Value, message: &InboundMessage) {
        let (Some(channel), Some(ts), Some(user)) = (
            event["channel"].as_str(),
            event["ts"].as_str(),
            event["user"].as_str(),
        ) else {
            return;
        };
        if message.trigger_instructions.is_none() && forward_attachment(event).is_none() {
            self.late_forwards.insert(
                format!("{team}:{channel}:{ts}"),
                LateForward::of(user, message),
            );
        }
    }

    fn late_forward(&mut self, team: &str, event: &Value, received: &Span) -> LateEvent {
        let message = match event["subtype"].as_str() {
            Some("message_changed") => &event["message"],
            _ => event,
        };
        let (Some(channel), Some(ts), Some(user)) = (
            event["channel"].as_str(),
            message["ts"].as_str(),
            message["user"].as_str(),
        ) else {
            return LateEvent::Unrelated;
        };
        let key = format!("{team}:{channel}:{ts}");
        let Some(record) = self.late_forwards.get(&key) else {
            return LateEvent::Unrelated;
        };
        if !message["bot_id"].is_null() || record.user != user {
            return LateEvent::Unrelated;
        }
        let Some(forward) = forward_attachment(message) else {
            return LateEvent::Held;
        };
        // A late forward never reaches dispatch, so the message's combined files are bounded here as
        // an on-time forward's would be.
        if record.files + forward["files"].as_array().map_or(0, Vec::len) > MAX_ATTACHMENTS {
            crate::collection::disposition(received, "input-limit");
            return LateEvent::Held;
        }
        let Some(late) = self.late_forwards.take(&key) else {
            return LateEvent::Unrelated;
        };
        let mut text = String::new();
        let mut control = String::new();
        let mut assets = Vec::new();
        let file_count = quote_forward(forward, &mut text, &mut control, &mut assets);
        record_conversation(received, &late.conversation);
        received.record("message.id", ts);
        LateEvent::Forward(Box::new(InboundMessage {
            trigger_instructions: None,
            transport: self.name.clone(),
            transport_kind: ChatTransportKind::Slack,
            subject: late.subject,
            conversation: late.conversation,
            message_id: MessageId::Native(ts.to_owned()),
            text: bound_inbound(text.trim_start_matches('\n')),
            comment: None,
            control_text: Some(bound_inbound(control.trim_start_matches('\n'))),
            request_name: None,
            slack_private_follow: false,
            slack_room_text: None,
            assets,
            addressed: late.addressed,
            mentions_only_others: late.mentions_only_others,
            thread_continuation: late.thread_continuation,
            reply: late.reply,
            liveness: late.liveness,
            receive_span: received.clone(),
            received_at: tokio::time::Instant::now(),
            arrival: arrival(ts, tokio::time::Instant::now()),
            tracking: Default::default(),
            asset_overflow: file_count > MAX_ATTACHMENTS,
            input_refusal: None,
        }))
    }

    fn deliver_late_forward(&mut self, late: InboundMessage) {
        let queued = self.pending.iter_mut().find_map(|event| {
            if let TransportEvent::Message(message) = event
                && message.message_id.native_id() == late.message_id.native_id()
                && message.subject == late.subject
                && message.conversation == late.conversation
            {
                Some(message)
            } else {
                None
            }
        });
        match queued {
            Some(message) => message.absorb(late),
            None => {
                let late = match &mut self.look {
                    Some(look) => match look.enrich(late) {
                        Ok(()) => return,
                        Err(late) => late,
                    },
                    None => Box::new(late),
                };
                self.pending.push_back(TransportEvent::LateForward(late));
            }
        }
    }

    async fn channel_kind(
        &mut self,
        team: &str,
        channel: &str,
        event: &Value,
        received: &Span,
        mention_ts: Option<&str>,
    ) -> Option<SlackChannelKind> {
        let key = format!("{team}:{channel}");
        let kind = if let Some(kind) = event["channel_type"]
            .as_str()
            .and_then(SlackChannelKind::of_channel_type)
        {
            kind
        } else if let Some(kind) = self.channel_kinds.get(&key) {
            return Some(*kind);
        } else {
            match self.lookup_channel_kind(channel).await {
                Ok(kind) => kind,
                Err(error) => {
                    error.record_drop(received, &self.name, team, channel, mention_ts);
                    return None;
                }
            }
        };
        self.channel_kinds.insert(key, kind);
        Some(kind)
    }

    async fn lookup_channel_kind(
        &mut self,
        channel: &str,
    ) -> Result<SlackChannelKind, ChannelKindLookupError> {
        if !valid_channel(channel) {
            return Err(ChannelKindLookupError::InvalidChannelId);
        }
        const METHOD: &str = "conversations.info";
        let request = self.replier.get_request(METHOD, &[("channel", channel)]);
        let body = self
            .replier
            .pauses
            .send(Call::now(METHOD), || request.try_clone())
            .await?;
        if body["channel"]["id"].as_str() != Some(channel) {
            return Err(ChannelKindLookupError::Flags);
        }
        SlackChannelKind::of_info(&body["channel"]).ok_or(ChannelKindLookupError::Flags)
    }

    fn reader_stopped(&self, stop: &ReaderStop) -> Result<CancelRequest, TransportError> {
        let team = self.team_id.as_deref().ok_or(TransportError::Response)?;
        Ok(CancelRequest {
            transport: self.name.clone(),
            place: StopPlace::Stream {
                key: stop.conversation_id.clone(),
                through: stop.through.into_std(),
            },
            subject: Subject::slack_user(team, &stop.user_id)
                .map_err(TransportError::Subject)?
                .to_string(),
            via: CancelVia::NativeStop,
        })
    }

    fn session_stopped(
        &self,
        team: &str,
        event: &Value,
    ) -> Result<Option<CancelRequest>, TransportError> {
        let (Some(channel), Some(thread_ts), Some(user)) = (
            event["channel"]
                .as_str()
                .or_else(|| event["channel_id"].as_str()),
            event["thread_ts"].as_str(),
            event["user"].as_str().or_else(|| event["user_id"].as_str()),
        ) else {
            return Ok(None);
        };
        let conversation = Conversation {
            kind: ConversationKind::Thread,
            container: Some(team.to_ascii_lowercase()),
            id: channel.to_ascii_lowercase(),
            thread: Some(thread_ts.to_owned()),
        };
        Ok(Some(CancelRequest {
            transport: self.name.clone(),
            place: StopPlace::Key(conversation.key()),
            subject: Subject::slack_user(team, user)
                .map_err(TransportError::Subject)?
                .to_string(),
            via: CancelVia::NativeStop,
        }))
    }
}

enum ChannelKindLookupError {
    InvalidChannelId,
    RateLimited,
    Request(TransportError),
    MissingScope { needed: Option<String> },
    Response(TransportError),
    Flags,
}

impl From<Failed> for ChannelKindLookupError {
    fn from(failed: Failed) -> Self {
        let (error, needed) = match failed {
            Failed::Paused => return Self::RateLimited,
            Failed::Refused {
                error,
                needed_scope,
            } => (error, needed_scope),
            Failed::Unclear(error) => (error, None),
            Failed::Stopped => (failed.into(), None),
        };
        if let TransportError::Request(_) = &error {
            return Self::Request(error);
        }
        if let TransportError::Service { code } = &error {
            match code.as_str() {
                "ratelimited" => return Self::RateLimited,
                "missing_scope" => return Self::MissingScope { needed },
                _ => {}
            }
        }
        Self::Response(error)
    }
}

impl ChannelKindLookupError {
    fn record_drop(
        &self,
        received: &Span,
        transport: &str,
        team: &str,
        channel: &str,
        mention_ts: Option<&str>,
    ) {
        let mut slack_error = None;
        let mut needed = None;
        let mut hint = None;
        let error = match self {
            Self::Request(error) | Self::Response(error) => Some(dekopon_core::cause_chain(error)),
            Self::InvalidChannelId
            | Self::RateLimited
            | Self::MissingScope { .. }
            | Self::Flags => None,
        };
        let (cause, cause_type) = match self {
            Self::InvalidChannelId => ("channel-id", None),
            Self::RateLimited => ("rate-limited", None),
            Self::Request(error) => (
                "request",
                request_error(error).and_then(|error| {
                    if error.is_timeout() {
                        Some("timeout")
                    } else {
                        error.is_connect().then_some("connect")
                    }
                }),
            ),
            Self::MissingScope { needed: scope } => {
                slack_error = Some("missing_scope".into());
                needed = scope.as_deref();
                if needed.is_none() {
                    hint = Some("For private channels, check the groups:read bot scope");
                }
                ("response", Some("service"))
            }
            Self::Response(TransportError::Service { code }) => {
                slack_error = Some(code.logged());
                ("response", Some("service"))
            }
            Self::Response(error) => ("response", Some(error.category())),
            Self::Flags => ("channel-flags", None),
        };
        received.record("drop.reason", "conversation-unresolved");
        if let Some(ts) = mention_ts {
            dekopon_core::warn_event!(
                event: "gateway_conversation_unresolved",
                class: cause,
                transport,
                conversation.container = %dekopon_core::bounded_attribute(team),
                conversation.id = %dekopon_core::bounded_attribute(channel),
                message.id = %dekopon_core::bounded_attribute(ts),
                slack.error = slack_error.as_deref(),
                slack.needed = needed,
                hint,
                cause_type,
                error
            );
            return;
        }
        tracing::debug!(
            event = "gateway_conversation_unresolved",
            transport = "slack",
            cause,
            cause_type,
            "gateway.conversation.unresolved"
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub(super) enum SlackChannelKind {
    Im,
    Mpim,
    Channel,
    PrivateChannel,
}

impl SlackChannelKind {
    fn channel_type(self) -> &'static str {
        match self {
            Self::Im => "im",
            Self::Mpim => "mpim",
            Self::Channel => "channel",
            Self::PrivateChannel => "group",
        }
    }

    fn of_channel_type(value: &str) -> Option<Self> {
        match value {
            "im" => Some(Self::Im),
            "mpim" => Some(Self::Mpim),
            "channel" => Some(Self::Channel),
            "group" => Some(Self::PrivateChannel),
            _ => None,
        }
    }

    fn of_info(channel: &Value) -> Option<Self> {
        if channel["is_im"].as_bool() == Some(true) {
            return Some(Self::Im);
        }
        if channel["is_mpim"].as_bool() == Some(true) {
            return Some(Self::Mpim);
        }
        if channel["is_group"].as_bool() == Some(true)
            || channel["is_private"].as_bool() == Some(true)
        {
            Some(Self::PrivateChannel)
        } else {
            (channel["is_channel"].as_bool() == Some(true)).then_some(Self::Channel)
        }
    }

    const fn conversation_kind(self, threaded: bool) -> ConversationKind {
        match (self, threaded) {
            (Self::Im, _) => ConversationKind::DirectMessage,
            (Self::Mpim, _) => ConversationKind::GroupDirectMessage,
            (Self::Channel | Self::PrivateChannel, false) => ConversationKind::Channel,
            (Self::Channel | Self::PrivateChannel, true) => ConversationKind::Thread,
        }
    }
}

async fn open_socket(url: &str) -> Result<Socket, TransportError> {
    let (mut socket, _) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(|source| TransportError::Request(Box::new(source)))?;
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                let frame = serde_json::from_str::<Value>(&text)
                    .map_err(TransportError::MalformedResponse)?;
                if frame["type"] == "hello" {
                    break;
                }
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_))) => {}
            Some(Ok(Message::Close(_) | Message::Frame(_))) => {
                return Err(TransportError::Closed);
            }
            None => return Err(TransportError::Closed),
            Some(Err(source)) => return Err(TransportError::Request(Box::new(source))),
        }
    }
    Ok(Socket {
        #[cfg(test)]
        probe: None,
        stream: socket,
        first_envelope: None,
    })
}

fn is_refused_login(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Service { code }
            if matches!(
                code.as_str(),
                "account_inactive"
                    | "invalid_auth"
                    | "not_allowed_token_type"
                    | "not_authed"
                    | "token_expired"
                    | "token_revoked"
            )
    )
}

impl ChatTransport for SlackTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let (user_id, team_id) = self.auth_test().await?;
            self.identity = TransportIdentity {
                user_id: Some(user_id),
                handle: None,
            };
            self.team_id = Some(team_id);
            self.open().await?;
            Ok(self.identity.clone())
        })
    }

    fn retryable(&self, error: &TransportError) -> bool {
        !is_refused_login(error)
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                if let Some(event) = self.pending.pop_front() {
                    return Ok(event);
                }
                if let Err(error) = self.pump().await {
                    self.socket = None;
                    return Err(error);
                }
            }
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.replier) as Arc<dyn ChatDriver>
    }

    fn asset_fetcher(&self) -> Option<Arc<dyn AssetFetcher>> {
        Some(Arc::clone(&self.replier) as Arc<dyn AssetFetcher>)
    }

    fn thread_ownership(&self) -> Option<Arc<dyn ThreadOwnership>> {
        (self.experience == SlackExperience::Agent)
            .then(|| Arc::clone(&self.thread_ownership) as Arc<dyn ThreadOwnership>)
    }
}

pub(crate) struct SlackReplier {
    marks: Arc<marks::Marks>,
    name: String,
    endpoint: String,
    bot_token: Redacted<String>,
    http: reqwest::Client,
    experience: SlackExperience,
    agent_status_available: AtomicBool,
    assistant_status_available: AtomicBool,
    reaction_available: AtomicBool,
    questions: Mutex<Tracked<question::State>>,
    questions_asked: AtomicU64,
    cards_drawn: AtomicU64,
    added_reactions: Arc<Mutex<Tracked<()>>>,
    working_threads: Arc<Mutex<Tracked<()>>>,
    answers: Mutex<Tracked<Answer>>,
    posted: Mutex<Tracked<String>>,
    pauses: Arc<Pauses>,
    removals: Removals,
    working_cards: WorkingCards,
    reader_stops: Sender<ReaderStop, Refuse>,
}

pub(crate) struct TextPosts<'a> {
    driver: &'a SlackReplier,
    reply: &'a OutboundReply,
}

impl TextPosts<'_> {
    pub(crate) fn fits_update(&self) -> bool {
        fits_update(&self.reply.text) && tables_fit(&self.reply.text)
    }

    pub(crate) fn needs_split(&self) -> bool {
        match self.parts().as_slice() {
            [] => false,
            [only] => only.form == Form::Plain && !fits_update(&only.text),
            [_, _, ..] => true,
        }
    }

    fn fits_a_share(&self) -> bool {
        match self.parts().as_slice() {
            [] => true,
            [only] => only.form == Form::Blocks,
            [_, _, ..] => false,
        }
    }

    fn parts(&self) -> Vec<Part> {
        let text = &self.reply.text;
        let tables = Table::scan(text);
        super::message_parts(text, MARKDOWN_MAX_CHARS, super::TextUnit::Scalar, |part| {
            smaller_markdown_budget(text, &tables, part)
        })
        .map(|part| {
            let plain = tables
                .iter()
                .any(|table| !table.fits && table.overlaps(&part.source));
            Part {
                form: if plain { Form::Plain } else { Form::Blocks },
                text: part.text,
                source: part.source,
                reopened: part.reopened,
            }
        })
        .collect()
    }

    async fn send_into(
        self,
        target: &ReplyTarget,
        stop: &CancelSignal,
        sent: &mut Sent<'_>,
    ) -> Result<(), TransportError> {
        let text = &self.reply.text;
        let mut parts = self.parts();
        if parts.is_empty() {
            parts.push(Part {
                text: text.clone(),
                source: 0..text.len(),
                reopened: 0,
                form: Form::Blocks,
            });
        }
        for part in &parts {
            let posted = match part.form {
                Form::Blocks => self.post_blocks(target, part, stop, sent).await,
                Form::Plain => {
                    dekopon_core::warn_event!(
                        event: "gateway_slack_answer_plain",
                        class: "table-limits"
                    );
                    self.post_plain(target, part, stop, sent).await
                }
            };
            if let Err(failure) = posted {
                match &failure {
                    PostFailure::Lost(PostFate::Refused, _) => {}
                    PostFailure::Lost(PostFate::Unconfirmed, _) | PostFailure::Stopped => {
                        sent.receipt.refusals_reported();
                    }
                }
                let error = failure.into_error();
                sent.receipt
                    .sending(receipt::Part::Words(part.source.end))
                    .mark(error.fate().into());
                return Err(error);
            }
        }
        sent.receipt.refusals_reported();
        Ok(())
    }

    async fn post_blocks(
        &self,
        target: &ReplyTarget,
        part: &Part,
        stop: &CancelSignal,
        sent: &mut Sent<'_>,
    ) -> Result<(), PostFailure> {
        let last = part.source.end == self.reply.text.len();
        let footer = self.reply.footer.as_ref().filter(|_| last);
        let tables = Tables::of(&part.text);
        let formatting = Formatting::Blocks(footer, tables);
        let words = (part.text.as_str(), part.source.end);
        let mut posted = self.post(target, words, formatting, stop, sent).await;
        if tables == Tables::Wrapped
            && let Some(code) = posted.as_ref().err().and_then(PostFailure::refusal)
        {
            warn_table_refused(code);
            let formatting = Formatting::Blocks(footer, Tables::Markdown);
            posted = self.post(target, words, formatting, stop, sent).await;
        }
        let refusal = posted.as_ref().err().and_then(PostFailure::refusal);
        if let Some(code) = refusal
            .filter(|code| tables == Tables::Wrapped || BLOCK_REFUSALS.contains(&code.as_str()))
        {
            dekopon_core::warn_event!(
                event: "gateway_slack_answer_plain",
                class: "refused",
                slack.error = &*code.logged()
            );
            return self.post_plain(target, part, stop, sent).await;
        }
        posted
    }

    async fn post_plain(
        &self,
        target: &ReplyTarget,
        part: &Part,
        stop: &CancelSignal,
        sent: &mut Sent<'_>,
    ) -> Result<(), PostFailure> {
        let content_end = part.text.trim_end().len();
        let mut posts: Vec<_> = super::message_parts(
            &part.text,
            PLAIN_MAX_CHARS,
            super::TextUnit::Scalar,
            |post: &super::MessagePart| {
                (post.source.end >= content_end
                    && post.text.chars().count() > ONE_MESSAGE_MAX_CHARS)
                    .then_some(ONE_MESSAGE_MAX_CHARS)
            },
        )
        .take_while(|post| post.source.start < content_end)
        .map(|post| {
            let shown = post.source.end.saturating_sub(part.reopened);
            (post.text, part.source.start + shown.min(part.source.len()))
        })
        .collect();
        if let Some((last, _)) = posts.last_mut() {
            last.push_str("\n\n");
            last.push_str(FORMATTING_DROPPED);
        }
        for (text, shown) in posts {
            self.post(target, (&text, shown), Formatting::Plain, stop, sent)
                .await?;
        }
        Ok(())
    }
}

struct Part {
    text: String,
    source: std::ops::Range<usize>,
    reopened: usize,
    form: Form,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Form {
    Blocks,
    Plain,
}

#[derive(Clone, Copy)]
enum Formatting<'a> {
    Blocks(Option<&'a crate::progress::Footer>, Tables),
    Plain,
    Literal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Tables {
    Wrapped,
    Markdown,
}

impl Tables {
    fn of(text: &str) -> Self {
        if Table::scan(text).iter().any(|table| table.fits) {
            Self::Wrapped
        } else {
            Self::Markdown
        }
    }
}

enum PostFailure {
    Stopped,
    Lost(PostFate, TransportError),
}

impl PostFailure {
    fn refusal(&self) -> Option<&dekopon_core::RemoteText> {
        match self {
            Self::Lost(PostFate::Refused, error) => refusal(error),
            Self::Lost(PostFate::Unconfirmed, _) | Self::Stopped => None,
        }
    }

    fn into_error(self) -> TransportError {
        match self {
            Self::Stopped => TransportError::AnswerStopped,
            Self::Lost(PostFate::Refused, error) => error,
            Self::Lost(PostFate::Unconfirmed, error) => TransportError::Unclear(Box::new(error)),
        }
    }
}

// Slack names no code for a table it refuses, so every code but a rate limit counts as one.
fn refusal(error: &TransportError) -> Option<&dekopon_core::RemoteText> {
    if let TransportError::Service { code } = error {
        let rate_limited = matches!(
            code.as_str(),
            "http-429" | "ratelimited" | "rate_limited" | "message_limit_exceeded"
        );
        (!rate_limited).then_some(code)
    } else {
        None
    }
}

fn warn_table_refused(code: &dekopon_core::RemoteText) {
    dekopon_core::warn_event!(
        event: "gateway_slack_table_refused",
        class: "refused",
        slack.error = &*code.logged()
    );
}

// Refusals of the blocks alone: the same text without them can still post.
const BLOCK_REFUSALS: [&str; 3] = [
    "invalid_blocks",
    "invalid_blocks_format",
    "msg_blocks_too_long",
];
const FORMATTING_DROPPED: &str = "(Slack couldn't show this formatted, so it went as plain text.)";
// Even a plain post keeps room for the dropped-formatting line, so that line can't fail alone after
// the text landed.
pub(super) const ONE_MESSAGE_MAX_CHARS: usize = PLAIN_MAX_CHARS - FORMATTING_DROPPED.len() - 2;
// The table block's limits; Slack documents none of its own for a markdown block's tables.
const TABLE_MAX_CELL_CHARS: usize = 10_000;
const TABLE_MAX_ROWS: usize = 100;
const TABLE_MAX_COLUMNS: usize = 20;
const CONNECT_RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(2)];

fn fits_update(text: &str) -> bool {
    text.chars().nth(PROGRESS_MAX_CHARS).is_none()
}

fn notification_text(text: &str) -> &str {
    notification_prefix(text, NOTIFICATION_MAX_LENGTH)
}

fn notification_prefix(text: &str, limit: usize) -> &str {
    let mut length = 0;
    let cut = text.char_indices().find_map(|(offset, character)| {
        length += slack_length(character);
        (length > limit).then_some(offset)
    });
    &text[..cut.unwrap_or(text.len())]
}

pub(crate) fn notification_length(text: &str) -> usize {
    text.chars().map(slack_length).sum()
}

// Slack counts `&` as `&amp;` and an emoji as its name, and 60 allows for a long one.
const fn slack_length(character: char) -> usize {
    match character {
        '&' => 5,
        '<' | '>' => 4,
        '\u{a9}'
        | '\u{ae}'
        | '\u{203c}'
        | '\u{2049}'
        | '\u{20e3}'
        | '\u{2100}'..='\u{2bff}'
        | '\u{3030}'
        | '\u{303d}'
        | '\u{3297}'
        | '\u{3299}'
        | '\u{1f000}'..='\u{1faff}' => 60,
        _ => 1,
    }
}

fn tables_fit(text: &str) -> bool {
    Table::scan(text).iter().all(|table| table.fits)
}

fn smaller_markdown_budget(
    text: &str,
    tables: &[Table],
    part: &super::MessagePart,
) -> Option<usize> {
    let units_to = |offset: usize| {
        part.text[..part.reopened + offset - part.source.start]
            .chars()
            .count()
    };
    let budget = escaped_budget(&part.text);
    let mut cells = 0;
    for table in tables
        .iter()
        .filter(|table| table.fits && table.overlaps(&part.source))
    {
        let keeps_whole = table.start() > part.source.start
            && table.units <= MARKDOWN_MAX_CHARS
            && !text[part.source.start..table.start()].trim().is_empty();
        if keeps_whole && part.source.end < table.end {
            return Some(budget.map_or(units_to(table.start()), |budget| {
                budget.min(units_to(table.start()))
            }));
        }
        for row in table
            .rows
            .iter()
            .filter(|row| part.source.contains(&row.start))
        {
            cells += row.cells;
            if cells > TABLE_MAX_CELL_CHARS {
                let cut = units_to(if keeps_whole {
                    table.start()
                } else {
                    row.start
                });
                return Some(budget.map_or(cut, |budget| budget.min(cut)));
            }
        }
    }
    budget
}

fn escaped_budget(text: &str) -> Option<usize> {
    let escapes = marker_escapes(text);
    text.chars()
        .nth(MARKDOWN_MAX_CHARS - escapes.len().min(MARKDOWN_MAX_CHARS))?;
    let mut pending = escapes.iter().peekable();
    let mut added = 0;
    let mut fits = 0;
    for (units, (offset, _)) in text.char_indices().enumerate() {
        while pending.next_if(|at| **at <= offset).is_some() {
            added += 1;
        }
        if units + added > MARKDOWN_MAX_CHARS {
            break;
        }
        fits = units;
    }
    Some(fits)
}

struct Table {
    rows: Vec<TableRow>,
    columns: Vec<Align>,
    end: usize,
    units: usize,
    fits: bool,
}

struct TableRow {
    start: usize,
    cells: usize,
}

#[derive(Clone, Copy)]
enum Align {
    Left,
    Center,
    Right,
}

impl Align {
    fn as_str(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Center => "center",
            Self::Right => "right",
        }
    }
}

impl Table {
    fn start(&self) -> usize {
        self.rows.first().map_or(self.end, |row| row.start)
    }

    fn overlaps(&self, range: &std::ops::Range<usize>) -> bool {
        self.start() < range.end && range.start < self.end
    }

    fn block(&self, text: &str) -> Value {
        let rows: Vec<Vec<_>> = self
            .rows
            .iter()
            .map(|row| {
                let line = text[row.start..].lines().next().unwrap_or_default();
                let mut cells = table_cells(line).unwrap_or_default();
                cells.resize(self.columns.len(), String::new());
                cells.iter().map(|cell| cell::table_cell(cell)).collect()
            })
            .collect();
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|align| json!({ "is_wrapped": true, "align": align.as_str() }))
            .collect();
        json!({ "type": "table", "column_settings": columns, "rows": rows })
    }

    fn scan(text: &str) -> Vec<Self> {
        let mut lines = Vec::new();
        let mut offset = 0;
        for line in text.split_inclusive('\n') {
            lines.push((offset, line));
            offset += line.len();
        }
        // The splitter's own fences, so a table is found exactly where a cut treats text as prose.
        let fenced: Vec<_> = super::Fence::scan(text, usize::MAX, super::TextUnit::Scalar)
            .into_iter()
            .map(|fence| fence.opener.start..fence.end)
            .collect();
        let prose = |offset: usize| !fenced.iter().any(|fence| fence.contains(&offset));
        let mut tables = Vec::new();
        let mut index = 0;
        while let Some(&(start, line)) = lines.get(index) {
            index += 1;
            if !prose(start) {
                continue;
            }
            let Some(header) = table_cells(line) else {
                continue;
            };
            let Some(&(delimiter_start, delimiter)) = lines.get(index) else {
                continue;
            };
            let Some(columns) = delimiter_columns(delimiter)
                .filter(|columns| prose(delimiter_start) && columns.len() == header.len())
            else {
                continue;
            };
            index += 1;
            let mut rows = vec![TableRow {
                start,
                cells: cell_chars(&header),
            }];
            let mut longest = line.chars().count().max(delimiter.chars().count());
            let mut end = delimiter_start + delimiter.len();
            while let Some(&(row_start, row)) = lines.get(index)
                && prose(row_start)
                && let Some(cells) = table_cells(row)
            {
                index += 1;
                rows.push(TableRow {
                    start: row_start,
                    cells: cell_chars(&cells),
                });
                longest = longest.max(row.chars().count());
                end = row_start + row.len();
            }
            let units = text[start..end].chars().count();
            let fits = rows.len() <= TABLE_MAX_ROWS
                && header.len() <= TABLE_MAX_COLUMNS
                && rows.iter().map(|row| row.cells).sum::<usize>() <= TABLE_MAX_CELL_CHARS
                && longest <= MARKDOWN_MAX_CHARS;
            tables.push(Self {
                rows,
                columns,
                end,
                units,
                fits,
            });
        }
        tables
    }
}

fn cell_chars(cells: &[String]) -> usize {
    cells.iter().map(|cell| cell.chars().count()).sum()
}

fn table_cells(line: &str) -> Option<Vec<String>> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    let mut cells = Vec::new();
    let mut cell = String::new();
    let mut escaped = false;
    let mut piped = false;
    for character in line.chars() {
        if character == '|' && !escaped {
            piped = true;
            cells.push(cell.trim().to_owned());
            cell.clear();
        } else {
            if character == '|' {
                cell.pop();
            }
            cell.push(character);
        }
        escaped = character == '\\' && !escaped;
    }
    cells.push(cell.trim().to_owned());
    if !piped {
        return None;
    }
    if line.starts_with('|') {
        cells.remove(0);
    }
    if line.ends_with('|') && !line.ends_with("\\|") {
        cells.pop();
    }
    (!cells.is_empty()).then_some(cells)
}

fn delimiter_columns(line: &str) -> Option<Vec<Align>> {
    let line = line.trim();
    let line = line.strip_prefix('|').unwrap_or(line);
    let line = line.strip_suffix('|').unwrap_or(line);
    let mut columns = Vec::new();
    for cell in line.split('|') {
        let cell = cell.trim();
        let dashes = cell.trim_start_matches(':').trim_end_matches(':');
        if dashes.is_empty() || !dashes.bytes().all(|byte| byte == b'-') {
            return None;
        }
        columns.push(match (cell.starts_with(':'), cell.ends_with(':')) {
            (true, true) => Align::Center,
            (false, true) => Align::Right,
            (_, false) => Align::Left,
        });
    }
    Some(columns)
}

#[async_trait]
impl ChatDriver for SlackReplier {
    fn catchup_marks(&self) -> Option<&Arc<marks::Marks>> {
        Some(&self.marks)
    }

    fn slack(&self) -> Option<&SlackReplier> {
        Some(self)
    }

    fn text_posts<'a>(&'a self, reply: &'a OutboundReply) -> Option<TextPosts<'a>> {
        reply.images.is_empty().then_some(TextPosts {
            driver: self,
            reply,
        })
    }

    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            ATTACHMENTS_PER_REPLY,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let mut receipt = receipt::Receipt::of(&reply);
        self.send(target, reply, &mut receipt).await
    }

    async fn send(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        receipt: &mut receipt::Receipt,
    ) -> Result<(), TransportError> {
        let stop = ShareStop {
            signal: &CancelSignal::never(),
            session: None,
        };
        self.send_and_find(target, reply, stop, &mut Sent::new(receipt))
            .await
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        (self.experience == SlackExperience::Agent
            && self.agent_status_available.load(Ordering::Acquire))
        .then_some(self as &dyn NativeStatus)
    }

    fn session_status_renewal(&self) -> Option<Duration> {
        (self.experience == SlackExperience::Agent).then_some(SESSION_STATUS_RENEWAL)
    }

    fn status_text(&self) -> Option<&dyn StatusText> {
        (self.experience == SlackExperience::Agent
            && self.assistant_status_available.load(Ordering::Acquire))
        .then_some(self as &dyn StatusText)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        Some(self)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        self.reaction_available
            .load(Ordering::Acquire)
            .then_some(self as &dyn InboundReaction)
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        self.reaction_available
            .load(Ordering::Acquire)
            .then_some(self as &dyn SteerAck)
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        (self.experience == SlackExperience::Classic).then_some(self as &dyn CancelButton)
    }

    fn history(&self) -> Option<&dyn ChatHistory> {
        Some(self)
    }
}

#[async_trait]
impl ChatHistory for SlackReplier {
    async fn group_moves(
        &self,
        conversation: &Conversation,
        after: SystemTime,
        through: Option<&str>,
        before: &str,
    ) -> Result<MoveScan, TransportError> {
        let mut scan = MoveScan::default();
        if conversation.kind != ConversationKind::GroupDirectMessage {
            return Ok(scan);
        }
        let channel = conversation.id.to_ascii_uppercase();
        let horizon = slack_timestamp(after);
        let oldest = through.map_or(horizon.as_str(), |through| through.max(horizon.as_str()));
        let page_limit = HISTORY_PAGE_LIMIT.to_string();
        let history = [
            ("channel", channel.as_str()),
            ("latest", before),
            ("oldest", oldest),
            ("inclusive", "false"),
            ("limit", page_limit.as_str()),
        ];
        let (mut cursor, mut pages) = (String::new(), 0);
        loop {
            let Some(page) = self
                .move_page("conversations.history", &history, &mut cursor, &mut pages)
                .await?
            else {
                scan.capped = true;
                break;
            };
            let rows = page["messages"]
                .as_array()
                .ok_or(TransportError::Response)?;
            scan.markers.extend(
                rows.iter()
                    .filter(|row| row["mpdm_move"]["dest_channel_id_enc"].is_null())
                    .filter_map(move_marker)
                    .filter(|marker| marker.at.as_str() > oldest && marker.at.as_str() < before),
            );
            if cursor.is_empty() {
                break;
            }
        }
        Ok(scan)
    }

    async fn moved_from(
        &self,
        conversation: &Conversation,
        marker: &MoveMarker,
        after: SystemTime,
        deadline: tokio::time::Instant,
    ) -> Result<MoveLookup, TransportError> {
        let destination = conversation.id.to_ascii_uppercase();
        let source = match self.move_source(&destination, marker, deadline).await {
            Ok(Ok(source)) => source,
            Ok(Err(reason)) => return Ok(MoveLookup::Unconfirmed(reason.to_owned())),
            Err(TransportError::Service { code }) if !may_pass(&code) => {
                return Ok(MoveLookup::Unconfirmed(code.logged().into_owned()));
            }
            Err(error) => return Err(error),
        };
        let mut moved = MovedFrom {
            source: source.to_ascii_lowercase(),
            ..MovedFrom::default()
        };
        if let Some(reason) = self
            .list_moved(&destination, marker, after, deadline, &mut moved)
            .await?
        {
            tracing::info!(
                event = "gateway_room_move_listing_capped",
                reason = %reason,
                "gateway.room.move.listing.capped"
            );
            moved.capped = true;
        }
        Ok(MoveLookup::Moved(moved))
    }

    async fn attachment(
        &self,
        conversation: &Conversation,
        message_ts: &str,
        file_id: &str,
    ) -> Result<Option<PendingAsset>, TransportError> {
        let Some(root) = conversation.thread.as_deref() else {
            return Ok(None);
        };
        let channel = conversation.id.to_ascii_uppercase();
        if !canonical_timestamp(root)
            || !canonical_timestamp(message_ts)
            || !valid_channel(&channel)
        {
            return Ok(None);
        }
        const MAX_METADATA_BYTES: usize = 512 * 1024;
        let page = self
            .history_call(
                "conversations.replies",
                &[
                    ("channel", &channel),
                    ("ts", root),
                    ("oldest", message_ts),
                    ("inclusive", "true"),
                    ("limit", "10"),
                ],
                MAX_METADATA_BYTES,
            )
            .await?;
        Ok(thread_attachment(&page, root, message_ts, file_id))
    }
}

fn thread_attachment(
    page: &Value,
    root: &str,
    message_ts: &str,
    file_id: &str,
) -> Option<PendingAsset> {
    let messages = page["messages"].as_array()?;
    let message = messages.iter().find(|entry| {
        entry["ts"].as_str() == Some(message_ts)
            && match entry["thread_ts"].as_str() {
                Some(thread) => thread == root,
                None => message_ts == root,
            }
    })?;
    let file = message["files"]
        .as_array()?
        .iter()
        .find(|file| file["id"].as_str() == Some(file_id))?;
    let asset = pending_assets(&Value::Array(vec![file.clone()])).pop()?;
    asset.source.is_some().then_some(asset)
}

#[async_trait]
impl NativeStatus for SlackReplier {
    async fn set(&self, target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            thread_ts,
            initiator_user_id,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        if !self.agent_status_available.load(Ordering::Acquire) {
            return Err(TransportError::Service {
                code: "feature_disabled".into(),
            });
        }
        const METHOD: &str = "agents.sessions.setStatus";
        let key = format!("{channel_id}:{thread_ts}");
        let mut body = json!({ "channel_id": channel_id, "thread_ts": thread_ts });
        let result = match status {
            Status::Working => {
                body["status"] = json!("processing");
                body["initiator_user_id"] = json!(initiator_user_id);
                self.working_threads.lock().insert(key, ());
                self.liveness_call(METHOD, &body).await.map(|_| ())
            }
            Status::Idle => {
                body["status"] = json!("active");
                self.working_threads.lock().take(&key);
                let shown = Arc::clone(&self.working_threads);
                self.remove(METHOD, &body, Some(Mark { shown, key })).await
            }
        };
        if let Err(error) = &result
            && permanent_agent_error(error)
            && self.agent_status_available.swap(false, Ordering::AcqRel)
        {
            dekopon_core::warn_event!(
                event: "gateway_progress_degraded",
                class: error.category(),
                error: error,
                transport = "slack",
                surface = "agent-status"
            );
        }
        result
    }
}

#[async_trait]
impl StatusText for SlackReplier {
    fn min_interval(&self) -> Duration {
        PROGRESS_MIN_EDIT_INTERVAL
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
    ) -> Result<(), TransportError> {
        self.set_assistant_status(target, text.as_str()).await
    }

    async fn clear(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.set_assistant_status(target, "").await
    }
}

#[async_trait]
impl InboundReaction for SlackReplier {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            message_ts,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let key = format!("{channel_id}:{message_ts}");
        if !present {
            if self.added_reactions.lock().take(&key).is_none() {
                return Ok(());
            }
            let shown = Arc::clone(&self.added_reactions);
            return match self
                .remove(
                    "reactions.remove",
                    &reaction_body(channel_id, message_ts, LIVENESS_REACTION),
                    Some(Mark { shown, key }),
                )
                .await
            {
                Err(TransportError::Service { code }) if code == "no_reaction" => Ok(()),
                result => result,
            };
        }
        if !self.reaction_available.load(Ordering::Acquire) {
            return Err(TransportError::Service {
                code: "missing_scope".into(),
            });
        }
        // Remembered before it is sent, since a caller's deadline drops this call while Slack may
        // still add the reaction.
        let known = {
            let mut added = self.added_reactions.lock();
            let known = added.get(&key).is_some();
            added.insert(key.clone(), ());
            known
        };
        let added = self
            .add_reaction(channel_id, message_ts, LIVENESS_REACTION)
            .await;
        if !known && added.as_ref().is_err_and(|error| !timed_out(error)) {
            self.added_reactions.lock().take(&key);
        }
        self.reaction_added(added)
    }
}

#[async_trait]
impl SteerAck for SlackReplier {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            message_ts,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        if !self.reaction_available.load(Ordering::Acquire) {
            return Err(TransportError::Service {
                code: "missing_scope".into(),
            });
        }
        let added = self.add_reaction(channel_id, message_ts, "eyes").await;
        self.reaction_added(added)
    }
}

fn valid_channel(channel: &str) -> bool {
    !channel.is_empty() && channel.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

fn reply_address(target: &ReplyTarget) -> Result<(&str, Option<&str>), TransportError> {
    let ReplyTarget::Slack { channel, thread_ts } = target else {
        return Err(TransportError::Misaddressed);
    };
    if !valid_channel(channel)
        || thread_ts
            .as_deref()
            .is_some_and(|ts| !canonical_timestamp(ts))
    {
        return Err(TransportError::Misaddressed);
    }
    Ok((channel, thread_ts.as_deref()))
}

fn progress_channel(message: &MessageRef) -> Result<&str, TransportError> {
    let LivenessTarget::Slack { channel_id, .. } = &message.target else {
        return Err(TransportError::Misaddressed);
    };
    if !valid_channel(channel_id) || !canonical_timestamp(&message.id) {
        return Err(TransportError::Misaddressed);
    }
    Ok(channel_id)
}

#[async_trait]
impl ProgressMessage for SlackReplier {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: PROGRESS_MAX_CHARS,
            min_edit_interval: PROGRESS_MIN_EDIT_INTERVAL,
        }
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let LivenessTarget::Slack { thread_ts, .. } = target else {
            return Err(TransportError::Misaddressed);
        };
        let mut body = self.progress_body(target, text, cancel)?;
        body["thread_ts"] = json!(thread_ts);
        let answer = self.liveness_call("chat.postMessage", &body).await?;
        self.posted_progress(target, Some(thread_ts), &answer)
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        progress_channel(message)?;
        let mut body = self.progress_body(&message.target, text, cancel)?;
        body["ts"] = json!(message.id);
        self.liveness_call("chat.update", &body).await.map(|_| ())
    }

    async fn settle(
        &self,
        message: &MessageRef,
        text: &ProgressText,
    ) -> Result<(), TransportError> {
        const METHOD: &str = "chat.update";
        progress_channel(message)?;
        let mut body = self.progress_body(&message.target, text, false)?;
        body["ts"] = json!(message.id);
        let request = self.json_request(METHOD, &body)?;
        self.removals
            .call(&self.pauses, METHOD, request, None, Again::AfterAnyRefusal)
            .await
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        let channel_id = progress_channel(message)?;
        self.remove(
            "chat.delete",
            &json!({ "channel": channel_id, "ts": message.id }),
            None,
        )
        .await
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        let channel_id = progress_channel(message)?;
        if !reply.images.is_empty() {
            return Err(TransportError::Service {
                code: "answer-has-attachments".into(),
            });
        }
        if !fits_update(&reply.text) {
            return Err(TransportError::Service {
                code: "answer-too-long".into(),
            });
        }
        if !tables_fit(&reply.text) {
            return Err(TransportError::Service {
                code: "answer-table-limits".into(),
            });
        }
        let body = json!({
            "channel": channel_id,
            "ts": message.id,
            "text": notification_text(&reply.text),
            "blocks": answer_blocks(
                &reply.text,
                reply.footer.as_ref(),
                Tables::Wrapped,
                footer_uuid,
            )?,
        });
        self.change_message("chat.update", &body).await?;
        self.remember_answer(
            channel_id,
            &message.id,
            &reply.text,
            reply.slack_turn.as_ref(),
        );
        Ok(())
    }
}

#[async_trait]
impl CancelButton for SlackReplier {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        let AckToken::Slack { envelope_id } = &press.ack else {
            return Err(TransportError::Response);
        };
        if envelope_id.is_empty() {
            return Err(TransportError::Response);
        }
        Ok(())
    }
}

impl TextPosts<'_> {
    pub(crate) async fn post_literal(&self, target: &ReplyTarget) -> Result<(), TransportError> {
        self.post(
            target,
            (&self.reply.text, self.reply.text.len()),
            Formatting::Literal,
            &CancelSignal::never(),
            &mut Sent::new(&mut receipt::Receipt::of(self.reply)),
        )
        .await
        .map_err(PostFailure::into_error)
    }

    async fn post(
        &self,
        target: &ReplyTarget,
        (text, through): (&str, usize),
        formatting: Formatting<'_>,
        stop: &CancelSignal,
        sent: &mut Sent<'_>,
    ) -> Result<(), PostFailure> {
        let refused = |error| PostFailure::Lost(PostFate::Refused, error);
        let (channel, thread_ts) = reply_address(target).map_err(refused)?;
        let mut body = json!({ "channel": channel, "text": text });
        match formatting {
            Formatting::Blocks(footer, tables) => {
                body["blocks"] =
                    answer_blocks(text, footer, tables, footer_uuid).map_err(refused)?;
            }
            // Without blocks Slack still renders `text` as mrkdwn unless told not to.
            Formatting::Plain => body["mrkdwn"] = Value::Bool(false),
            Formatting::Literal => {
                body["text"] = Value::String(encode_slack_text(text));
                body["mrkdwn"] = Value::Bool(false);
                body["parse"] = json!("none");
                body["unfurl_links"] = Value::Bool(false);
                body["unfurl_media"] = Value::Bool(false);
            }
        }
        if let Some(thread_ts) = thread_ts {
            body["thread_ts"] = Value::String(thread_ts.to_owned());
        }
        let mut sending = sent.receipt.sending(receipt::Part::Words(through));
        let replaced = match (&self.reply.replaces, formatting) {
            (Some(kept), Formatting::Blocks(..)) if sent.messages.is_empty() => {
                self.driver
                    .replace_kept(kept, text, &body["blocks"], stop, &mut sending)
                    .await?
            }
            (Some(_) | None, Formatting::Blocks(..) | Formatting::Plain | Formatting::Literal) => {
                None
            }
        };
        let timestamp = match replaced {
            Some(timestamp) => timestamp,
            None => {
                self.driver
                    .post_message(
                        channel,
                        &body,
                        stop,
                        Some(&mut sent.rate_limit_wait),
                        Some(&mut sending),
                    )
                    .await?
            }
        };
        sending.mark(Attempt::Confirmed);
        self.driver
            .remember_answer(channel, &timestamp, text, self.reply.slack_turn.as_ref());
        self.driver.remember_posted(channel, thread_ts, &timestamp);
        sent.messages.push(timestamp);
        Ok(())
    }
}

impl SlackReplier {
    pub(crate) async fn answer(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        cancellation: &SessionCancellation,
        sent: &mut Sent<'_>,
    ) -> Result<(), TransportError> {
        cancellation.start_delivery();
        let stop = ShareStop {
            signal: &cancellation.signal(),
            session: Some(cancellation),
        };
        let result = self.send_and_find(target, reply, stop, sent).await;
        cancellation.finish_delivery();
        if stop.signal.is_cancelled() {
            sent.receipt.dismiss_files_line();
        }
        result
    }

    async fn send_and_find(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        stop: ShareStop<'_>,
        sent: &mut Sent<'_>,
    ) -> Result<(), TransportError> {
        let result = self.send_reply(target, reply, stop, sent).await;
        if let Some(file) = &sent.share {
            self.find_share(target, file).await;
        }
        result
    }

    async fn post_message(
        &self,
        channel: &str,
        body: &Value,
        stop: &CancelSignal,
        rate_limit_wait: Option<&mut Duration>,
        sending: Option<&mut Sending<'_>>,
    ) -> Result<String, PostFailure> {
        const METHOD: &str = "chat.postMessage";
        let request = self
            .json_request(METHOD, body)
            .map_err(|error| PostFailure::Lost(PostFate::Refused, error))?;
        let call = Call {
            limit: SLACK_REQUEST_TIMEOUT,
            rate_limit_wait,
            sending,
            ..Call::waiting(METHOD, stop, Retry::Post)
        };
        let sent = self.pauses.send(call, || request.try_clone()).await;
        let body = sent.map_err(|failed| match failed {
            Failed::Stopped => PostFailure::Stopped,
            Failed::Paused | Failed::Refused { .. } | Failed::Unclear(_) => {
                let (fate, error) = failed.into_parts();
                PostFailure::Lost(fate, error)
            }
        })?;
        let response_channel = body["channel"].as_str();
        let timestamp = body["ts"].as_str().filter(|ts| canonical_timestamp(ts));
        let (Some(response_channel), Some(timestamp)) = (response_channel, timestamp) else {
            return Err(PostFailure::Lost(
                PostFate::Unconfirmed,
                TransportError::Response,
            ));
        };
        if response_channel != channel {
            return Err(PostFailure::Lost(
                PostFate::Unconfirmed,
                TransportError::Response,
            ));
        }
        Ok(timestamp.to_owned())
    }

    pub(crate) async fn post_now(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        stop: &CancelSignal,
        sent: &mut Sent<'_>,
    ) -> Result<(), dekopon_agent::attachment::PostError> {
        use dekopon_agent::attachment::PostError;
        *sent.receipt = receipt::Receipt::of(&reply);
        let stop = ShareStop {
            signal: stop,
            session: None,
        };
        let result = self.send_reply(target, reply, stop, sent).await;
        if let Err(error) = &result {
            dekopon_core::warn_event!(
                event: "gateway_slack_post_failed",
                class: error.category(),
                error: error
            );
        }
        if sent.receipt.rest() == Attempt::Confirmed {
            let files = sent.receipt.files();
            if files.contains(&Attempt::Unconfirmed) {
                return Err(PostError::FilesUnclear);
            }
            let failed: Vec<_> = files
                .iter()
                .enumerate()
                .filter_map(|(i, file)| (*file != Attempt::Confirmed).then_some(i))
                .collect();
            if !failed.is_empty() {
                return Err(PostError::Partial { failed });
            }
        }
        result.map_err(|error| {
            if let TransportError::AnswerStopped = error {
                if sent.receipt.confirmed() == 0 {
                    PostError::Stopped
                } else {
                    PostError::Unclear {
                        cause: error.category(),
                    }
                }
            } else if sent.receipt.confirmed() > 0 {
                PostError::Unclear {
                    cause: "undelivered",
                }
            } else if let TransportError::Service { code } = &error
                && code != "unknown"
                && !may_pass(code)
            {
                PostError::Refused {
                    code: code.logged().into_owned(),
                }
            } else {
                PostError::Unclear {
                    cause: error.category(),
                }
            }
        })
    }

    async fn send_reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        stop: ShareStop<'_>,
        sent: &mut Sent<'_>,
    ) -> Result<(), TransportError> {
        if let Some(parts) = self.text_posts(&reply) {
            return parts.send_into(target, stop.signal, sent).await;
        }
        self.upload_attachments(target, reply, stop, sent).await
    }

    async fn upload_attachments(
        &self,
        target: &ReplyTarget,
        mut reply: OutboundReply,
        stop: ShareStop<'_>,
        sent: &mut Sent<'_>,
    ) -> Result<(), TransportError> {
        let mut images = super::hydration::ImageQueue::new(std::mem::take(&mut reply.images));
        let (channel, thread_ts) = reply_address(target)?;
        let total = images.len();
        let mut uploaded = Vec::with_capacity(total);
        while let Some(read) = images.next().await {
            if stop.signal.is_cancelled() {
                return Err(TransportError::AnswerStopped);
            }
            let index = total - images.len() - 1;
            let upload = match read {
                Ok((_, image)) => {
                    self.upload_file(image, stop.signal, &mut sent.rate_limit_wait)
                        .await
                }
                Err(error) => Err(error),
            };
            match upload {
                Ok(file) => uploaded.push((index, file)),
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_reply_attachment_failed",
                        class: error.category(),
                        error: &error,
                        transport = "slack",
                        attachment.index = index
                    );
                    sent.receipt
                        .sending(receipt::Part::File {
                            index,
                            caption: None,
                        })
                        .mark(Attempt::Refused);
                }
            }
        }
        let length = reply.text.len();
        sent.receipt.append_refused_files(&mut reply.text);
        let posts = TextPosts {
            driver: self,
            reply: &reply,
        };
        // A share is a new message, so only text sent on its own can replace the kept one.
        if !uploaded.is_empty() && posts.fits_a_share() && reply.replaces.is_none() {
            if !stop.may_share() {
                return Err(TransportError::AnswerStopped);
            }
            let shared = self
                .share_files(channel, thread_ts, &reply, &uploaded, sent)
                .await;
            match shared {
                Ok(()) => {
                    sent.receipt.refusals_reported();
                    return Ok(());
                }
                Err((PostFate::Refused, TransportError::Service { code }))
                    if code == "msg_too_long" || BLOCK_REFUSALS.contains(&code.as_str()) =>
                {
                    dekopon_core::warn_event!(
                        event: "gateway_slack_share_text_refused",
                        class: "refused",
                        slack.error = code.as_str()
                    );
                    stop.share_refused();
                }
                Err((fate, error)) => {
                    warn_unshared(&uploaded, fate, &error);
                    if fate == PostFate::Unconfirmed {
                        sent.receipt.refusals_reported();
                        return Err(TransportError::Unclear(Box::new(error)));
                    }
                    sent.receipt
                        .sending(receipt::Part::Batch(length))
                        .mark(Attempt::Refused);
                    reply.text.truncate(length);
                    sent.receipt.append_refused_files(&mut reply.text);
                    uploaded.clear();
                }
            }
        }
        if !reply.text.trim().is_empty() {
            TextPosts {
                driver: self,
                reply: &reply,
            }
            .send_into(target, stop.signal, sent)
            .await?;
        } else {
            sent.receipt
                .sending(receipt::Part::Words(0))
                .mark(Attempt::Confirmed);
        }
        if uploaded.is_empty() {
            return Ok(());
        }
        if !stop.may_share() {
            sent.receipt.dismiss_files_line();
            return Err(TransportError::AnswerStopped);
        }
        let shared = self
            .share_files(
                channel,
                thread_ts,
                &OutboundReply::text(String::new()),
                &uploaded,
                sent,
            )
            .await;
        if let Err((fate, error)) = shared {
            warn_unshared(&uploaded, fate, &error);
            sent.receipt
                .sending(receipt::Part::Batch(0))
                .mark(fate.into());
            let notice = match fate {
                PostFate::Refused => sent.receipt.refused_files_line(),
                PostFate::Unconfirmed => sent.receipt.take_files_line(),
            };
            if let Some(line) = notice
                && let Err(error) = (TextPosts {
                    driver: self,
                    reply: &OutboundReply::text(line),
                })
                .send_into(target, stop.signal, sent)
                .await
            {
                dekopon_core::warn_event!(
                    event: "gateway_slack_post_failed",
                    class: error.category(),
                    error: &error
                );
            }
        }
        Ok(())
    }

    async fn upload_file(
        &self,
        image: super::hydration::HydratedImage,
        stop: &CancelSignal,
        rate_limit_wait: &mut Duration,
    ) -> Result<UploadedFile, TransportError> {
        const DESCRIBE: &str = "files.getUploadURLExternal";
        super::hydration::validate_file_type(&image.media_type)?;
        let filename = image.filename;
        let length = image.bytes.len().to_string();
        let request = self
            .http
            .post(format!("{}/api/{DESCRIBE}", self.endpoint))
            .header(
                "authorization",
                format!("Bearer {}", self.bot_token.expose()),
            )
            .form(&[("filename", filename.as_str()), ("length", length.as_str())]);
        let call = Call {
            limit: SLACK_REQUEST_TIMEOUT,
            rate_limit_wait: Some(rate_limit_wait),
            ..Call::waiting(DESCRIBE, stop, Retry::Throttled)
        };
        let described = self.pauses.send(call, || request.try_clone()).await?;
        let upload_url = described["upload_url"]
            .as_str()
            .ok_or(TransportError::Response)?;
        let id = described["file_id"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or(TransportError::Response)?
            .to_owned();
        if !is_slack_upload_url(upload_url, &self.endpoint) {
            return Err(TransportError::Response);
        }
        let request = self
            .http
            .post(upload_url)
            .header("content-type", image.media_type)
            .body(image.bytes);
        let mut uploaded = request::send("file.upload", SLACK_REQUEST_TIMEOUT, request)
            .await
            .map_err(super::request_failed)?;
        if !uploaded.status().is_success() {
            return Err(TransportError::Service {
                code: dekopon_core::RemoteText::numbered(
                    "http-",
                    i64::from(uploaded.status().as_u16()),
                ),
            });
        }
        uploaded.accepted();
        Ok(UploadedFile {
            id,
            title: filename,
        })
    }

    async fn share_files(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        reply: &OutboundReply,
        files: &[(usize, UploadedFile)],
        sent: &mut Sent<'_>,
    ) -> Result<(), (PostFate, TransportError)> {
        let (comment, footer) = (reply.text.as_str(), reply.footer.as_ref());
        let refused = |error| (PostFate::Refused, error);
        let mut body = json!({
            "files": files
                .iter()
                .map(|(_, file)| json!({"id": file.id, "title": file.title}))
                .collect::<Vec<_>>(),
            "channel_id": channel,
        });
        if footer.is_some() {
            let blocks =
                answer_blocks(comment, footer, Tables::Markdown, footer_uuid).map_err(refused)?;
            body["blocks"] = Value::String(blocks.to_string());
        } else if !comment.is_empty() {
            body["initial_comment"] = Value::String(comment.to_owned());
        }
        if let Some(thread_ts) = thread_ts {
            body["thread_ts"] = Value::String(thread_ts.to_owned());
        }
        const METHOD: &str = "files.completeUploadExternal";
        let request = self.json_request(METHOD, &body).map_err(refused)?;
        let never = CancelSignal::never();
        let mut sending = sent.receipt.sending(receipt::Part::Batch(comment.len()));
        let call = Call {
            limit: SLACK_REQUEST_TIMEOUT,
            sending: Some(&mut sending),
            rate_limit_wait: Some(&mut sent.rate_limit_wait),
            ..Call::waiting(METHOD, &never, Retry::Throttled)
        };
        let completed = self
            .pauses
            .send(call, || request.try_clone())
            .await
            .map_err(Failed::into_parts)?;
        let shared = completed["files"].as_array();
        let confirmed = files.iter().all(|(_, file)| {
            shared.is_some_and(|shared| shared.iter().any(|entry| entry["id"] == file.id.as_str()))
        });
        if !confirmed {
            return Err((PostFate::Unconfirmed, TransportError::Response));
        }
        sending.mark(Attempt::Confirmed);
        sent.share = files.first().map(|(_, file)| file.id.clone());
        Ok(())
    }
}

struct UploadedFile {
    id: String,
    title: String,
}

#[derive(Clone, Copy)]
struct ShareStop<'a> {
    signal: &'a CancelSignal,
    session: Option<&'a SessionCancellation>,
}

impl ShareStop<'_> {
    // A session's last check and its refusal of later stops are one step, so no stop is both
    // accepted and too late.
    fn may_share(self) -> bool {
        match self.session {
            Some(session) => session.complete(),
            None => !self.signal.is_cancelled(),
        }
    }

    fn share_refused(self) {
        if let Some(session) = self.session {
            session.start_delivery();
        }
    }
}

fn warn_unshared(files: &[(usize, UploadedFile)], fate: PostFate, error: &TransportError) {
    for (index, _) in files {
        dekopon_core::warn_event!(
            event: "gateway_reply_attachment_failed",
            class: error.category(),
            error: error,
            transport = "slack",
            attachment.index = index,
            attachment.may_have_posted = fate == PostFate::Unconfirmed
        );
    }
}

impl SlackReplier {
    async fn set_assistant_status(
        &self,
        target: &LivenessTarget,
        text: &str,
    ) -> Result<(), TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            thread_ts,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        if !self.assistant_status_available.load(Ordering::Acquire) {
            return Err(TransportError::Service {
                code: "feature_disabled".into(),
            });
        }
        let result = self
            .liveness_call(
                "assistant.threads.setStatus",
                &json!({
                    "channel_id": channel_id,
                    "thread_ts": thread_ts,
                    "status": text,
                }),
            )
            .await
            .map(|_| ());
        if let Err(error) = &result
            && permanent_agent_error(error)
            && self
                .assistant_status_available
                .swap(false, Ordering::AcqRel)
        {
            dekopon_core::warn_event!(
                event: "gateway_progress_degraded",
                class: error.category(),
                error: error,
                transport = "slack",
                surface = "assistant-status"
            );
        }
        result
    }

    fn reaction_added(&self, added: Result<(), TransportError>) -> Result<(), TransportError> {
        match added {
            Err(TransportError::Service { code }) if code == "already_reacted" => Ok(()),
            Err(error) => {
                self.reaction_failed(&error);
                Err(error)
            }
            Ok(()) => Ok(()),
        }
    }

    fn reaction_failed(&self, error: &TransportError) {
        if let Some(cause) = PermanentReactionError::classify(error)
            && self.reaction_available.swap(false, Ordering::AcqRel)
        {
            dekopon_core::warn_event!(
                event: "gateway_progress_degraded",
                class: cause.category(),
                error: error,
                transport = %self.name,
                surface = "reaction"
            );
        }
    }

    async fn add_reaction(
        &self,
        channel: &str,
        timestamp: &str,
        name: &str,
    ) -> Result<(), TransportError> {
        self.liveness_call("reactions.add", &reaction_body(channel, timestamp, name))
            .await
            .map(|_| ())
    }

    pub(crate) fn working_card(&self) -> WorkingCard {
        self.working_cards.join()
    }

    pub(crate) fn paused_until(&self, method: &str) -> Option<tokio::time::Instant> {
        self.pauses.until(method)
    }

    // A classic DM is answered outside any thread, so the card goes where the answer will.
    pub(crate) async fn post_card(
        &self,
        target: &LivenessTarget,
        reply: &ReplyTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let (_, thread_ts) = reply_address(reply)?;
        let mut body = self.progress_body(target, text, cancel)?;
        if let Some(thread_ts) = thread_ts {
            body["thread_ts"] = json!(thread_ts);
        }
        // Tells a refused post from one that may have landed, which is never sent again.
        let answer = self.change_message("chat.postMessage", &body).await?;
        self.posted_progress(target, thread_ts, &answer)
    }

    fn posted_progress(
        &self,
        target: &LivenessTarget,
        thread_ts: Option<&str>,
        answer: &Value,
    ) -> Result<MessageRef, TransportError> {
        let LivenessTarget::Slack { channel_id, .. } = target else {
            return Err(TransportError::Misaddressed);
        };
        let (Some(posted_channel), Some(timestamp)) =
            (answer["channel"].as_str(), answer["ts"].as_str())
        else {
            return Err(TransportError::Response);
        };
        if posted_channel != channel_id || !canonical_timestamp(timestamp) {
            return Err(TransportError::Response);
        }
        self.remember_posted(channel_id, thread_ts, timestamp);
        Ok(MessageRef {
            target: target.clone(),
            id: timestamp.to_owned(),
        })
    }

    fn progress_body(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<Value, TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            message_ts,
            conversation_id,
            ..
        } = target
        else {
            return Err(TransportError::Misaddressed);
        };
        let mut blocks = vec![match text {
            ProgressText::Line(line) => markdown_block(line),
            ProgressText::Plan { plan, .. } => plan.block(),
            // A turn and the jobs it started can each draw a card on the same message.
            ProgressText::Card { card, title } => card.block(
                title,
                &format!(
                    "dekopon-steps-{message_ts}-{}",
                    self.cards_drawn.fetch_add(1, Ordering::Relaxed)
                ),
            ),
        }];
        if cancel && self.experience == SlackExperience::Classic {
            blocks.push(json!({
                "type": "actions",
                "elements": [{
                    "type": "button",
                    "action_id": CANCEL_ACTION_ID,
                    "style": "danger",
                    "text": { "type": "plain_text", "text": "Stop" },
                    "value": conversation_id,
                }],
            }));
        }
        let shown = notification_text(text.as_str());
        Ok(json!({
            "channel": channel_id,
            "text": match text {
                // Slack reads markup here, and a command may hold a mention; block titles are plain.
                ProgressText::Card { .. } => encode_slack_text(shown),
                ProgressText::Line(_) | ProgressText::Plan { .. } => shown.to_owned(),
            },
            "unfurl_links": false,
            "unfurl_media": false,
            "blocks": blocks,
        }))
    }

    async fn lookup(&self, method: &str, query: &[(&str, &str)]) -> Result<Value, TransportError> {
        let request = self.get_request(method, query);
        let sent = self.pauses.send(Call::now(method), || request.try_clone());
        Ok(sent.await?)
    }

    fn get_request(&self, method: &str, query: &[(&str, &str)]) -> reqwest::RequestBuilder {
        self.http
            .get(format!("{}/api/{method}", self.endpoint))
            .query(query)
            .header(
                "authorization",
                format!("Bearer {}", self.bot_token.expose()),
            )
    }

    fn json_request(
        &self,
        method: &str,
        body: &Value,
    ) -> Result<reqwest::RequestBuilder, TransportError> {
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing a serde_json::Value cannot fail: it holds no non-string map keys \
                      and serde_json::Number rejects non-finite floats"
        )]
        let encoded = serde_json::to_vec(body).map_err(|_| TransportError::Response)?;
        Ok(self
            .http
            .post(format!("{}/api/{method}", self.endpoint))
            .header("content-type", "application/json; charset=utf-8")
            .header(
                "authorization",
                format!("Bearer {}", self.bot_token.expose()),
            )
            .body(encoded))
    }

    async fn liveness_call(&self, method: &str, body: &Value) -> Result<Value, TransportError> {
        let request = self.json_request(method, body)?;
        let sent = self.pauses.send(Call::now(method), || request.try_clone());
        Ok(sent.await?)
    }

    async fn remove(
        &self,
        method: &'static str,
        body: &Value,
        mark: Option<Mark>,
    ) -> Result<(), TransportError> {
        let request = self.json_request(method, body)?;
        self.removals
            .call(
                &self.pauses,
                method,
                request,
                mark,
                Again::AfterThrottleOrTimeout,
            )
            .await
    }

    async fn change_message(&self, method: &str, body: &Value) -> Result<Value, TransportError> {
        let request = self.json_request(method, body)?;
        let sent = self.pauses.send(Call::now(method), || request.try_clone());
        sent.await.map_err(|failed| match failed {
            Failed::Unclear(source) => TransportError::Unclear(Box::new(source)),
            Failed::Refused { .. } | Failed::Paused | Failed::Stopped => failed.into(),
        })
    }

    async fn history_page(
        &self,
        method: &str,
        query: &[(&str, &str)],
    ) -> Result<Value, TransportError> {
        self.history_call(method, query, usize::MAX).await
    }

    async fn move_page(
        &self,
        method: &str,
        query: &[(&str, &str)],
        cursor: &mut String,
        pages: &mut usize,
    ) -> Result<Option<Value>, TransportError> {
        self.capped_page(method, query, cursor, pages, MOVE_READ_PAGES)
            .await
    }

    async fn capped_page(
        &self,
        method: &str,
        query: &[(&str, &str)],
        cursor: &mut String,
        pages: &mut usize,
        cap: usize,
    ) -> Result<Option<Value>, TransportError> {
        if *pages == cap {
            return Ok(None);
        }
        *pages += 1;
        let mut query = query.to_vec();
        if !cursor.is_empty() {
            query.push(("cursor", cursor.as_str()));
        }
        let page = self.history_page(method, &query).await?;
        page["response_metadata"]["next_cursor"]
            .as_str()
            .unwrap_or_default()
            .clone_into(cursor);
        Ok(Some(page))
    }

    // What the destination shows from before the marker; a reason means the listing stopped early.
    async fn list_moved(
        &self,
        destination: &str,
        marker: &MoveMarker,
        after: SystemTime,
        deadline: tokio::time::Instant,
        moved: &mut MovedFrom,
    ) -> Result<Option<String>, TransportError> {
        let oldest = slack_timestamp(after);
        let page_limit = HISTORY_PAGE_LIMIT.to_string();
        let history = [
            ("channel", destination),
            ("latest", marker.at.as_str()),
            ("oldest", oldest.as_str()),
            ("inclusive", "false"),
            ("limit", page_limit.as_str()),
        ];
        let (mut cursor, mut pages) = (String::new(), 0);
        let mut threads = Vec::new();
        loop {
            let page = match listed(
                timed(
                    deadline,
                    self.capped_page(
                        "conversations.history",
                        &history,
                        &mut cursor,
                        &mut pages,
                        MOVE_LISTING_PAGES,
                    ),
                )
                .await,
            )? {
                Ok(page) => page,
                Err(reason) => return Ok(Some(reason)),
            };
            for row in page["messages"]
                .as_array()
                .ok_or(TransportError::Response)?
            {
                let Some(ts) = moved_row(row) else {
                    continue;
                };
                moved.messages.insert(ts.to_owned());
                if row["thread_ts"].as_str().is_none_or(|root| root == ts) {
                    moved.roots.insert(ts.to_owned());
                    if row["reply_count"].as_u64().unwrap_or(0) > 0 {
                        threads.push(ts.to_owned());
                    }
                }
            }
            if cursor.is_empty() {
                break;
            }
        }
        for root in &threads {
            let replies = [
                ("channel", destination),
                ("ts", root.as_str()),
                ("latest", marker.at.as_str()),
                ("inclusive", "false"),
                ("limit", page_limit.as_str()),
            ];
            cursor.clear();
            loop {
                let page = match listed(
                    timed(
                        deadline,
                        self.capped_page(
                            "conversations.replies",
                            &replies,
                            &mut cursor,
                            &mut pages,
                            MOVE_LISTING_PAGES,
                        ),
                    )
                    .await,
                )? {
                    Ok(page) => page,
                    Err(reason) => return Ok(Some(reason)),
                };
                moved.messages.extend(
                    page["messages"]
                        .as_array()
                        .ok_or(TransportError::Response)?
                        .iter()
                        .filter_map(moved_row)
                        .map(str::to_owned),
                );
                if cursor.is_empty() {
                    break;
                }
            }
        }
        Ok(None)
    }

    // Slack keeps one group DM per member set, so the first exact match is the only candidate.
    async fn move_source(
        &self,
        destination: &str,
        marker: &MoveMarker,
        deadline: tokio::time::Instant,
    ) -> Result<Result<String, &'static str>, TransportError> {
        let members_limit = (marker.existing.len() + 1).to_string();
        let page_limit = HISTORY_PAGE_LIMIT.to_string();
        let (mut cursor, mut requests) = (String::new(), 0);
        loop {
            let listing = [
                ("types", "mpim"),
                ("exclude_archived", "true"),
                ("limit", page_limit.as_str()),
            ];
            let page = timed(
                deadline,
                self.capped_page(
                    "users.conversations",
                    &listing,
                    &mut cursor,
                    &mut requests,
                    MOVE_SOURCE_REQUESTS,
                ),
            )
            .await?;
            let Some(page) = page else {
                return Ok(Err("deadline"));
            };
            let Some(page) = page else {
                return Ok(Err("source-requests"));
            };
            for candidate in page["channels"]
                .as_array()
                .ok_or(TransportError::Response)?
                .iter()
                .filter_map(|channel| channel["id"].as_str())
                .filter(|id| !id.eq_ignore_ascii_case(destination))
            {
                if requests == MOVE_SOURCE_REQUESTS {
                    return Ok(Err("source-requests"));
                }
                requests += 1;
                let Some(members) = timed(
                    deadline,
                    self.history_page(
                        "conversations.members",
                        &[("channel", candidate), ("limit", members_limit.as_str())],
                    ),
                )
                .await?
                else {
                    return Ok(Err("deadline"));
                };
                let complete = members["response_metadata"]["next_cursor"]
                    .as_str()
                    .is_none_or(str::is_empty);
                if complete && member_set(&members["members"]).as_ref() == Some(&marker.existing) {
                    return Ok(
                        match timed(deadline, self.confirms_move(candidate, destination, marker))
                            .await?
                        {
                            None => Err("deadline"),
                            Some(true) => Ok(candidate.to_owned()),
                            Some(false) => Err("no-source-row"),
                        },
                    );
                }
            }
            if cursor.is_empty() {
                return Ok(Err("no-source"));
            }
        }
    }

    async fn confirms_move(
        &self,
        source: &str,
        destination: &str,
        marker: &MoveMarker,
    ) -> Result<bool, TransportError> {
        let Some(at) = slack_instant(&marker.at) else {
            return Ok(false);
        };
        let oldest = slack_timestamp(at.checked_sub(MOVE_CONFIRM_WINDOW).unwrap_or(at));
        let latest = slack_timestamp(at + MOVE_CONFIRM_WINDOW);
        let page_limit = HISTORY_PAGE_LIMIT.to_string();
        let page = self
            .history_page(
                "conversations.history",
                &[
                    ("channel", source),
                    ("oldest", oldest.as_str()),
                    ("latest", latest.as_str()),
                    ("inclusive", "true"),
                    ("limit", page_limit.as_str()),
                ],
            )
            .await?;
        Ok(page["messages"]
            .as_array()
            .ok_or(TransportError::Response)?
            .iter()
            .filter(|row| {
                row["mpdm_move"]["dest_channel_id_enc"]
                    .as_str()
                    .is_some_and(|named| named.eq_ignore_ascii_case(destination))
            })
            .filter_map(move_marker)
            .any(|row| {
                row.actor == marker.actor
                    && row.existing == marker.existing
                    && row.new == marker.new
            }))
    }

    async fn history_call(
        &self,
        method: &str,
        query: &[(&str, &str)],
        max_bytes: usize,
    ) -> Result<Value, TransportError> {
        let request = self.get_request(method, query);
        let call = Call {
            limit: SLACK_REQUEST_TIMEOUT,
            max_bytes,
            ..Call::now(method)
        };
        let sent = self.pauses.send(call, || request.try_clone()).await;
        sent.map_err(|failed| match failed {
            Failed::Paused => TransportError::Service {
                code: "ratelimited".into(),
            },
            Failed::Refused { .. } | Failed::Unclear(_) | Failed::Stopped => failed.into(),
        })
    }
}

fn reaction_body(channel: &str, timestamp: &str, name: &str) -> Value {
    json!({ "channel": channel, "timestamp": timestamp, "name": name })
}

fn answer_blocks(
    text: &str,
    footer: Option<&crate::progress::Footer>,
    tables: Tables,
    marker: impl FnOnce() -> Result<String, TransportError>,
) -> Result<Value, TransportError> {
    let mut blocks = if text.is_empty() && footer.is_some() {
        Vec::new()
    } else {
        match tables {
            Tables::Wrapped => wrapped_blocks(text),
            Tables::Markdown => vec![markdown_block(text)],
        }
    };
    if let Some(footer) = footer {
        let uuid = marker()?;
        let id = match footer {
            crate::progress::Footer::Standard(_) => format!("{FOOTER_MARKER}{uuid}"),
            crate::progress::Footer::Custom(_) => format!("{FOOTER_MARKER}v2:{uuid}:1/1"),
        };
        blocks.push(json!({"type": "context", "block_id": id, "elements": [
            {"type": "plain_text", "text": format!("{FOOTER_CHEVRON}{}", footer.line())}
        ]}));
    }
    Ok(Value::Array(blocks))
}

fn wrapped_blocks(text: &str) -> Vec<Value> {
    let mut blocks = Vec::new();
    let mut from = 0;
    for table in Table::scan(text).iter().filter(|table| table.fits) {
        let before = &text[from..table.start()];
        if !before.trim().is_empty() {
            blocks.push(markdown_block(before));
        }
        blocks.push(table.block(text));
        from = table.end;
    }
    let rest = &text[from..];
    if blocks.is_empty() || !rest.trim().is_empty() {
        blocks.push(markdown_block(rest));
    }
    blocks
}

const FOOTER_CHEVRON: &str = "\u{203a} ";
const FOOTER_MARKER: &str = "dekopon-footer:";

pub(crate) fn fits_trailer(line: &str) -> bool {
    const MAX_BYTES: usize = 1024;
    line.len() + FOOTER_CHEVRON.len() <= MAX_BYTES
}

fn footer_uuid() -> Result<String, TransportError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(TransportError::Entropy)?;
    bytes[6] = bytes[6] & 0x0f | 0x40;
    bytes[8] = bytes[8] & 0x3f | 0x80;
    let mut id = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        id.push_str(&format!("{byte:02x}"));
    }
    Ok(id)
}

#[cfg(test)]
fn marked_footer(blocks: &Value) -> Option<&str> {
    let block = blocks.as_array()?.last()?;
    let id = block["block_id"].as_str()?.strip_prefix(FOOTER_MARKER)?;
    let [element] = block["elements"].as_array()?.as_slice() else {
        return None;
    };
    let text = element["text"].as_str()?;
    (block["type"] == "context"
        && element["type"] == "plain_text"
        && is_uuid_v4(id)
        && text
            .strip_prefix(FOOTER_CHEVRON)
            .is_some_and(is_footer_line))
    .then_some(text)
}

#[cfg(test)]
fn is_uuid_v4(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            14 => byte == b'4',
            19 => matches!(byte.to_ascii_lowercase(), b'8' | b'9' | b'a' | b'b'),
            _ => byte.is_ascii_hexdigit(),
        })
}

#[cfg(test)]
fn is_footer_line(line: &str) -> bool {
    fn canonical<N: std::str::FromStr + ToString>(value: &str) -> Option<N> {
        let number = value.parse::<N>().ok()?;
        (number.to_string() == value).then_some(number)
    }
    let mut fields = line.rsplitn(3, " \u{b7} ");
    let (Some(elapsed), Some(steps), Some(models)) = (fields.next(), fields.next(), fields.next())
    else {
        return false;
    };
    let steps = match (steps.strip_suffix(" steps"), steps.strip_suffix(" step")) {
        (Some(count), _) => canonical::<u32>(count).is_some_and(|count| count != 1),
        (None, Some(count)) => canonical::<u32>(count) == Some(1),
        (None, None) => false,
    };
    !models.is_empty()
        && steps
        && elapsed
            .strip_suffix(" s")
            .and_then(canonical::<u64>)
            .is_some()
}

fn markdown_block(text: &str) -> Value {
    json!({ "type": "markdown", "text": escape_bare_markers(text) })
}

fn escape_bare_markers(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    let mut from = 0;
    for at in marker_escapes(text) {
        escaped.push_str(&text[from..at]);
        escaped.push('\\');
        from = at;
    }
    escaped.push_str(&text[from..]);
    escaped
}

fn marker_escapes(text: &str) -> Vec<usize> {
    let mut escapes = Vec::new();
    let mut fence: Option<(char, usize)> = None;
    let mut offset = 0;
    for line in text.split('\n') {
        let start = offset;
        offset += line.len() + 1;
        let body = line.trim_start_matches(' ');
        let indent = line.len() - body.len();
        let run = fence_run(body);
        if let Some((mark, len)) = fence {
            if indent <= 3
                && run.is_some_and(|(closing, count)| {
                    closing == mark && count >= len && body[count..].trim().is_empty()
                })
            {
                fence = None;
            }
        } else if indent <= 3 && run.is_some() {
            fence = run;
        } else if indent <= 3
            && let Some(marker) = bare_marker(body)
        {
            escapes.push(start + indent + marker);
        }
    }
    escapes
}

fn fence_run(line: &str) -> Option<(char, usize)> {
    let mark = line.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let count = line.chars().take_while(|&c| c == mark).count();
    (count >= 3).then_some((mark, count))
}

fn bare_marker(line: &str) -> Option<usize> {
    let line = line.trim_end();
    if matches!(
        line,
        "#" | "##" | "###" | "####" | "#####" | "######" | "-" | "+" | "*" | ">"
    ) {
        return Some(0);
    }
    let digits = line.bytes().take_while(u8::is_ascii_digit).count();
    ((1..=9).contains(&digits) && matches!(&line[digits..], "." | ")")).then_some(digits)
}

struct Tracked<T> {
    entries: VecDeque<(String, T)>,
    capacity: usize,
}

impl<T> Tracked<T> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn get(&self, key: &str) -> Option<&T> {
        self.entries
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, value)| value)
    }

    fn insert(&mut self, key: String, value: T) {
        self.entries.retain(|(candidate, _)| candidate != &key);
        self.entries.push_back((key, value));
        while self.entries.len() > self.capacity {
            self.entries.pop_front();
        }
    }

    fn take(&mut self, key: &str) -> Option<T> {
        let index = self
            .entries
            .iter()
            .position(|(candidate, _)| candidate == key)?;
        self.entries.remove(index).map(|(_, value)| value)
    }
}

fn permanent_agent_error(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Service { code }
            if matches!(
                code.as_str(),
                "feature_disabled"
                    | "missing_scope"
                    | "not_allowed_token_type"
                    | "method_deprecated"
                    | "deprecated_endpoint"
            )
    )
}

enum PermanentReactionError {
    MissingScope,
    NotAllowedTokenType,
}

impl PermanentReactionError {
    fn classify(error: &TransportError) -> Option<Self> {
        match error {
            TransportError::Service { code } => match code.as_str() {
                "missing_scope" => Some(Self::MissingScope),
                "not_allowed_token_type" => Some(Self::NotAllowedTokenType),
                _ => None,
            },
            TransportError::AssetType { .. }
            | TransportError::MediaSend(_)
            | TransportError::AssetTooLarge { .. }
            | TransportError::AssetRefused { .. }
            | TransportError::Attachment(_)
            | TransportError::AttachmentTask { .. }
            | TransportError::MissingCredential { .. }
            | TransportError::EmptyCredential { .. }
            | TransportError::NonUtf8Credential { .. }
            | TransportError::Request(_)
            | TransportError::DisallowedIntents
            | TransportError::Response
            | TransportError::MalformedResponse(_)
            | TransportError::ReplyRefused { .. }
            | TransportError::SessionStartLimit { .. }
            | TransportError::RestCooldown
            | TransportError::ProgressCooldown
            | TransportError::MediaUpload(_)
            | TransportError::ConnectTimeout
            | TransportError::RecoveryExhausted { .. }
            | TransportError::IdentityChanged
            | TransportError::Closed
            | TransportError::Io(_)
            | TransportError::InsecureSocket { .. }
            | TransportError::Subject(_)
            | TransportError::AnswerStopped
            | TransportError::Unclear(_)
            | TransportError::Misaddressed
            | TransportError::Entropy(_) => None,
        }
    }

    fn category(&self) -> &'static str {
        match self {
            Self::MissingScope => "missing_scope",
            Self::NotAllowedTokenType => "not_allowed_token_type",
        }
    }
}

struct SlackThreadOwnership {
    owned: Mutex<OwnedThreads>,
}

impl SlackThreadOwnership {
    fn new(capacity: usize) -> Self {
        Self {
            owned: Mutex::new("slack.owned", OwnedThreads::new(capacity)),
        }
    }

    fn owns(&self, claim: &ThreadClaim) -> bool {
        let key = SlackThreadKey::from_claim(claim);
        self.owned.lock().contains(&key)
    }
}

impl ThreadOwnership for SlackThreadOwnership {
    fn claim(&self, claim: ThreadClaim) {
        let key = SlackThreadKey::from_claim(&claim);
        self.owned.lock().claim(key);
    }

    fn revoke(&self, claim: &ThreadClaim) {
        let key = SlackThreadKey::from_claim(claim);
        self.owned.lock().revoke(&key);
    }

    fn release_thread(&self, claim: &ThreadClaim) {
        let key = SlackThreadKey::from_claim(claim);
        self.owned.lock().release_thread(&key);
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SlackThreadKey {
    team_id: String,
    channel_id: String,
    thread_ts: String,
    user_id: String,
}

impl SlackThreadKey {
    fn from_claim(claim: &ThreadClaim) -> Self {
        let ThreadClaim::Slack {
            team_id,
            channel_id,
            thread_ts,
            user_id,
        } = claim;
        Self {
            team_id: team_id.to_ascii_lowercase(),
            channel_id: channel_id.to_ascii_lowercase(),
            thread_ts: thread_ts.to_owned(),
            user_id: user_id.to_ascii_lowercase(),
        }
    }
}

struct OwnedThreads {
    order: VecDeque<SlackThreadKey>,
    owned: HashSet<SlackThreadKey>,
    capacity: usize,
}

impl OwnedThreads {
    fn new(capacity: usize) -> Self {
        Self {
            order: VecDeque::with_capacity(capacity),
            owned: HashSet::with_capacity(capacity),
            capacity,
        }
    }

    fn contains(&self, key: &SlackThreadKey) -> bool {
        self.owned.contains(key)
    }

    fn claim(&mut self, key: SlackThreadKey) {
        if self.owned.contains(&key) {
            self.order.retain(|candidate| candidate != &key);
        } else {
            self.owned.insert(key.clone());
        }
        self.order.push_back(key);
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.owned.remove(&evicted);
            }
        }
    }

    fn revoke(&mut self, key: &SlackThreadKey) {
        if self.owned.remove(key) {
            self.order.retain(|candidate| candidate != key);
        }
    }

    fn release_thread(&mut self, key: &SlackThreadKey) {
        let same_thread = |candidate: &SlackThreadKey| {
            candidate.team_id == key.team_id
                && candidate.channel_id == key.channel_id
                && candidate.thread_ts == key.thread_ts
        };
        self.owned.retain(|candidate| !same_thread(candidate));
        self.order.retain(|candidate| !same_thread(candidate));
    }
}

struct SlackProjection {
    before_preview: Option<String>,
    text: String,
    control: String,
    assets: Vec<PendingAsset>,
    asset_overflow: bool,
}

enum LateEvent {
    Unrelated,
    Held,
    Forward(Box<InboundMessage>),
}

struct LateForward {
    user: String,
    files: usize,
    subject: AttestedSubject,
    conversation: Conversation,
    reply: ReplyTarget,
    liveness: Option<LivenessTarget>,
    addressed: Option<bool>,
    mentions_only_others: bool,
    thread_continuation: Option<ThreadContinuation>,
}

impl LateForward {
    fn of(user: &str, message: &InboundMessage) -> Self {
        Self {
            user: user.to_owned(),
            files: message.assets.len(),
            subject: message.subject.clone(),
            conversation: message.conversation.clone(),
            reply: message.reply.clone(),
            liveness: message.liveness.clone(),
            addressed: message.addressed,
            mentions_only_others: message.mentions_only_others,
            thread_continuation: message.thread_continuation.clone(),
        }
    }
}

fn project_message(message: &Value, raw: &str) -> SlackProjection {
    let mut text = with_image_lines(decode_slack_text(raw), message);
    let mut control = raw.to_owned();
    let mut assets = pending_assets(&message["files"]);
    let mut file_count = message["files"].as_array().map_or(0, Vec::len);
    let before_preview = forward_attachment(message).map(|forward| {
        let authored = bound_inbound(&text);
        file_count += quote_forward(forward, &mut text, &mut control, &mut assets);
        authored
    });
    SlackProjection {
        before_preview,
        text: bound_inbound(&text),
        control: bound_inbound(&control),
        assets,
        asset_overflow: file_count > MAX_ATTACHMENTS,
    }
}

fn forward_attachment(message: &Value) -> Option<&Value> {
    message["attachments"].as_array().and_then(|attachments| {
        attachments.iter().find(|attachment| {
            attachment["is_msg_unfurl"] == true
                && (attachment["is_share"] == true
                    || attachment["is_share"].is_null() && quotes_a_message(attachment))
        })
    })
}

const FORWARD_OPENING: &str = "\n[quoted Slack forward";

impl SlackRoomText {
    pub(crate) fn preview_visible(&self, prompt: &str) -> bool {
        match self {
            Self::Authored(_) => false,
            Self::WithPreview(authored) => prompt.contains(&format!("{authored}{FORWARD_OPENING}")),
        }
    }
}

fn quote_forward(
    forward: &Value,
    text: &mut String,
    control: &mut String,
    assets: &mut Vec<PendingAsset>,
) -> usize {
    let label = |value: Option<&str>| {
        value.filter(|value| !value.is_empty()).map_or_else(
            || "unavailable".to_owned(),
            |value| json!(value).to_string(),
        )
    };
    let author = label(forward["author_id"].as_str());
    let channel = label(forward["channel_id"].as_str());
    let time = label(forward["ts"].as_str().filter(|ts| canonical_timestamp(ts)));
    let raw_quoted = forward["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty());
    let quoted = raw_quoted.map(decode_slack_text).or_else(|| {
        Some(forward_blocks(&forward["blocks"])).filter(|text| !text.trim().is_empty())
    });
    let nested_files = forward["files"].as_array();
    let remaining = MAX_ATTACHMENTS.saturating_sub(assets.len());
    let forwarded = pending_assets(&forward["files"]);
    assets.extend(forwarded.into_iter().take(remaining));
    let opening =
        format!("{FORWARD_OPENING} — author: {author}; channel: {channel}; time: {time}]");
    text.push_str(&opening);
    control.push_str(&opening);
    match quoted {
        Some(quoted) => {
            text.push('\n');
            text.push_str(&quoted);
            control.push('\n');
            control.push_str(raw_quoted.unwrap_or(&quoted));
        }
        None if nested_files.is_none_or(Vec::is_empty) => {
            text.push_str("\n[forwarded content unavailable]");
            control.push_str("\n[forwarded content unavailable]");
        }
        None => {}
    }
    text.push_str("\n[/quoted Slack forward]");
    control.push_str("\n[/quoted Slack forward]");
    nested_files.map_or(0, Vec::len)
}

fn record_attachment_shape(event: &Value, received: &Span) {
    let subtype = event["subtype"].as_str();
    let message = match subtype {
        Some("message_changed") => &event["message"],
        _ => event,
    };
    let attachments = message["attachments"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    if let Some(subtype) = subtype {
        // Slack's subtypes are short snake_case names; anything else is recorded as a category so
        // the span never carries peer text.
        let named = subtype.len() <= 32
            && subtype
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte == b'_');
        received.record(
            "slack.event.subtype",
            if named { subtype } else { "unrecognized" },
        );
    }
    received.record(
        "slack.attachments.count",
        u64::try_from(attachments.len()).unwrap_or(u64::MAX),
    );
    received.record(
        "slack.attachments.msg_unfurl",
        attachments
            .iter()
            .any(|attachment| attachment["is_msg_unfurl"] == true),
    );
    received.record(
        "slack.attachments.is_share_present",
        attachments
            .iter()
            .any(|attachment| attachment.get("is_share").is_some()),
    );
    received.record(
        "slack.attachments.quotes_message",
        attachments.iter().any(quotes_a_message),
    );
}

fn quotes_a_message(attachment: &Value) -> bool {
    let (Some(url), Some(channel), Some(ts)) = (
        attachment["from_url"].as_str(),
        attachment["channel_id"].as_str(),
        attachment["ts"]
            .as_str()
            .filter(|ts| canonical_timestamp(ts)),
    ) else {
        return false;
    };
    let Ok(url) = reqwest::Url::parse(url) else {
        return false;
    };
    let permalink = format!("p{}", ts.replace('.', ""));
    url.scheme() == "https"
        && attachment["author_id"]
            .as_str()
            .is_some_and(|author| !author.is_empty())
        && url
            .path_segments()
            .is_some_and(|segments| segments.eq(["archives", channel, permalink.as_str()]))
}

fn forward_blocks(blocks: &Value) -> String {
    let mut text = String::new();
    let Some(blocks) = blocks.as_array() else {
        return text;
    };
    for block in blocks {
        if block["type"] != "rich_text" {
            continue;
        }
        let Some(sections) = block["elements"].as_array() else {
            continue;
        };
        for section in sections {
            if section["type"] != "rich_text_section" {
                continue;
            }
            let Some(elements) = section["elements"].as_array() else {
                continue;
            };
            for element in elements {
                if element["type"] == "text"
                    && let Some(part) = element["text"].as_str()
                {
                    let room = MAX_INBOUND_TEXT_BYTES
                        .saturating_add(1)
                        .saturating_sub(text.len());
                    text.push_str(&part[..floor_boundary(part, room)]);
                    if text.len() > MAX_INBOUND_TEXT_BYTES {
                        return text;
                    }
                }
            }
        }
    }
    text
}

// Slack escapes only these three in message and attachment text; rich_text block elements arrive
// unescaped, so forward_blocks output is not decoded.
const SLACK_ENTITIES: [(&str, char); 3] = [("&amp;", '&'), ("&lt;", '<'), ("&gt;", '>')];

fn encode_slack_text(text: &str) -> String {
    SLACK_ENTITIES
        .iter()
        .fold(text.to_owned(), |text, (entity, character)| {
            text.replace(*character, entity)
        })
}

// Markup is located on the raw text so a decoded `<` or `>` can never open or close it.
fn decode_slack_text(raw: &str) -> String {
    let mut text = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(open) = rest.find('<') {
        let Some(close) = rest[open..].find('>').map(|close| open + close) else {
            break;
        };
        push_decoded(&mut text, &rest[..open]);
        let inner = &rest[open + 1..close];
        text.push('<');
        let (target, label) = inner
            .split_once('|')
            .map_or((inner, None), |(target, label)| (target, Some(label)));
        text.push_str(target);
        if let Some(label) = label {
            text.push('|');
            push_decoded(&mut text, label);
        }
        text.push('>');
        rest = &rest[close + 1..];
    }
    push_decoded(&mut text, rest);
    text
}

fn user_mentions(raw: &str) -> impl Iterator<Item = &str> {
    let mut rest = raw;
    std::iter::from_fn(move || {
        loop {
            let open = rest.find("<@")?;
            let close = rest[open..].find('>')? + open;
            let inner = &rest[open + 2..close];
            rest = &rest[close + 1..];
            let id = inner.split('|').next().unwrap_or_default();
            if !id.is_empty() {
                return Some(id);
            }
        }
    })
}

fn mentions_another_user(raw: &str, bot: Option<&str>) -> bool {
    let body = if let Some((body, mention)) = raw.trim_end().rsplit_once("*Sent using* <@")
        && body.ends_with(char::is_whitespace)
        && let Some(inner) = mention.strip_suffix('>')
        && !inner.contains(['<', '>'])
    {
        body
    } else {
        raw
    };
    user_mentions(body).any(|id| Some(id) != bot)
}

fn push_decoded(text: &mut String, literal: &str) {
    let mut rest = literal;
    while let Some(at) = rest.find('&') {
        text.push_str(&rest[..at]);
        let tail = &rest[at..];
        let (decoded, consumed) = SLACK_ENTITIES
            .iter()
            .find(|(entity, _)| tail.starts_with(entity))
            .map_or(('&', 1), |(entity, decoded)| (*decoded, entity.len()));
        text.push(decoded);
        rest = &tail[consumed..];
    }
    text.push_str(rest);
}

fn has_request_content(message: &Value) -> bool {
    has_typed_content(message) || image_lines(message).next().is_some()
}

fn has_typed_content(message: &Value) -> bool {
    !message["text"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .is_empty()
        || !pending_assets(&message["files"]).is_empty()
}

// Image blocks reach the model as text only: the URL is never fetched or registered as an asset,
// and the lines stay out of the control text so peer-chosen alt text cannot address or stop.
fn image_lines(message: &Value) -> impl Iterator<Item = String> + '_ {
    message["attachments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|attachment| {
            ["from_url", "original_url", "is_msg_unfurl", "is_share"]
                .iter()
                .all(|key| attachment[key].is_null())
        })
        .filter_map(|attachment| attachment["blocks"].as_array())
        .flatten()
        .filter(|block| block["type"] == "image")
        .filter_map(image_line)
        .take(MAX_IMAGE_BLOCKS)
}

fn image_line(block: &Value) -> Option<String> {
    let alt = block["alt_text"].as_str().map(|alt| {
        let mut kept = String::with_capacity(alt.len().min(MAX_IMAGE_ALT_BYTES));
        for character in alt.trim().chars().filter(|c| !c.is_control()) {
            if kept.len() + character.len_utf8() > MAX_IMAGE_ALT_BYTES {
                break;
            }
            kept.push(character);
        }
        kept.trim().to_owned()
    });
    let alt = alt.filter(|alt| !alt.is_empty());
    let url = block["image_url"]
        .as_str()
        .filter(|url| url.len() <= MAX_IMAGE_URL_BYTES)
        .and_then(|url| reqwest::Url::parse(url).ok())
        .filter(|url| url.scheme() == "https");
    match (alt, url) {
        (Some(alt), Some(url)) => Some(format!(
            "[Slack image — alt text: {}; url: {}]",
            json!(alt),
            json!(url.as_str())
        )),
        (Some(alt), None) => Some(format!("[Slack image — alt text: {}]", json!(alt))),
        (None, Some(url)) => Some(format!("[Slack image — url: {}]", json!(url.as_str()))),
        (None, None) => None,
    }
}

fn with_image_lines(mut text: String, message: &Value) -> String {
    for line in image_lines(message) {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&line);
    }
    text
}

fn pending_assets(files: &Value) -> Vec<PendingAsset> {
    let Some(files) = files.as_array() else {
        return Vec::new();
    };
    files
        .iter()
        .take(MAX_ATTACHMENTS)
        .map(|file| {
            let source = file["id"].as_str().filter(|id| !id.is_empty()).zip(
                file["url_private_download"]
                    .as_str()
                    .filter(|url| !url.is_empty())
                    .or_else(|| file["url_private"].as_str().filter(|url| !url.is_empty())),
            );
            let name = file["name"].as_str().unwrap_or(crate::asset::UNNAMED_FILE);
            let name = name[..floor_boundary(name, MAX_ATTACHMENT_NAME_BYTES)].to_owned();
            let mime = file["mimetype"].as_str().unwrap_or_default();
            let mime = if matches!(mime, "" | "application/octet-stream")
                && name.rsplit_once('.').is_some_and(|(_, ext)| {
                    ext.eq_ignore_ascii_case("heic") || ext.eq_ignore_ascii_case("heif")
                }) {
                "image/heic"
            } else {
                mime
            };
            PendingAsset {
                name,
                mime: mime.to_owned(),
                size: file["size"].as_u64(),
                source: source.map(|(file_id, url)| AssetSourceRef::Slack {
                    file_id: file_id.to_owned(),
                    url: url.to_owned(),
                }),
            }
        })
        .collect()
}

const SLACK_FILE_HOSTS: [&str; 2] = ["files.slack.com", "slack.com"];

impl AssetFetcher for SlackReplier {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::Slack { url, .. } = source else {
            return Box::pin(async { Err(TransportError::Response) });
        };
        let url = url.clone();
        Box::pin(async move {
            let mut response = self.get_file(&url).await?;
            if response.status().is_redirection() {
                let location = response
                    .headers()
                    .get("location")
                    .and_then(|value| value.to_str().ok())
                    .ok_or(TransportError::Response)?
                    .to_owned();
                drop(response);
                response = self.get_file(&location).await?;
            }
            if !response.status().is_success() {
                return Err(TransportError::Service {
                    code: dekopon_core::RemoteText::numbered(
                        "",
                        i64::from(response.status().as_u16()),
                    ),
                });
            }
            // Response size is sender-controlled and a chunked response need not declare a length
            // at all, so only the cutoff applied while reading each chunk actually bounds it.
            let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
            let mut body = asset_buffer(response.content_length(), limit);
            while let Some(chunk) = response.chunk().await? {
                let size = body.len().saturating_add(chunk.len()) as u64;
                if size > max_bytes {
                    response.too_large();
                    return Err(TransportError::AssetTooLarge {
                        size,
                        limit: max_bytes,
                    });
                }
                reserve_for_chunk(&mut body, chunk.len(), limit);
                body.extend_from_slice(&chunk);
            }
            response.accepted();
            Ok(body)
        })
    }
}

impl SlackReplier {
    async fn get_file(&self, url: &str) -> Result<request::Answer, TransportError> {
        if !is_slack_file_url(url, &self.endpoint) {
            return Err(TransportError::Response);
        }
        let request = self.http.get(url).header(
            "authorization",
            format!("Bearer {}", self.bot_token.expose()),
        );
        request::send("file.download", SLACK_REQUEST_TIMEOUT, request)
            .await
            .map_err(super::request_failed)
    }
}

pub(crate) fn is_slack_file_url(url: &str, endpoint: &str) -> bool {
    let (Ok(url), Ok(endpoint)) = (reqwest::Url::parse(url), reqwest::Url::parse(endpoint)) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    if endpoint.as_str().trim_end_matches('/') == SLACK_ENDPOINT {
        let host = url.host_str().unwrap_or_default();
        return url.scheme() == "https"
            && url.port().is_none()
            && SLACK_FILE_HOSTS
                .iter()
                .any(|allowed| host == *allowed || host.ends_with(&format!(".{allowed}")));
    }
    url.scheme() == "http"
        && url.origin() == endpoint.origin()
        && matches!(
            url.host_str().map(str::to_ascii_lowercase).as_deref(),
            Some("localhost" | "127.0.0.1" | "::1")
        )
}

pub(crate) fn is_slack_upload_url(url: &str, endpoint: &str) -> bool {
    let (Ok(url), Ok(endpoint)) = (reqwest::Url::parse(url), reqwest::Url::parse(endpoint)) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    if endpoint.as_str().trim_end_matches('/') == SLACK_ENDPOINT {
        let host = url.host_str().unwrap_or_default();
        return url.scheme() == "https"
            && (host == "files.slack.com" || host.ends_with(".files.slack.com"));
    }
    url.scheme() == "http"
        && url.origin() == endpoint.origin()
        && matches!(
            url.host_str().map(str::to_ascii_lowercase).as_deref(),
            Some("localhost" | "127.0.0.1" | "::1")
        )
}

async fn post_form(
    pauses: &Pauses,
    http: &reqwest::Client,
    endpoint: &str,
    method: &str,
    token: &str,
) -> Result<Value, TransportError> {
    let request = http
        .post(format!("{endpoint}/api/{method}"))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Vec::new());
    let call = Call {
        limit: SLACK_REQUEST_TIMEOUT,
        ..Call::now(method)
    };
    Ok(pauses.send(call, || request.try_clone()).await?)
}

fn move_marker(row: &Value) -> Option<MoveMarker> {
    if row["subtype"] != "mpdm_move" {
        return None;
    }
    let moved = &row["mpdm_move"];
    Some(MoveMarker {
        at: row["ts"]
            .as_str()
            .filter(|ts| canonical_timestamp(ts))?
            .to_owned(),
        actor: moved["actor_id_enc"].as_str()?.to_owned(),
        history: if moved["move_type"] == "all_history" {
            MoveHistory::All
        } else {
            MoveHistory::Partial
        },
        existing: member_set(&moved["existing_member_ids"])?,
        new: member_set(&moved["new_member_ids"])?,
    })
}

fn member_set(ids: &Value) -> Option<Vec<String>> {
    let mut ids = ids
        .as_array()?
        .iter()
        .map(|id| id.as_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()?;
    ids.sort_unstable();
    ids.dedup();
    Some(ids)
}

fn moved_row(row: &Value) -> Option<&str> {
    row["ts"]
        .as_str()
        .filter(|ts| canonical_timestamp(ts) && row["subtype"] != "mpdm_move")
}

// Answers Slack documents as temporary; any other error code is Slack's final word.
fn may_pass(code: &str) -> bool {
    code.starts_with("http-5")
        || matches!(
            code,
            "http-429"
                | "ratelimited"
                | "internal_error"
                | "fatal_error"
                | "service_unavailable"
                | "request_timeout"
        )
}

async fn timed<T>(
    deadline: tokio::time::Instant,
    request: impl std::future::Future<Output = Result<T, TransportError>>,
) -> Result<Option<T>, TransportError> {
    match super::deadline::by(deadline, request).await {
        Ok(answered) => answered.map(Some),
        Err(_elapsed) => Ok(None),
    }
}

fn listed(
    page: Result<Option<Option<Value>>, TransportError>,
) -> Result<Result<Value, String>, TransportError> {
    match page {
        Ok(Some(Some(page))) => Ok(Ok(page)),
        Ok(Some(None)) => Ok(Err("pages".to_owned())),
        Ok(None) => Ok(Err("deadline".to_owned())),
        Err(TransportError::Service { code }) if !may_pass(&code) => {
            Ok(Err(code.logged().into_owned()))
        }
        Err(error) => Err(error),
    }
}

pub(super) fn slack_timestamp(at: SystemTime) -> String {
    let since = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}.{:06}", since.as_secs(), since.subsec_micros())
}

pub(super) fn slack_instant(ts: &str) -> Option<SystemTime> {
    if !canonical_timestamp(ts) {
        return None;
    }
    let (seconds, micros) = ts.split_once('.')?;
    let since_epoch = Duration::new(
        seconds.parse().ok()?,
        micros.parse::<u32>().ok()?.checked_mul(1_000)?,
    );
    SystemTime::UNIX_EPOCH.checked_add(since_epoch)
}

fn arrival(ts: &str, received: tokio::time::Instant) -> Option<Arrival> {
    let (seconds, micros) = ts.split_once('.').filter(|_| canonical_timestamp(ts))?;
    let sent = Duration::from_secs(seconds.parse().ok()?)
        .checked_add(Duration::from_micros(micros.parse().ok()?))?;
    Arrival::new(sent, received)
}

pub(crate) fn canonical_timestamp(value: &str) -> bool {
    value.split_once('.').is_some_and(|(seconds, fraction)| {
        seconds.len() == 10
            && fraction.len() == 6
            && !seconds.starts_with('0')
            && seconds.bytes().all(|byte| byte.is_ascii_digit())
            && fraction.bytes().all(|byte| byte.is_ascii_digit())
    })
}

/// Error codes Slack documents for the methods this driver calls. A logged cause keeps one of
/// these, and only the length of any other `error`, which could be text Slack echoed back.
const SLACK_ERRORS: &[&str] = &[
    "access_denied",
    "account_inactive",
    "already_reacted",
    "as_user_not_supported",
    "block_mismatch",
    "cannot_reply_to_message",
    "cant_broadcast_message",
    "cant_delete_message",
    "cant_update_message",
    "channel_not_found",
    "channel_type_not_supported",
    "deprecated_endpoint",
    "edit_window_closed",
    "ekm_access_denied",
    "enterprise_is_restricted",
    "external_channel_migrating",
    "fatal_error",
    "feature_disabled",
    "file_deleted",
    "file_is_deleted",
    "file_not_found",
    "internal_error",
    "invalid_arg_name",
    "invalid_arguments",
    "invalid_auth",
    "invalid_blocks",
    "invalid_blocks_format",
    "invalid_charset",
    "invalid_cursor",
    "invalid_form_data",
    "invalid_post_type",
    "invalid_thread_ts",
    "is_archived",
    "is_inactive",
    "message_limit_exceeded",
    "message_not_found",
    "message_not_in_streaming_state",
    "message_not_owned_by_app",
    "method_deprecated",
    "missing_post_type",
    "missing_recipient_team_id",
    "missing_recipient_user_id",
    "missing_scope",
    "msg_blocks_too_long",
    "msg_too_long",
    "no_dual_broadcast_content_update",
    "no_permission",
    "no_reaction",
    "no_text",
    "not_allowed_token_type",
    "not_authed",
    "not_in_channel",
    "org_login_required",
    "posting_to_general_channel_denied",
    "ratelimited",
    "request_timeout",
    "restricted_action",
    "restricted_action_non_threadable_channel",
    "restricted_action_read_only_channel",
    "restricted_action_thread_only_channel",
    "service_unavailable",
    stream::STOPPED_BY_USER,
    "streaming_mode_mismatch",
    "streaming_state_conflict",
    "team_access_not_granted",
    "team_added_to_org",
    "thread_not_found",
    "token_expired",
    "token_revoked",
    "too_many_attachments",
    "too_many_reactions",
    "two_factor_setup_required",
    "unknown_method",
    "update_failed",
    "user_not_found",
];

fn slack_error(body: &Value) -> dekopon_core::RemoteText {
    let Some(code) = body["error"].as_str() else {
        return "unknown".into();
    };
    SLACK_ERRORS
        .iter()
        .find(|known| **known == code)
        .map_or_else(
            || code.chars().take(64).collect::<String>().into(),
            |known| (*known).into(),
        )
}

#[cfg(test)]
mod driver_tests {
    use crate::transport::receipt::Receipt;
    use parking_lot::Mutex;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        },
        time::{Duration, UNIX_EPOCH},
    };

    use dekopon_agent::{CancelVia, attachment::GeneratedImage};
    use dekopon_broker_protocol::ChatTransportKind;
    use dekopon_core::Redacted;
    use dekopon_process::CancelSignal;
    use dekopon_test_support::CaptureLayer;
    use serde_json::{Value, json};
    use tracing::{Instrument as _, Span};
    use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

    use super::{
        Attempt, CANCEL_ACTION_ID, Conversation, ConversationKind, DEDUP_CAPACITY,
        HISTORY_PAGE_LIMIT, MAX_ATTACHMENTS, MAX_IMAGE_ALT_BYTES, MAX_IMAGE_BLOCKS,
        MAX_IMAGE_URL_BYTES, MAX_INBOUND_TEXT_BYTES, MAX_TRACKED_REACTIONS, PROGRESS_MAX_CHARS,
        SLACK_REQUEST_TIMEOUT, Sent, SlackReplier, SlackTransport, ThreadClaim,
        ThreadOwnership as _, Tracked, decode_slack_text, floor_boundary, project_message,
    };
    use crate::{
        config::{SlackExperience, TemplateOverrides},
        progress::{Delivery, ProgressDetail, ProgressText, Templates},
        transport::{
            AckToken, CancelButton, CancelPress, ChatDriver, ChatHistory as _, InboundReaction,
            LivenessTarget, MessageRef, MoveHistory, MoveLookup, MoveMarker, NativeStatus,
            OutboundReply, ProgressMessage, ReplyTarget, Status, StatusText, SteerAck,
            TransportError, TransportEvent, credential_client, receive_span,
        },
    };

    const TEAM: &str = "T0123ABC";
    const CHANNEL: &str = "C0123ABC";
    const DIRECT_CHANNEL: &str = "D0123ABC";
    const GROUP_CHANNEL: &str = "G0123ABC";
    const USER: &str = "U9XYZ";
    const BOT_USER: &str = "UBOT123";
    const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
    const CONVERSATION: &str = "c0123abc:1700000000.000001";
    const INBOUND_TS: &str = "1700000000.000001";
    const POSTED_TS: &str = "1700000000.000100";
    const STREAM_TS: &str = "1700000000.000200";
    const UNREACHABLE: &str = "http://127.0.0.1:1";

    fn target() -> LivenessTarget {
        LivenessTarget::Slack {
            channel_id: CHANNEL.to_owned(),
            thread_ts: INBOUND_TS.to_owned(),
            message_ts: INBOUND_TS.to_owned(),
            initiator_user_id: USER.to_owned(),
            initiator_team_id: TEAM.to_owned(),
            conversation_id: CONVERSATION.to_owned(),
        }
    }

    fn progress_message() -> MessageRef {
        MessageRef {
            target: target(),
            id: POSTED_TS.to_owned(),
        }
    }

    fn replier(endpoint: &str, experience: SlackExperience) -> SlackReplier {
        replier_with(endpoint, experience)
    }

    fn replier_with(endpoint: &str, experience: SlackExperience) -> SlackReplier {
        SlackReplier {
            marks: Arc::new(super::marks::Marks::new(
                super::marks::Service::Slack,
                "slack",
            )),
            name: "scientist-slack".to_owned(),
            endpoint: endpoint.to_owned(),
            bot_token: Redacted::new("xoxb-test-bot-token".to_owned()),
            http: credential_client(SLACK_REQUEST_TIMEOUT)
                .build()
                .expect("credential client builds"),
            experience,
            agent_status_available: AtomicBool::new(true),
            assistant_status_available: AtomicBool::new(true),
            reaction_available: AtomicBool::new(true),
            questions: dekopon_concurrency::Mutex::new(
                "slack.questions",
                Tracked::new(DEDUP_CAPACITY),
            ),
            questions_asked: AtomicU64::new(0),
            cards_drawn: AtomicU64::new(0),
            added_reactions: Arc::new(dekopon_concurrency::Mutex::new(
                "slack.added_reactions",
                Tracked::new(MAX_TRACKED_REACTIONS),
            )),
            working_threads: Arc::new(dekopon_concurrency::Mutex::new(
                "slack.working_threads",
                Tracked::new(DEDUP_CAPACITY),
            )),
            answers: dekopon_concurrency::Mutex::new("slack.answers", Tracked::new(DEDUP_CAPACITY)),
            posted: dekopon_concurrency::Mutex::new("slack.posted", Tracked::new(DEDUP_CAPACITY)),
            pauses: Arc::new(super::Pauses::new()),
            removals: super::Removals::new(),
            working_cards: super::WorkingCards::default(),
            reader_stops: super::Queue::refusing("slack.reader_stops", 1).0,
        }
    }

    fn transport(endpoint: &str, experience: SlackExperience) -> SlackTransport {
        SlackTransport::new(
            "scientist-slack".to_owned(),
            endpoint.to_owned(),
            "xapp-test-app-token".to_owned(),
            "xoxb-test-bot-token".to_owned(),
            experience,
        )
        .expect("slack transport builds")
    }

    fn rendered() -> (ProgressText, ProgressText) {
        let (templates, problems) = Templates::resolve(&TemplateOverrides::default());
        assert!(
            problems.is_empty(),
            "the sentences this daemon ships render: {problems:?}"
        );
        (
            templates.working(ProgressDetail::Plain, &Default::default()),
            templates.keep_alive(ProgressDetail::Plain, &Default::default()),
        )
    }

    fn png() -> GeneratedImage {
        GeneratedImage::from_png(vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a])
            .expect("a PNG signature is a PNG")
    }

    fn accepting(path: &str, body: &Value) -> (u16, Value) {
        if let Some(code) = crate::tests::slack_size_error(path.trim_start_matches("/api/"), body) {
            return (200, json!({"ok": false, "error": code}));
        }
        if let Some(channel) = path.strip_prefix("/api/conversations.info?channel=") {
            return (
                200,
                json!({ "ok": true, "channel": {
                    "id": channel,
                    "is_im": channel.starts_with('D'),
                    "is_mpim": channel.starts_with('G'),
                    "is_channel": channel.starts_with('C'),
                    "is_group": false,
                }}),
            );
        }
        match path {
            "/api/chat.postMessage" => (
                200,
                json!({ "ok": true, "channel": body["channel"], "ts": POSTED_TS }),
            ),
            _ => (200, json!({ "ok": true })),
        }
    }

    struct SlackMock {
        base: String,
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }

    impl SlackMock {
        fn calls(&self) -> Vec<(String, Value)> {
            self.calls.lock().clone()
        }

        fn body(&self, path: &str) -> Value {
            let mut matching = self
                .calls()
                .into_iter()
                .filter(|(candidate, _)| candidate == path);
            let call = matching
                .next()
                .unwrap_or_else(|| panic!("{path} was called"));
            assert!(matching.next().is_none(), "{path} was called once");
            call.1
        }
    }

    fn spawn_slack_mock<H>(handler: H) -> SlackMock
    where
        H: Fn(&str, &Value) -> (u16, Value) + Send + Sync + 'static,
    {
        serve_slack_mock(
            std::net::TcpListener::bind("127.0.0.1:0").expect("mock endpoint binds"),
            handler,
        )
    }

    // Neither answers: a status of 0 closes the connection after reading the request, and 1 holds it.
    #[allow(
        clippy::let_underscore_must_use,
        reason = "a mock that cannot finish writing its canned response leaves the call under test \
                  without one, which is what the calling test already asserts on"
    )]
    fn serve_slack_mock<H>(listener: std::net::TcpListener, handler: H) -> SlackMock
    where
        H: Fn(&str, &Value) -> (u16, Value) + Send + Sync + 'static,
    {
        let address = listener.local_addr().expect("mock endpoint address");
        listener
            .set_nonblocking(true)
            .expect("mock endpoint is pollable");
        let listener = tokio::net::TcpListener::from_std(listener).expect("mock endpoint adopts");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        tokio::spawn(async move {
            let handler = Arc::new(handler);
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let handler = Arc::clone(&handler);
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let Some((path, body)) = read_request(&mut stream).await else {
                        return;
                    };
                    let body = if body.is_empty() {
                        Value::Null
                    } else if path == "/api/files.getUploadURLExternal" || path == "/upload" {
                        Value::String(body)
                    } else {
                        serde_json::from_str::<Value>(&body)
                            .expect("every call with a body carries a JSON one")
                    };
                    recorded.lock().push((path.clone(), body.clone()));
                    let (status, response) = handler(&path, &body);
                    if status == 0 {
                        return;
                    }
                    if status == 1 {
                        std::future::pending::<()>().await;
                    }
                    let payload = serde_json::to_vec(&response).expect("mock response serializes");
                    let mut head = format!(
                        "HTTP/1.1 {status} {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n",
                        if status == 429 {
                            "Too Many Requests"
                        } else {
                            "OK"
                        },
                        payload.len()
                    );
                    if status == 429 {
                        head.push_str("retry-after: 1\r\n");
                    }
                    head.push_str("\r\n");
                    use tokio::io::AsyncWriteExt as _;
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&payload).await;
                    let _ = stream.flush().await;
                });
            }
        });
        SlackMock {
            base: format!("http://{address}"),
            calls,
        }
    }

    async fn read_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String)> {
        use tokio::io::AsyncReadExt as _;
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 1024];
        let head_end = loop {
            if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break index;
            }
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8(buffer[..head_end].to_vec()).ok()?;
        let path = head.lines().next()?.split(' ').nth(1)?.to_owned();
        let mut length = 0_usize;
        for line in head.lines().skip(1) {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().ok()?;
            }
        }
        let mut body = buffer[head_end + 4..].to_vec();
        while body.len() < length {
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        Some((path, String::from_utf8_lossy(&body).into_owned()))
    }

    #[tokio::test]
    async fn the_agent_experience_owns_stop_while_the_classic_one_is_given_a_button() {
        let agent = replier(UNREACHABLE, SlackExperience::Agent);
        assert!(ChatDriver::status(&agent).is_some());
        assert!(ChatDriver::reaction(&agent).is_some());
        assert!(ChatDriver::reaction(&replier(UNREACHABLE, SlackExperience::Classic)).is_some());
        assert!(
            ChatDriver::cancel_button(&agent).is_none(),
            "Slack renders its own Stop control beside an Agent session"
        );
        assert!(
            ChatDriver::typing(&agent).is_none(),
            "the modern Slack platform has no typing indicator"
        );

        let classic = replier(UNREACHABLE, SlackExperience::Classic);
        assert!(ChatDriver::status(&classic).is_none());
        assert!(ChatDriver::reaction(&classic).is_some());
        assert!(ChatDriver::cancel_button(&classic).is_some());
        assert!(ChatDriver::progress(&classic).is_some());
        assert!(ChatDriver::stream(&classic).is_none());
        let limits = ProgressMessage::limits(&classic);
        assert_eq!(
            limits.max_chars, 4_000,
            "Slack's own ceiling on one message"
        );
        assert_eq!(
            limits.min_edit_interval,
            std::time::Duration::from_secs(3),
            "Slack's documented floor between two edits"
        );
    }

    #[tokio::test]
    async fn assistant_status_uses_the_thread_line_and_clears_with_an_empty_status() {
        let mock = spawn_slack_mock(|_, _| (200, json!({"ok": true, "future": {"field": 1}})));
        let replier = replier(&mock.base, SlackExperience::Agent);
        let status = ChatDriver::status_text(&replier).unwrap();
        assert_eq!(status.min_interval(), std::time::Duration::from_secs(3));
        status.show(&target(), &rendered().0).await.unwrap();
        status.clear(&target()).await.unwrap();
        let calls = mock.calls();
        assert_eq!(
            calls,
            vec![
                (
                    "/api/assistant.threads.setStatus".to_owned(),
                    json!({"channel_id": CHANNEL, "thread_ts": INBOUND_TS, "status": "Working on it…"})
                ),
                (
                    "/api/assistant.threads.setStatus".to_owned(),
                    json!({"channel_id": CHANNEL, "thread_ts": INBOUND_TS, "status": ""})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn missing_assistant_scope_disables_only_the_agent_status_text_surface() {
        let mock = spawn_slack_mock(|_, _| (200, json!({"ok": false, "error": "missing_scope"})));
        let classic = replier(&mock.base, SlackExperience::Classic);
        assert!(ChatDriver::status_text(&classic).is_none());
        let agent = replier(&mock.base, SlackExperience::Agent);
        assert!(
            matches!(StatusText::show(&agent, &target(), &rendered().0).await,
            Err(TransportError::Service { code }) if code == "missing_scope")
        );
        assert!(ChatDriver::status_text(&agent).is_none());
        assert!(ChatDriver::status(&agent).is_some());
        assert!(matches!(StatusText::clear(&agent, &target()).await,
            Err(TransportError::Service { code }) if code == "feature_disabled"));
        assert_eq!(mock.calls().len(), 1);
    }

    #[tokio::test]
    async fn the_agent_status_names_the_person_waiting_and_is_cleared_when_the_session_ends() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Agent);

        NativeStatus::set(&replier, &target(), Status::Working)
            .await
            .expect("Slack accepts the working status");
        NativeStatus::set(&replier, &target(), Status::Idle)
            .await
            .expect("Slack accepts the idle status");

        let calls = mock.calls();
        assert!(
            calls
                .iter()
                .all(|(path, _)| path == "/api/agents.sessions.setStatus"),
            "{calls:?}"
        );
        assert_eq!(
            calls[0].1,
            json!({
                "channel_id": CHANNEL,
                "thread_ts": INBOUND_TS,
                "status": "processing",
                "initiator_user_id": USER,
            })
        );
        assert_eq!(
            calls[1].1,
            json!({ "channel_id": CHANNEL, "thread_ts": INBOUND_TS, "status": "active" }),
            "clearing the status is about the session, not about who asked for it"
        );
    }

    #[tokio::test]
    async fn an_installation_without_agent_sessions_degrades_to_the_configured_reaction() {
        let mock = spawn_slack_mock(|path, _| {
            if path.ends_with("setStatus") {
                (200, json!({ "ok": false, "error": "feature_disabled" }))
            } else {
                (200, json!({ "ok": true }))
            }
        });
        let replier = replier(&mock.base, SlackExperience::Agent);
        assert!(
            ChatDriver::status(&replier).is_some(),
            "an Agent installation is asked for its own status first"
        );
        assert!(
            ChatDriver::reaction(&replier).is_some(),
            "selection belongs to the policy"
        );

        let error = NativeStatus::set(&replier, &target(), Status::Working)
            .await
            .expect_err("Slack refuses the status");

        assert!(
            matches!(&error, TransportError::Service { code } if code == "feature_disabled"),
            "{error:?}"
        );
        assert!(
            ChatDriver::status(&replier).is_none(),
            "the refusal is permanent for this installation rather than per session"
        );
        assert!(
            ChatDriver::reaction(&replier).is_some(),
            "and the configured fallback is what the policy is left with"
        );
    }

    #[tokio::test]
    async fn steering_ack_is_not_removed_as_progress() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Agent);
        assert!(ChatDriver::steer_ack(&replier).is_some());
        SteerAck::seen(&replier, &target())
            .await
            .expect("eyes accepted");
        InboundReaction::set(&replier, &target(), false)
            .await
            .expect("untracked eyes stay");
        assert_eq!(
            mock.body("/api/reactions.add"),
            json!({
                "channel": CHANNEL, "timestamp": INBOUND_TS, "name": "eyes"
            })
        );
        assert_eq!(mock.calls().len(), 1);
    }

    #[tokio::test]
    async fn missing_reaction_scope_records_the_installation_cause_and_preserves_answers() {
        permanent_reaction_failure_preserves_answers("missing_scope").await;
    }

    #[tokio::test]
    async fn wrong_reaction_token_records_the_installation_cause_and_preserves_answers() {
        permanent_reaction_failure_preserves_answers("not_allowed_token_type").await;
    }

    async fn permanent_reaction_failure_preserves_answers(code: &'static str) {
        use crate::progress::{ProgressPolicy, Terminal};
        use dekopon_agent::{ProgressEvent, ProgressSink as _};

        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let attempted = Arc::new(tokio::sync::Notify::new());
        let observed = Arc::clone(&attempted);
        let mock = spawn_slack_mock(move |path, body| {
            if path == "/api/reactions.add" {
                (200, json!({"ok": false, "error": code}))
            } else {
                if path == "/api/chat.postMessage" {
                    observed.notify_one();
                }
                accepting(path, body)
            }
        });
        let transport = transport(&mock.base, SlackExperience::Classic);
        for message_ts in [INBOUND_TS, POSTED_TS] {
            let inputs = reaction_progress_inputs(&transport, message_ts);
            let target = inputs.target.clone().expect("Slack message target");
            let (mut policy, sink) = ProgressPolicy::start(inputs);
            sink.emit(ProgressEvent::Started {
                agent: "tester".to_owned(),
                max_steps: 8,
            });
            sink.emit(ProgressEvent::Answered {
                turn: 1,
                tool_calls: 1,
                duration: std::time::Duration::ZERO,
                first_delta: None,
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), attempted.notified())
                .await
                .expect("the started turn posts its progress surface");
            assert!(ChatDriver::reaction(transport.replier.as_ref()).is_none());
            assert!(
                InboundReaction::set(transport.replier.as_ref(), &target, true)
                    .await
                    .is_err()
            );
            assert!(
                SteerAck::seen(transport.replier.as_ref(), &target)
                    .await
                    .is_err()
            );
            assert!(
                policy
                    .terminal(Terminal::Answered(OutboundReply::text("All good.")))
                    .await
                    .accepted()
            );
        }
        assert_eq!(
            mock.body("/api/reactions.add"),
            json!({
                "channel": CHANNEL, "timestamp": INBOUND_TS, "name": "tangerine",
            })
        );
        let answers: Vec<_> = mock
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.update")
            .collect();
        assert_eq!(answers.len(), 2);
        for (_, body) in answers {
            assert_eq!(body["text"], "All good.");
        }
        let degraded: Vec<_> = capture
            .records()
            .into_iter()
            .filter(|record| {
                record.field("event") == Some("gateway_progress_degraded")
                    && record.field("surface") == Some("reaction")
            })
            .collect();
        assert_eq!(degraded.len(), 1, "{}", capture.events_text());
        assert_eq!(degraded[0].field("transport"), Some("scientist-slack"));
        assert_eq!(degraded[0].field("error.type"), Some(code));
        let records = capture.text();
        for token in ["xoxb-test-bot-token", "xapp-test-app-token"] {
            assert!(!records.contains(token));
        }
    }

    fn reaction_progress_inputs(
        transport: &SlackTransport,
        message_ts: &str,
    ) -> crate::progress::ProgressInputs {
        use crate::{
            config::{
                LivenessMode, LivenessSettings, ProgressSurface, ResolvedLiveness, WorkingReaction,
            },
            progress::{KeepAlive, ProgressInputs},
            session::SessionCancellation,
            transport::ReplyTarget,
        };
        let (templates, problems) = Templates::resolve(&TemplateOverrides::default());
        assert!(problems.is_empty());
        let liveness = Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                working: WorkingReaction::Auto,
                progress: ProgressSurface::Message,
                ..LivenessSettings::default()
            },
            keep_alive: KeepAlive::default(),
            templates,
            strangers: crate::config::StrangerReply::default(),
        });
        let target = LivenessTarget::Slack {
            channel_id: CHANNEL.to_owned(),
            thread_ts: INBOUND_TS.to_owned(),
            message_ts: message_ts.to_owned(),
            initiator_user_id: USER.to_owned(),
            initiator_team_id: TEAM.to_owned(),
            conversation_id: CONVERSATION.to_owned(),
        };
        ProgressInputs {
            turn: std::sync::Arc::default(),
            driver: Arc::clone(&transport.replier) as Arc<dyn ChatDriver>,
            target: Some(target),
            reply: ReplyTarget::Slack {
                channel: CHANNEL.to_owned(),
                thread_ts: Some(message_ts.to_owned()),
            },
            transport: transport.name.clone(),
            detail: ProgressDetail::Plain,
            settings: liveness.settings,
            keep_alive: liveness.keep_alive.clone(),
            liveness,
            cancellation: SessionCancellation::new(),
            max_duration: None,
            visibility: crate::progress::Visibility::Normal,
            answer: crate::progress::AnswerPlace::Progress,
            sign: None,
        }
    }

    #[tokio::test]
    async fn missing_reaction_scope_disables_further_steering_acks() {
        let mock = spawn_slack_mock(|_, _| (200, json!({"ok": false, "error": "missing_scope"})));
        let replier = replier(&mock.base, SlackExperience::Agent);
        assert!(matches!(SteerAck::seen(&replier, &target()).await,
            Err(TransportError::Service { code }) if code == "missing_scope"));
        assert!(SteerAck::seen(&replier, &target()).await.is_err());
        assert!(ChatDriver::steer_ack(&replier).is_none());
        assert_eq!(mock.calls().len(), 1);
    }

    #[tokio::test]
    async fn the_marker_is_removed_only_by_the_run_that_added_it() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);

        InboundReaction::set(&replier, &target(), true)
            .await
            .expect("Slack accepts the reaction");
        InboundReaction::set(&replier, &target(), false)
            .await
            .expect("Slack accepts the removal");
        InboundReaction::set(&replier, &target(), false)
            .await
            .expect("a second removal is not a failure");

        assert_eq!(
            mock.body("/api/reactions.add"),
            json!({ "channel": CHANNEL, "timestamp": INBOUND_TS, "name": "tangerine" })
        );
        assert_eq!(
            mock.body("/api/reactions.remove"),
            json!({ "channel": CHANNEL, "timestamp": INBOUND_TS, "name": "tangerine" })
        );
        assert_eq!(
            mock.calls().len(),
            2,
            "a marker this run no longer owns is never removed again: {:?}",
            mock.calls()
        );
    }

    #[tokio::test]
    async fn a_classic_progress_message_is_a_thread_reply_carrying_the_stop_button() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);
        let (working, still_working) = rendered();

        let message = ProgressMessage::post(&replier, &target(), &working, true)
            .await
            .expect("Slack accepts the progress message");
        ProgressMessage::edit(&replier, &message, &still_working, true)
            .await
            .expect("Slack accepts the edit");
        ProgressMessage::delete(&replier, &message)
            .await
            .expect("Slack accepts the deletion");

        assert_eq!(message.id, POSTED_TS);
        let posted = mock.body("/api/chat.postMessage");
        assert_eq!(posted["channel"], json!(CHANNEL));
        assert_eq!(
            posted["thread_ts"],
            json!(INBOUND_TS),
            "progress belongs in the thread it reports on, never in the channel"
        );
        assert_eq!(posted["text"], json!(working.as_str()));
        assert_eq!(
            posted["blocks"][0],
            json!({ "type": "markdown", "text": working.as_str() }),
            "the notification fallback and the rendered block say the same thing"
        );
        assert_eq!(
            posted["blocks"][1]["elements"][0]["action_id"],
            json!(CANCEL_ACTION_ID)
        );
        assert_eq!(
            posted["blocks"][1]["elements"][0]["value"],
            json!(CONVERSATION),
            "the button names the conversation a press stops, in the canonical form the registry \
             keys on rather than the original-case channel Slack sent"
        );
        let edited = mock.body("/api/chat.update");
        assert_eq!(edited["channel"], json!(CHANNEL));
        assert_eq!(
            edited["ts"],
            json!(POSTED_TS),
            "the same message, edited in place"
        );
        assert_eq!(edited["text"], json!(still_working.as_str()));
        assert_eq!(
            edited["blocks"],
            json!([
                { "type": "markdown", "text": still_working.as_str() },
                posted["blocks"][1],
            ]),
            "the button survives an edit; only the status line changes"
        );
        assert_eq!(
            mock.body("/api/chat.delete"),
            json!({ "channel": CHANNEL, "ts": POSTED_TS })
        );
    }

    #[tokio::test]
    async fn an_agent_progress_message_carries_no_button_of_this_gateways_own() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Agent);
        let (working, _) = rendered();

        ProgressMessage::post(&replier, &target(), &working, true)
            .await
            .expect("Slack accepts the progress message");

        let posted = mock.body("/api/chat.postMessage");
        assert_eq!(
            posted["blocks"].as_array().expect("blocks").len(),
            1,
            "Slack's own Stop control is the one on an Agent session: {posted}"
        );
    }

    #[tokio::test]
    async fn progress_disables_unfurls_without_changing_the_answer_body() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);
        let text = ProgressText::for_test("https://example.com…");
        let message = ProgressMessage::post(&replier, &target(), &text, false)
            .await
            .unwrap();
        ProgressMessage::edit(&replier, &message, &text, false)
            .await
            .unwrap();
        ProgressMessage::finalize(
            &replier,
            &message,
            &OutboundReply::text("https://example.com"),
        )
        .await
        .unwrap();
        let calls = mock.calls();
        assert_eq!(calls.len(), 3);
        for (_, body) in &calls[..2] {
            assert_eq!(body["unfurl_links"], false);
            assert_eq!(body["unfurl_media"], false);
        }
        assert!(calls[2].1.get("unfurl_links").is_none());
        assert!(calls[2].1.get("unfurl_media").is_none());
    }

    #[test]
    fn an_attachment_only_answer_has_a_footer_without_an_empty_markdown_block() {
        let footer =
            crate::progress::Footer::new(&["model-a".into()], 1, std::time::Duration::from_secs(7));
        let blocks = super::answer_blocks(
            "",
            Some(&footer),
            super::Tables::Wrapped,
            super::footer_uuid,
        )
        .unwrap();
        let [block] = blocks.as_array().unwrap().as_slice() else {
            panic!("one footer block: {blocks}");
        };
        assert_eq!(
            block["elements"],
            json!([{"type":"plain_text", "text":"\u{203a} model-a · 1 step · 7 s"}])
        );
        assert_eq!(
            super::marked_footer(&blocks),
            Some("\u{203a} model-a · 1 step · 7 s")
        );
    }

    #[tokio::test]
    async fn every_footer_finalization_carries_a_fresh_v4_marker() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);
        let reply = OutboundReply::text("All good.").with_footer(Some(
            crate::progress::Footer::new(&["model-a".into()], 2, std::time::Duration::from_secs(3)),
        ));
        for _ in 0..2 {
            ProgressMessage::finalize(&replier, &progress_message(), &reply)
                .await
                .unwrap();
        }
        let ids = mock
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.update")
            .map(|(_, body)| {
                let id = body["blocks"][1]["block_id"]
                    .as_str()
                    .expect("marked")
                    .to_owned();
                assert!(
                    super::is_uuid_v4(id.strip_prefix("dekopon-footer:").expect("prefix")),
                    "{id}"
                );
                id
            })
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
    }

    #[test]
    fn a_footer_without_entropy_is_refused_rather_than_sent_unmarked() {
        let footer =
            crate::progress::Footer::new(&["model-a".into()], 1, std::time::Duration::from_secs(7));
        let failed = super::answer_blocks("Answer.", Some(&footer), super::Tables::Wrapped, || {
            Err(TransportError::Entropy(getrandom::Error::UNSUPPORTED))
        });
        assert!(matches!(failed, Err(TransportError::Entropy(_))));
        let unfooted = super::answer_blocks("Answer.", None, super::Tables::Wrapped, || {
            Err(TransportError::Entropy(getrandom::Error::UNSUPPORTED))
        });
        assert_eq!(
            unfooted.expect("a text-only answer draws no marker"),
            json!([{"type":"markdown", "text":"Answer."}])
        );
    }

    #[tokio::test]
    async fn a_finalized_answer_ends_with_its_footer_context() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);
        let reply =
            OutboundReply::text("All good.").with_footer(Some(crate::progress::Footer::new(
                &["model-a".into()],
                1,
                std::time::Duration::from_millis(7999),
            )));
        ProgressMessage::finalize(&replier, &progress_message(), &reply)
            .await
            .unwrap();
        let body = mock.body("/api/chat.update");
        assert_eq!(body["text"], "All good.");
        assert_eq!(
            body["blocks"][0],
            json!({"type":"markdown", "text":"All good."})
        );
        assert_eq!(body["blocks"][1]["type"], "context");
        assert_eq!(
            super::marked_footer(&body["blocks"]),
            Some("\u{203a} model-a · 1 step · 8 s")
        );
    }

    #[tokio::test]
    async fn the_progress_message_becomes_the_answer_in_place() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);

        ProgressMessage::finalize(
            &replier,
            &progress_message(),
            &OutboundReply::text("All good."),
        )
        .await
        .expect("Slack accepts the final edit");

        assert_eq!(
            mock.body("/api/chat.update"),
            json!({
                "channel": CHANNEL,
                "ts": POSTED_TS,
                "text": "All good.",
                "blocks": [{ "type": "markdown", "text": "All good." }],
            }),
            "the answer replaces the status line and the button with it"
        );
    }

    #[tokio::test]
    async fn an_answer_this_message_cannot_hold_is_refused_before_slack_is_asked() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);

        let error = ProgressMessage::finalize(
            &replier,
            &progress_message(),
            &OutboundReply::with_images("Here it is.", vec![png()]),
        )
        .await
        .expect_err("an upload posts its own message, so this one cannot become the answer");

        let too_long = ProgressMessage::finalize(
            &replier,
            &progress_message(),
            &OutboundReply::text("x".repeat(PROGRESS_MAX_CHARS + 1)),
        )
        .await
        .expect_err("an answer past Slack's ceiling for one message cannot become it either");

        assert!(
            matches!(&error, TransportError::Service { code } if code == "answer-has-attachments"),
            "{error:?}"
        );
        assert!(
            matches!(&too_long, TransportError::Service { code } if code == "answer-too-long"),
            "{too_long:?}"
        );
        assert!(
            mock.calls().is_empty(),
            "both refusals are decided here, so the policy deletes and replies without a round trip"
        );
    }

    #[tokio::test]
    async fn a_refused_share_reports_each_image_failed_once() {
        for refused_upload in [None, Some(0)] {
            let capture = CaptureLayer::workspace();
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let base = Arc::new(Mutex::new(String::new()));
            let upload_base = Arc::clone(&base);
            let described = AtomicUsize::new(0);
            let mock = spawn_slack_mock(move |path, _| match path {
                "/api/files.getUploadURLExternal" => {
                    if Some(described.fetch_add(1, Ordering::SeqCst)) == refused_upload {
                        (200, json!({ "ok": false, "error": "internal_error" }))
                    } else {
                        (
                            200,
                            json!({
                                "ok": true,
                                "upload_url": format!("{}/upload", upload_base.lock()),
                                "file_id": "F0123",
                            }),
                        )
                    }
                }
                "/api/files.completeUploadExternal" => {
                    (200, json!({ "ok": false, "error": "internal_error" }))
                }
                _ => (200, json!({ "ok": true })),
            });
            base.lock().clone_from(&mock.base);
            let replier = replier(&mock.base, SlackExperience::Classic);

            let error = ChatDriver::reply(
                &replier,
                &ReplyTarget::Slack {
                    channel: DIRECT_CHANNEL.to_owned(),
                    thread_ts: Some(INBOUND_TS.to_owned()),
                },
                OutboundReply::with_images(String::new(), vec![png(), png()]),
            )
            .await
            .expect_err("Slack may not have taken the share");

            let TransportError::Unclear(source) = &error else {
                panic!("{error:?}");
            };
            assert!(
                matches!(&**source, TransportError::Service { code } if code == "internal_error"),
                "{source:?}"
            );
            let file = |title: &str| json!({ "id": "F0123", "title": title });
            let mut share = match refused_upload {
                None => json!({ "files": [file("asset-1.png"), file("asset-2.png")] }),
                Some(_) => json!({
                    "files": [file("asset-2.png")],
                    "initial_comment": "Not attached: asset-1.png",
                }),
            };
            share["channel_id"] = json!(DIRECT_CHANNEL);
            share["thread_ts"] = json!(INBOUND_TS);
            assert_eq!(
                mock.body("/api/files.completeUploadExternal"),
                share,
                "refused upload: {refused_upload:?}"
            );
            let failed = capture.events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_reply_attachment_failed")],
            );
            assert_eq!(
                failed
                    .iter()
                    .map(|record| record.field("attachment.index"))
                    .collect::<Vec<_>>(),
                [Some("0"), Some("1")],
                "refused upload: {refused_upload:?}"
            );
            assert_eq!(
                failed[1].field("attachment.may_have_posted"),
                Some("true"),
                "refused upload: {refused_upload:?}"
            );
        }
    }

    fn spawn_files_mock(
        handler: impl Fn(&str, &Value) -> Option<(u16, Value)> + Send + Sync + 'static,
    ) -> SlackMock {
        let base = Arc::new(Mutex::new(String::new()));
        let upload_base = Arc::clone(&base);
        let mock = spawn_slack_mock(move |path, body| {
            handler(path, body).unwrap_or_else(|| match path {
                "/api/files.getUploadURLExternal" => (
                    200,
                    json!({ "ok": true, "file_id": "F0123",
                        "upload_url": format!("{}/upload", upload_base.lock()) }),
                ),
                "/api/files.completeUploadExternal" => {
                    (200, json!({ "ok": true, "files": body["files"] }))
                }
                path if path.starts_with("/api/files.info") => (
                    200,
                    json!({ "ok": true, "file": { "shares": { "public": { CHANNEL: [
                        { "ts": STREAM_TS, "thread_ts": INBOUND_TS }
                    ] } } } }),
                ),
                _ => accepting(path, body),
            })
        });
        base.lock().clone_from(&mock.base);
        mock
    }

    fn two_kittens() -> OutboundReply {
        OutboundReply {
            images: vec![png(), png()],
            ..footed("Two kittens.")
        }
    }

    fn shares(mock: &SlackMock) -> usize {
        mock.calls()
            .iter()
            .filter(|(path, _)| path == "/api/files.completeUploadExternal")
            .count()
    }

    #[tokio::test]
    async fn an_answer_whose_files_slack_refuses_arrives_once_and_names_them() {
        for (refused, status) in [
            ("/api/files.getUploadURLExternal", 200),
            ("/upload", 403),
            ("/api/files.completeUploadExternal", 200),
            ("/api/files.completeUploadExternal", 429),
        ] {
            let mock = spawn_files_mock(move |path, _| {
                (path == refused)
                    .then(|| (status, json!({ "ok": false, "error": "access_denied" })))
            });
            let delivery = Delivery::send(
                &replier(&mock.base, SlackExperience::Classic),
                &answer_target(),
                two_kittens(),
            )
            .await;
            assert!(delivery.accepted(), "{delivery:?}");
            assert_eq!(delivery.owed, None);
            assert_eq!(delivery.files, [Attempt::Refused; 2]);
            let posts = answer_posts(&mock);
            let [post] = posts.as_slice() else {
                panic!("{refused}: {posts:?}");
            };
            assert_eq!(
                post["text"], "Two kittens.\n\nNot attached: asset-1.png, asset-2.png",
                "{refused}"
            );
            assert_eq!(post["thread_ts"], INBOUND_TS);
            assert_eq!(post["blocks"][1]["type"], "context", "the footer stays");
            let tries = match (refused, status) {
                (SHARE, 429) => 2,
                (SHARE, _) => 1,
                _ => 0,
            };
            assert_eq!(shares(&mock), tries, "{refused} {status}");
        }
    }

    #[tokio::test]
    async fn only_a_refused_separate_file_notice_is_owed_after_the_answer_arrives() {
        const LINE: &str = "Not attached: asset-1.png";
        let answer = "a".repeat(super::MARKDOWN_MAX_CHARS - 2);
        for (response, fate, owed) in [
            (None, None, None),
            (
                Some((0, Value::Null)),
                Some(super::PostFate::Unconfirmed),
                None,
            ),
            (
                Some((200, json!({"ok": false, "error": "access_denied"}))),
                Some(super::PostFate::Refused),
                Some(LINE),
            ),
        ] {
            let mock = spawn_files_mock(move |path, body| match path {
                "/upload" => Some((403, Value::Null)),
                "/api/chat.postMessage" if body["text"] == LINE => response.clone(),
                _ => None,
            });
            let reply = OutboundReply::with_images(&answer, vec![png()]);
            let mut receipt = Receipt::of(&reply);
            let target = answer_target();
            let result = replier(&mock.base, SlackExperience::Classic)
                .send(&target, reply, &mut receipt)
                .await;
            assert_eq!(
                posted_texts(&mock),
                [format!("{answer}\n\n"), LINE.to_owned()]
            );
            assert_eq!(
                mock.calls()
                    .iter()
                    .filter(|(path, _)| path == "/upload")
                    .count(),
                1
            );
            assert_eq!(shares(&mock), 0);
            assert_eq!(result.as_ref().err().map(TransportError::fate), fate);
            assert_eq!(receipt.confirmed(), answer.len());
            let delivery = Delivery::of(result, receipt, target.service());
            assert!(delivery.accepted(), "{delivery:?}");
            assert_eq!(delivery.files, [Attempt::Refused]);
            assert_eq!(delivery.owed.as_deref(), owed);
        }
    }

    #[tokio::test]
    async fn a_split_answers_refused_file_notice_is_handed_off_once_unless_stopped() {
        use crate::progress::{ProgressPolicy, Terminal};
        const LINE: &str = "Not attached: asset-1.png";
        let answer = "a".repeat(super::MARKDOWN_MAX_CHARS - 2);
        for (status, stop, notices) in [
            (200, false, 1),
            (0, false, 1),
            (403, false, 2),
            (403, true, 1),
        ] {
            let cancellation = crate::session::SessionCancellation::new();
            assert!(cancellation.complete());
            let button = cancellation.clone();
            let mock = spawn_files_mock(move |path, body| match path {
                "/upload" => Some((403, Value::Null)),
                "/api/chat.postMessage" if body["text"] == LINE && status != 200 => {
                    if stop && button.source().is_none() {
                        assert!(button.cancel_for_owner(CancelVia::Button));
                    }
                    Some((status, json!({"ok": false, "error": "access_denied"})))
                }
                _ => None,
            });
            let transport = transport(&mock.base, SlackExperience::Classic);
            let mut inputs = reaction_progress_inputs(&transport, INBOUND_TS);
            inputs.cancellation = cancellation.clone();
            let (mut policy, _sink) = ProgressPolicy::start(inputs);
            let reply = OutboundReply::with_images(&answer, vec![png()]);
            let delivery = policy.terminal(Terminal::Answered(reply)).await;
            assert_eq!(cancellation.source().is_some(), stop);
            assert!(delivery.accepted(), "{delivery:?}");
            assert_eq!(policy.accepted_text().as_ref(), Some(&answer));
            assert_eq!(delivery.files, [Attempt::Refused]);
            assert_eq!(delivery.owed, None);
            let posts = posted_texts(&mock);
            assert_eq!(posts[0], format!("{answer}\n\n"));
            assert_eq!(posts[1..], vec![LINE; notices], "{status}, stop={stop}");
        }
    }

    #[tokio::test]
    async fn a_partial_or_stopped_answer_owes_no_file_notice() {
        use crate::progress::Words;
        let first = "a".repeat(super::MARKDOWN_MAX_CHARS);
        for stopped in [false, true] {
            let cancellation = crate::session::SessionCancellation::new();
            let stop = cancellation.clone();
            let mock = spawn_files_mock(move |path, body| match path {
                "/upload" => Some((403, Value::Null)),
                "/api/chat.postMessage" if stopped => {
                    assert!(stop.cancel(dekopon_agent::CancelSource::Operator));
                    None
                }
                "/api/chat.postMessage" if body["text"] == "end\n\nNot attached: asset-1.png" => {
                    Some((200, json!({"ok": false, "error": "access_denied"})))
                }
                _ => None,
            });
            let end = if stopped { "" } else { "end" };
            let reply = OutboundReply::with_images(format!("{first}{end}"), vec![png()]);
            let mut receipt = Receipt::of(&reply);
            let target = answer_target();
            let result = replier(&mock.base, SlackExperience::Classic)
                .answer(&target, reply, &cancellation, &mut Sent::new(&mut receipt))
                .await;
            let delivery = Delivery::of(result, receipt, target.service());
            assert_eq!(delivery.owed, None);
            assert_eq!(delivery.files, [Attempt::Refused]);
            match delivery.words {
                Words::Stopped { confirmed } => {
                    assert!(stopped);
                    assert_eq!(confirmed, first.len());
                }
                Words::Lost {
                    confirmed, answer, ..
                } => {
                    assert!(!stopped);
                    assert_eq!(confirmed, first.len());
                    assert_eq!(answer.fate, super::PostFate::Refused);
                }
                Words::Unsaid | Words::Arrived => panic!("{delivery:?}"),
            }
            assert_eq!(answer_posts(&mock).len(), if stopped { 1 } else { 2 });
        }
    }

    #[tokio::test]
    async fn files_slack_throttles_are_shared_once_after_the_pause_another_share_started() {
        for (throttled, tries) in [("/api/files.getUploadURLExternal", 2), (SHARE, 3)] {
            let refused = AtomicBool::new(false);
            let mock = spawn_files_mock(move |path, _| {
                (path == throttled && !refused.swap(true, Ordering::SeqCst))
                    .then(|| (429, json!({ "ok": false, "error": "ratelimited" })))
            });
            let replier = replier(&mock.base, SlackExperience::Classic);
            let method = throttled.trim_start_matches("/api/");
            let target = answer_target();
            let stop = CancelSignal::never();
            let mut receipt = Receipt::default();
            let mut sent = Sent::new(&mut receipt);
            let first = replier.post_now(&target, two_kittens(), &stop, &mut sent);
            let second = async {
                while replier.pauses.until(method).is_none() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                ChatDriver::reply(&replier, &target, two_kittens()).await
            };
            let (first, second) = tokio::join!(first, second);
            first.unwrap_or_else(|error| panic!("{throttled}: {error:?}"));
            assert!(!sent.rate_limit_wait.is_zero(), "{throttled}");
            second.unwrap_or_else(|error| panic!("{throttled}: {error:?}"));
            assert_eq!(shares(&mock), tries, "{throttled}");
            assert!(answer_posts(&mock).is_empty(), "{throttled}: all attached");
        }
    }

    #[tokio::test]
    async fn a_post_cut_off_while_its_share_waits_out_a_pause_sent_no_files() {
        let mock = spawn_files_mock(|path, _| (path == SHARE).then(|| (429, Value::Null)));
        let replier = replier(&mock.base, SlackExperience::Classic);
        let (target, stop) = (answer_target(), CancelSignal::never());
        // The first post waits after its own refusal, and the second before its first try.
        for _ in 0..2 {
            let mut receipt = Receipt::default();
            let mut sent = Sent::new(&mut receipt);
            tokio::select! {
                posted = replier.post_now(&target, two_kittens(), &stop, &mut sent) => {
                    panic!("{posted:?}")
                }
                () = async {
                    while replier.pauses.until("files.completeUploadExternal").is_none() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                } => {}
            }
            assert_eq!(sent.receipt.files(), [Attempt::Held; 2]);
            assert!(!sent.rate_limit_wait.is_zero());
            assert_eq!(shares(&mock), 1);
        }
    }

    #[tokio::test]
    async fn a_stop_while_an_upload_waits_out_a_pause_shares_nothing() {
        const DESCRIBE: &str = "/api/files.getUploadURLExternal";
        let (handle, stop) = CancelSignal::pair();
        let mock = spawn_files_mock(move |path, _| {
            (path == DESCRIBE).then(|| {
                handle.cancel();
                (429, Value::Null)
            })
        });
        let stopped = replier(&mock.base, SlackExperience::Classic)
            .post_now(
                &answer_target(),
                two_kittens(),
                &stop,
                &mut Sent::new(&mut Receipt::default()),
            )
            .await;
        assert!(
            matches!(stopped, Err(dekopon_agent::attachment::PostError::Stopped)),
            "{stopped:?}"
        );
        let calls = mock.calls();
        assert_eq!(calls.len(), 1, "{calls:?}");
    }

    #[tokio::test]
    async fn a_file_with_no_usable_type_is_named_beside_the_one_that_arrives() {
        let mock = spawn_files_mock(|_, _| None);
        let mut reply = two_kittens();
        reply.images[0] = GeneratedImage::new(
            dekopon_model::asset::DiskBlob::from_bytes(b"bytes").unwrap(),
            "not a type".to_owned(),
            dekopon_broker_protocol::AssetEncoding::Identity,
        );
        let delivery = Delivery::send(
            &replier(&mock.base, SlackExperience::Classic),
            &answer_target(),
            reply,
        )
        .await;
        assert!(delivery.accepted(), "{delivery:?}");
        assert_eq!(delivery.owed, None);
        assert_eq!(delivery.files, [Attempt::Refused, Attempt::Confirmed]);
        let share = mock.body("/api/files.completeUploadExternal");
        assert_eq!(share["files"][0]["title"], "asset-2.png");
        let blocks: Value = serde_json::from_str(share["blocks"].as_str().unwrap()).unwrap();
        assert_eq!(
            blocks[0]["text"],
            "Two kittens.\n\nNot attached: asset-1.bin"
        );
        assert!(answer_posts(&mock).is_empty());
    }

    #[tokio::test]
    async fn a_share_that_may_have_landed_posts_nothing_again_and_the_person_is_told() {
        use crate::progress::{ProgressPolicy, Terminal, Words};
        for (status, response, said) in [
            (1, Value::Null, "request"),
            (0, Value::Null, "request"),
            (503, json!({ "ok": false }), "Slack said http-503"),
            (
                200,
                json!({ "ok": false, "error": "internal_error" }),
                "Slack said internal_error",
            ),
            (
                200,
                json!({ "ok": false, "error": "fatal_error" }),
                "Slack said fatal_error",
            ),
            (200, json!({ "ok": true }), "response"),
        ] {
            let share = Arc::new(tokio::sync::Notify::new());
            let received = Arc::clone(&share);
            let mock = spawn_files_mock(move |path, _| {
                (path == SHARE).then(|| {
                    received.notify_one();
                    (status, response.clone())
                })
            });
            let transport = transport(&mock.base, SlackExperience::Classic);
            let (mut policy, _sink) =
                ProgressPolicy::start(reaction_progress_inputs(&transport, INBOUND_TS));
            let (delivery, ()) =
                tokio::join!(policy.terminal(Terminal::Answered(two_kittens())), async {
                    if status == 1 {
                        tokio::time::timeout(SLACK_REQUEST_TIMEOUT, share.notified())
                            .await
                            .expect("the mock received the share");
                        crate::tests::step_clock(SLACK_REQUEST_TIMEOUT).await;
                    }
                });
            let Words::Lost {
                confirmed: 0,
                answer,
                ..
            } = &delivery.words
            else {
                panic!("{status} {said}: {delivery:?}");
            };
            assert_eq!(answer.fate, super::PostFate::Unconfirmed, "{said}");
            assert_eq!(answer.said, said);
            assert_eq!(shares(&mock), 1, "{status} {said}");
            assert_eq!(
                posted_texts(&mock),
                ["I may not have delivered my answer."],
                "{status} {said}"
            );
        }
    }

    #[tokio::test]
    async fn files_under_a_finalized_answer_get_one_line_when_they_do_not_arrive() {
        const SHARE: &str = "/api/files.completeUploadExternal";
        const DESCRIBE: &str = "/api/files.getUploadURLExternal";
        use dekopon_agent::attachment::Attempt::{Confirmed, Refused, Unconfirmed};
        let both = Some("Not attached: asset-1.png, asset-2.png");
        for (uploads_refused, share_error, expected, line) in [
            (1, None, [Refused, Confirmed], None),
            (2, None, [Refused, Refused], both),
            (0, Some("access_denied"), [Refused, Refused], both),
            (1, Some("access_denied"), [Refused, Refused], both),
            (
                0,
                Some("internal_error"),
                [Unconfirmed, Unconfirmed],
                Some("I may not have attached: asset-1.png, asset-2.png."),
            ),
            (
                1,
                Some("internal_error"),
                [Refused, Unconfirmed],
                Some("I may not have attached: asset-2.png."),
            ),
        ] {
            let case = format!("{uploads_refused} {share_error:?}");
            let described = AtomicUsize::new(0);
            let mock = spawn_files_mock(move |path, _| {
                let error = match path {
                    DESCRIBE if described.fetch_add(1, Ordering::SeqCst) < uploads_refused => {
                        "access_denied"
                    }
                    SHARE => share_error?,
                    _ => return None,
                };
                Some((200, json!({ "ok": false, "error": error })))
            });
            let delivery = finish_after_progress(
                &mock,
                crate::session::SessionCancellation::new(),
                crate::progress::Terminal::Answered(two_kittens()),
            )
            .await;
            assert!(delivery.accepted(), "{case}");
            assert_eq!(delivery.files, expected, "{case}");
            assert_eq!(mock.body("/api/chat.update")["text"], "Two kittens.");
            let posts = answer_posts(&mock);
            assert_eq!(
                posts[1..]
                    .iter()
                    .map(|post| post["text"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                line.into_iter().collect::<Vec<_>>(),
                "{case}"
            );
            assert!(
                posts[1..]
                    .iter()
                    .all(|post| post["thread_ts"] == INBOUND_TS),
                "{case}"
            );
            if uploads_refused == 1 {
                assert_eq!(
                    mock.body(SHARE)["initial_comment"],
                    "Not attached: asset-1.png",
                    "{case}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_refused_file_notice_under_a_finalized_answer_is_handed_off_once_unless_stopped() {
        const LINE: &str = "Not attached: asset-1.png, asset-2.png";
        for (refused, stop) in [("/upload", false), (SHARE, false), ("/upload", true)] {
            let cancellation = crate::session::SessionCancellation::new();
            assert!(cancellation.complete());
            let button = cancellation.clone();
            let shared = AtomicBool::new(false);
            let mock = spawn_files_mock(move |path, body| {
                if path == SHARE && !shared.swap(true, Ordering::SeqCst) {
                    return Some((200, json!({"ok": false, "error": "invalid_blocks"})));
                }
                let notice = path == "/api/chat.postMessage" && body["text"] == LINE;
                if notice && stop && button.source().is_none() {
                    assert!(button.cancel_for_owner(CancelVia::Button));
                }
                (path == refused || notice)
                    .then(|| (403, json!({"ok": false, "error": "access_denied"})))
            });
            let delivery = finish_after_progress(
                &mock,
                cancellation.clone(),
                crate::progress::Terminal::Answered(two_kittens()),
            )
            .await;
            assert_eq!(cancellation.source().is_some(), stop);
            assert!(delivery.accepted(), "{delivery:?}");
            assert_eq!(delivery.owed, None);
            assert_eq!(delivery.files, [Attempt::Refused; 2]);
            assert_eq!(mock.body("/api/chat.update")["text"], "Two kittens.");
            assert_eq!(
                &posted_texts(&mock)[1..],
                vec![LINE; if stop { 1 } else { 2 }],
                "{refused}"
            );
            assert_eq!(shares(&mock), if refused == SHARE { 2 } else { 0 });
        }
    }

    #[tokio::test]
    async fn a_missing_file_notice_under_a_finalized_answer_is_not_repeated_after_silence() {
        const LINE: &str = "Not attached: asset-1.png, asset-2.png";
        for refused in [
            "/api/files.getUploadURLExternal",
            "/api/files.completeUploadExternal",
        ] {
            let mock = spawn_files_mock(move |path, body| {
                if path == refused {
                    Some((200, json!({"ok": false, "error": "access_denied"})))
                } else if path == "/api/chat.postMessage" && body["text"] == LINE {
                    Some((0, Value::Null))
                } else {
                    None
                }
            });
            let delivery = finish_after_progress(
                &mock,
                crate::session::SessionCancellation::new(),
                crate::progress::Terminal::Answered(two_kittens()),
            )
            .await;
            assert!(delivery.accepted());
            assert_eq!(delivery.files, [super::receipt::Attempt::Refused; 2]);
            assert_eq!(&posted_texts(&mock)[1..], [LINE], "{refused}");
        }
    }

    #[tokio::test]
    async fn a_throttled_progress_call_is_never_retried_and_suppresses_the_next_one() {
        let mock = spawn_slack_mock(|_, _| (429, json!({ "ok": false, "error": "ratelimited" })));
        let replier = replier(&mock.base, SlackExperience::Classic);
        let (working, still_working) = rendered();

        let throttled = ProgressMessage::edit(&replier, &progress_message(), &working, false)
            .await
            .expect_err("Slack refuses the edit");
        let suppressed =
            ProgressMessage::edit(&replier, &progress_message(), &still_working, false)
                .await
                .expect_err("the cooldown Slack named is honored");

        assert!(
            matches!(&throttled, TransportError::Service { code } if code == "ratelimited"),
            "{throttled:?}"
        );
        assert!(
            matches!(&suppressed, TransportError::ProgressCooldown),
            "{suppressed:?}"
        );
        assert_eq!(
            mock.calls().len(),
            1,
            "Tier 3 is counted per app per workspace, so the second call is not made at all: {:?}",
            mock.calls()
        );
    }

    #[tokio::test]
    async fn a_stop_while_slack_posts_a_question_closes_it_before_any_press_can_resume() {
        let installed = Arc::new(std::sync::OnceLock::<Arc<SlackReplier>>::new());
        let driver = Arc::clone(&installed);
        let mock = spawn_slack_mock(move |path, body| {
            if path == "/api/chat.postMessage" {
                let replier = driver.get().unwrap();
                replier.cancel_questions(
                    &super::CancelRequest {
                        transport: replier.name.clone(),
                        place: crate::transport::StopPlace::Key(CONVERSATION.to_owned()),
                        subject: SUBJECT.to_owned(),
                        via: CancelVia::Button,
                    },
                    crate::transport::OwnerStop::All,
                );
            }
            accepting(path, body)
        });
        let slack =
            installed.get_or_init(|| Arc::new(replier(&mock.base, SlackExperience::Classic)));
        let task = super::question::Pending {
            question: dekopon_agent::prompt::Question {
                kind: dekopon_shell::QuestionKind::Ask,
                question: "Which format?".to_owned(),
                choices: vec!["Text".to_owned(), "JSON".to_owned()],
                snippet: None,
                diff_url: None,
            },
            request_name: None,
            request: "Format the result".to_owned(),
            agent: "reviewer".parse().unwrap(),
            received: std::time::Instant::now(),
            conversation: thread_conversation(),
            subject: SUBJECT.parse().unwrap(),
            user_id: None,
            room: false,
            private_follow: false,
        };
        slack.ask(&target(), Box::new(task)).await.unwrap();
        let edit = mock.body("/api/chat.update");
        assert_eq!(edit["ts"], POSTED_TS);
        assert_eq!(edit["text"], "Question cancelled.");
        assert!(matches!(
            slack
                .questions
                .lock()
                .get(&format!("{CHANNEL}:{INBOUND_TS}:0")),
            Some(super::question::State::Closed)
        ));
    }

    fn which_format() -> Box<super::question::Pending> {
        Box::new(super::question::Pending {
            question: dekopon_agent::prompt::Question {
                kind: dekopon_shell::QuestionKind::Ask,
                question: "Which format?".to_owned(),
                choices: vec!["Text".to_owned(), "JSON".to_owned()],
                snippet: None,
                diff_url: None,
            },
            request_name: None,
            request: "Format the result".to_owned(),
            agent: "reviewer".parse().unwrap(),
            received: std::time::Instant::now(),
            conversation: thread_conversation(),
            subject: SUBJECT.parse().unwrap(),
            user_id: None,
            room: false,
            private_follow: false,
        })
    }

    async fn question_generation(directory: &std::path::Path) -> crate::gateway::CurrentGeneration {
        slack_generation(
            directory,
            json!([{"transport": "scientist-slack", "conversation": {"kind": "any"},
                "agent": "reviewer", "memory": {"mode": "oneShot"}}]),
        )
        .await
    }

    fn asking_transport(mock: &SlackMock) -> SlackTransport {
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        transport.team_id = Some(TEAM.to_owned());
        transport
    }

    fn pressed(transport: &SlackTransport, post: &Value, thread: &str) -> super::question::Press {
        let button = &post["blocks"][1]["elements"][1];
        transport
            .question_press(
                &json!({
                    "type": "interactive",
                    "envelope_id": "envelope-9",
                    "payload": {
                        "type": "block_actions",
                        "team": { "id": TEAM },
                        "user": { "id": USER },
                        "channel": { "id": CHANNEL },
                        "message": { "ts": POSTED_TS, "thread_ts": thread, "user": BOT_USER },
                        "actions": [{
                            "action_id": button["action_id"],
                            "value": button["value"],
                            "action_ts": STREAM_TS,
                        }],
                    },
                }),
                &Span::none(),
            )
            .unwrap()
            .expect("the press is a question's")
    }

    fn first_post_answered(
        status: u16,
        response: Value,
    ) -> impl Fn(&str, &Value) -> (u16, Value) + Send + Sync + 'static {
        let posts = AtomicUsize::new(0);
        move |path, body| {
            if path == "/api/chat.postMessage" && posts.fetch_add(1, Ordering::SeqCst) == 0 {
                (status, response.clone())
            } else {
                accepting(path, body)
            }
        }
    }

    #[tokio::test]
    async fn a_question_slack_may_have_posted_still_takes_its_press_once() {
        use crate::progress::{ProgressPolicy, Terminal};
        let directory = crate::tests::temporary();
        let generation = question_generation(directory.path()).await;
        let routes = &generation.load().routes;
        for (status, response) in [
            (1, Value::Null),
            (0, Value::Null),
            (503, json!({ "ok": false })),
            (200, json!({ "ok": true })),
        ] {
            let case = format!("{status} {response}");
            let mock = spawn_slack_mock(first_post_answered(status, response));
            let transport = asking_transport(&mock);
            let (mut policy, _sink) =
                ProgressPolicy::start(reaction_progress_inputs(&transport, INBOUND_TS));
            tokio::join!(policy.terminal(Terminal::Question(which_format())), async {
                if status == 1 {
                    while answer_posts(&mock).is_empty() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    crate::tests::step_clock(SLACK_REQUEST_TIMEOUT).await;
                }
            });
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), 2, "{case}: {posts:?}");
            assert_eq!(
                posts[1]["text"], "I may not have delivered my answer.",
                "{case}"
            );

            let press = |thread| {
                transport
                    .replier
                    .answer_question(pressed(&transport, &posts[0], thread), routes)
            };
            assert!(press(STREAM_TS).is_none(), "{case}: another thread's press");
            let resolution = press(INBOUND_TS).expect("the press is taken");
            assert_eq!(resolution.edit["ts"], POSTED_TS, "{case}");
            let resumed = resolution
                .message
                .unwrap_or_else(|| panic!("{case}: the press resumes the task"));
            assert!(resumed.text.contains("Selected: JSON"), "{}", resumed.text);
            assert!(press(INBOUND_TS).is_none(), "{case}: a second press");
        }
    }

    #[tokio::test]
    async fn two_questions_about_one_message_each_take_their_own_press() {
        let directory = crate::tests::temporary();
        let generation = question_generation(directory.path()).await;
        let mock = spawn_slack_mock(accepting);
        let transport = asking_transport(&mock);
        for _ in 0..2 {
            let asked = transport.replier.ask(&target(), which_format()).await;
            asked.unwrap();
        }
        for post in answer_posts(&mock) {
            let press = pressed(&transport, &post, INBOUND_TS);
            let resolution = transport
                .replier
                .answer_question(press, &generation.load().routes)
                .expect("the press is taken");
            assert!(resolution.message.is_some());
        }
    }

    #[tokio::test]
    async fn a_question_slack_refused_is_dropped() {
        let directory = crate::tests::temporary();
        let generation = question_generation(directory.path()).await;
        let mock = spawn_slack_mock(first_post_answered(
            200,
            json!({ "ok": false, "error": "channel_not_found" }),
        ));
        let transport = asking_transport(&mock);
        transport
            .replier
            .ask(&target(), which_format())
            .await
            .expect_err("Slack refuses the question");
        let resolution = transport
            .replier
            .answer_question(
                pressed(&transport, &answer_posts(&mock)[0], INBOUND_TS),
                &generation.load().routes,
            )
            .expect("the press is answered");
        assert_eq!(resolution.edit["text"], "This question has lapsed.");
        assert!(resolution.message.is_none());
    }

    #[tokio::test]
    async fn a_stop_closes_a_question_slack_may_have_posted_and_its_press_says_so() {
        let directory = crate::tests::temporary();
        let mut doc = crate::tests::document(directory.path());
        doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT",
            "indicators": {"templates": {"stopped": crate::tests::HALTED}}});
        doc["routes"][0] = json!({"transport": "scientist-slack", "conversation": {"kind": "any"},
            "agent": "reviewer", "memory": {"mode": "oneShot"}});
        let (runner, routes) = crate::tests::idle_routing_loop_from(directory.path(), doc).await;
        for while_posting in [true, false] {
            let installed = Arc::new(std::sync::OnceLock::<Arc<SlackReplier>>::new());
            let driver = Arc::clone(&installed);
            let answered = first_post_answered(503, json!({ "ok": false }));
            let mock = spawn_slack_mock(move |path, body| {
                if while_posting && path == "/api/chat.postMessage" {
                    driver.get().unwrap().cancel_questions(
                        &super::CancelRequest {
                            transport: "scientist-slack".to_owned(),
                            place: crate::transport::StopPlace::Key(CONVERSATION.to_owned()),
                            subject: SUBJECT.to_owned(),
                            via: CancelVia::Button,
                        },
                        crate::transport::OwnerStop::All,
                    );
                }
                answered(path, body)
            });
            let transport = asking_transport(&mock);
            let replier = installed.get_or_init(|| Arc::clone(&transport.replier));
            replier
                .ask(&target(), which_format())
                .await
                .expect_err("Slack's answer is lost");
            if !while_posting {
                let mut dispatcher = crate::tests::Dispatcher::new(&runner, &routes).with_drivers(
                    std::collections::BTreeMap::from([(
                        "scientist-slack".to_owned(),
                        Arc::clone(&transport.replier) as Arc<dyn ChatDriver>,
                    )]),
                );
                dispatcher.dispatch(
                    &["stop".to_owned()],
                    crate::tests::owned_slack_message("stop", false),
                );
                while let Some(ended) = dispatcher.sessions.join_next().await {
                    ended.unwrap();
                }
                assert_eq!(posted_texts(&mock)[1..], [crate::tests::HALTED]);
            }
            let press = || {
                replier.answer_question(
                    pressed(&transport, &answer_posts(&mock)[0], INBOUND_TS),
                    &routes,
                )
            };
            let resolution = press().expect("the press is answered");
            assert_eq!(resolution.edit["ts"], POSTED_TS);
            assert_eq!(resolution.edit["text"], "Question cancelled.");
            assert!(resolution.message.is_none(), "{while_posting}");
            assert!(press().is_none(), "{while_posting}: a second press");
        }
    }

    #[tokio::test]
    async fn one_reply_permit_tells_the_count_every_thread_and_the_closed_question() {
        let directory = crate::tests::temporary();
        let mut doc = crate::tests::document(directory.path());
        doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        doc["routes"][0] = json!({"transport": "scientist-slack", "conversation": {"kind": "any"},
            "agent": "reviewer", "memory": {"mode": "oneShot"}});
        let (runner, routes) = crate::tests::idle_routing_loop_from(directory.path(), doc).await;
        let mut busy: Vec<_> = std::iter::from_fn(|| runner.gate.refusal()).collect();
        drop(busy.pop());
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Agent);
        let mut question = which_format();
        question.conversation.kind = ConversationKind::DirectMessage;
        question.conversation.id = DIRECT_CHANNEL.to_ascii_lowercase();
        let direct = LivenessTarget::Slack {
            channel_id: DIRECT_CHANNEL.to_owned(),
            thread_ts: INBOUND_TS.to_owned(),
            message_ts: INBOUND_TS.to_owned(),
            initiator_user_id: USER.to_owned(),
            initiator_team_id: TEAM.to_owned(),
            conversation_id: question.conversation.key(),
        };
        transport.replier.ask(&direct, question).await.unwrap();
        let build = json!({"type": "message", "channel": DIRECT_CHANNEL, "channel_type": "im",
            "user": USER, "ts": "1700000000.000800", "text": "build"});
        let build = transport
            .routable(TEAM, &build, &Span::none())
            .await
            .unwrap()
            .expect("a direct message is routable");
        let job = runner
            .jobs
            .admit(
                (
                    crate::jobs::JobOwner::of(&build),
                    build.received_at.into_std(),
                ),
                crate::wake::Anchor::for_job(&build, &crate::tests::journal_route()).unwrap(),
                None,
                Arc::from("sleep 3600"),
                &runner.shell_threads,
            )
            .expect("a free slot");
        let stop = json!({"type": "message", "channel": DIRECT_CHANNEL, "channel_type": "im",
            "user": USER, "ts": "1700000000.000900", "text": "stop"});
        let stop = transport
            .routable(TEAM, &stop, &Span::none())
            .await
            .unwrap()
            .expect("a direct message is routable");
        let mut dispatcher = crate::tests::Dispatcher::new(&runner, &routes).with_drivers(
            std::collections::BTreeMap::from([(
                "scientist-slack".to_owned(),
                Arc::clone(&transport.replier) as Arc<dyn ChatDriver>,
            )]),
        );
        dispatcher.dispatch(&["stop".to_owned()], stop);
        while let Some(ended) = dispatcher.sessions.join_next().await {
            ended.unwrap();
        }
        assert!(job.signal.is_cancelled());
        let edit = mock.body("/api/chat.update");
        assert_eq!(
            [&edit["channel"], &edit["ts"], &edit["text"]],
            [DIRECT_CHANNEL, POSTED_TS, "Question cancelled."]
        );
        let replies: Vec<_> = answer_posts(&mock)
            .into_iter()
            .skip(1)
            .map(|post| (post["thread_ts"].clone(), post["text"].clone()))
            .collect();
        assert_eq!(
            replies,
            [
                (
                    json!("1700000000.000900"),
                    json!(
                        "Stopped 1 job:\n• job 1, sleep 3600\nClosed 1 question. Anything I already did was not undone."
                    )
                ),
                (
                    json!("1700000000.000800"),
                    json!(crate::session::STOPPED_REPLY)
                ),
            ]
        );
    }

    #[tokio::test]
    async fn only_a_top_level_direct_message_or_mention_opens_a_slack_thread() {
        const TS: &str = "1700000000.000900";
        for (experience, channel, kind, thread, text, opens) in [
            (
                SlackExperience::Agent,
                DIRECT_CHANNEL,
                "im",
                None,
                "stop",
                true,
            ),
            (
                SlackExperience::Agent,
                DIRECT_CHANNEL,
                "im",
                Some(TS),
                "stop",
                true,
            ),
            (
                SlackExperience::Agent,
                DIRECT_CHANNEL,
                "im",
                Some(INBOUND_TS),
                "stop",
                false,
            ),
            (
                SlackExperience::Classic,
                DIRECT_CHANNEL,
                "im",
                None,
                "stop",
                false,
            ),
            (
                SlackExperience::Agent,
                CHANNEL,
                "channel",
                None,
                "<@B0123ABC> stop",
                true,
            ),
            (
                SlackExperience::Classic,
                CHANNEL,
                "channel",
                None,
                "<@B0123ABC> stop",
                true,
            ),
            (
                SlackExperience::Agent,
                CHANNEL,
                "channel",
                Some(INBOUND_TS),
                "<@B0123ABC> stop",
                false,
            ),
            (
                SlackExperience::Agent,
                "G0123ABC",
                "mpim",
                None,
                "<@B0123ABC> stop",
                false,
            ),
        ] {
            let mock = spawn_slack_mock(accepting);
            let mut transport = transport(&mock.base, experience);
            let mut event = json!({"type": if kind == "im" { "message" } else { "app_mention" },
                "channel": channel, "channel_type": kind, "user": USER, "ts": TS, "text": text});
            if let Some(thread) = thread {
                event["thread_ts"] = json!(thread);
            }
            let message = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .unwrap()
                .expect("the message is routable");
            assert_eq!(
                message.opens_slack_thread(),
                opens,
                "{experience:?} {event}"
            );
        }
    }

    async fn question_stopped_while_waiting_out_a_429(
        stopped_by: &str,
    ) -> (crate::progress::Delivery, SlackTransport, SlackMock) {
        use crate::progress::{ProgressPolicy, Terminal};
        let mock = spawn_slack_mock(first_post_answered(429, json!({ "ok": false })));
        let transport = asking_transport(&mock);
        let (mut policy, _sink) =
            ProgressPolicy::start(reaction_progress_inputs(&transport, INBOUND_TS));
        let (delivery, ()) =
            tokio::join!(policy.terminal(Terminal::Question(which_format())), async {
                while answer_posts(&mock).is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                transport.replier.cancel_questions(
                    &super::CancelRequest {
                        transport: "scientist-slack".to_owned(),
                        place: crate::transport::StopPlace::Key(CONVERSATION.to_owned()),
                        subject: stopped_by.to_owned(),
                        via: CancelVia::Button,
                    },
                    crate::transport::OwnerStop::All,
                );
            });
        (delivery, transport, mock)
    }

    #[tokio::test]
    async fn a_question_stopped_while_it_waits_for_slack_never_appears() {
        let (delivery, transport, mock) = question_stopped_while_waiting_out_a_429(SUBJECT).await;
        let posts = answer_posts(&mock);
        let questions = posts
            .iter()
            .filter(|post| post["blocks"][1]["type"] == "actions")
            .count();
        assert_eq!(questions, 1, "only the try Slack refused: {posts:?}");
        assert!(
            matches!(
                delivery.words,
                crate::progress::Words::Stopped { confirmed: 0 }
            ),
            "{delivery:?}"
        );
        assert_eq!(posts.len(), 2, "the stopped line follows: {posts:?}");
        assert!(transport.replier.questions.lock().entries.is_empty());
    }

    #[tokio::test]
    async fn another_persons_stop_leaves_a_question_waiting_for_slack_alone() {
        let (delivery, transport, mock) =
            question_stopped_while_waiting_out_a_429("drn:slack:user:t0123abc:uother").await;
        assert!(delivery.accepted(), "{delivery:?}");
        assert_eq!(answer_posts(&mock).len(), 2);
        assert!(matches!(
            transport
                .replier
                .questions
                .lock()
                .get(&format!("{CHANNEL}:{INBOUND_TS}:0")),
            Some(super::question::State::Open { .. })
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_question_outlasts_a_slow_post_a_429_and_another_calls_cooldown_and_its_buttons_work()
    {
        let directory = crate::tests::temporary();
        let generation = question_generation(directory.path()).await;
        for case in ["slow", "429", "cooldown"] {
            let tries = AtomicUsize::new(0);
            let mock = spawn_slack_mock(move |path, body| {
                if path == "/api/chat.postMessage" && tries.fetch_add(1, Ordering::SeqCst) == 0 {
                    match case {
                        "slow" => std::thread::sleep(Duration::from_secs(4)),
                        _ => return (429, json!({ "ok": false })),
                    }
                }
                accepting(path, body)
            });
            let transport = asking_transport(&mock);
            if case == "cooldown" {
                let (working, _) = rendered();
                ProgressMessage::post(&*transport.replier, &target(), &working, false)
                    .await
                    .expect_err("Slack throttles another call's post");
                assert!(transport.replier.pauses.until("chat.postMessage").is_some());
            }
            transport
                .replier
                .ask(&target(), which_format())
                .await
                .unwrap_or_else(|error| panic!("{case}: {error:?}"));
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), if case == "slow" { 1 } else { 2 }, "{case}");
            let press = pressed(&transport, &posts[posts.len() - 1], INBOUND_TS);
            let resumed = transport
                .replier
                .answer_question(press, &generation.load().routes)
                .and_then(|resolution| resolution.message)
                .unwrap_or_else(|| panic!("{case}: the press resumes the task"));
            assert!(resumed.text.contains("Selected: JSON"), "{}", resumed.text);
        }
    }

    #[tokio::test]
    async fn a_stop_press_is_acknowledged_by_the_envelope_and_routed_to_its_conversation() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let frame = json!({
            "type": "interactive",
            "envelope_id": "envelope-7",
            "payload": {
                "type": "block_actions",
                "team": { "id": TEAM },
                "user": { "id": USER },
                "channel": { "id": CHANNEL },
                "message": { "ts": POSTED_TS, "thread_ts": INBOUND_TS },
                "actions": [{
                    "action_id": CANCEL_ACTION_ID,
                    "value": CONVERSATION,
                }],
            },
        });

        transport
            .cancel_pressed(&frame)
            .await
            .expect("the press is acknowledged");

        let event = transport
            .pending
            .pop_front()
            .expect("the press is routed as a cancel request");
        let TransportEvent::CancelRequested(request) = event else {
            panic!("a press on the Stop button is routed as a cancel request");
        };
        assert_eq!(request.transport, "scientist-slack");
        assert_eq!(
            request.place,
            crate::transport::StopPlace::Key(CONVERSATION.to_owned())
        );
        assert_eq!(request.subject, SUBJECT);
        assert_eq!(request.via, CancelVia::Button);
        assert!(
            mock.calls().is_empty(),
            "the envelope acknowledgment is the whole acknowledgment Slack asks for"
        );
    }

    #[tokio::test]
    async fn a_press_on_another_apps_button_routes_nothing() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Classic);
        let frame = json!({
            "type": "interactive",
            "envelope_id": "envelope-8",
            "payload": {
                "type": "block_actions",
                "team": { "id": TEAM },
                "user": { "id": USER },
                "channel": { "id": CHANNEL },
                "message": { "ts": POSTED_TS, "thread_ts": INBOUND_TS },
                "actions": [{ "action_id": "other-app-stop", "value": "whatever" }],
            },
        });

        transport
            .cancel_pressed(&frame)
            .await
            .expect("another app's press is not this transport's failure");

        assert!(transport.pending.is_empty());
    }

    #[tokio::test]
    async fn an_acknowledgment_for_another_transport_reports_the_token_it_was_given() {
        let replier = replier(UNREACHABLE, SlackExperience::Classic);
        let press = CancelPress {
            target: target(),
            subject: SUBJECT.to_owned(),
            ack: AckToken::Telegram {
                callback_query_id: "9".to_owned(),
            },
        };

        let error = CancelButton::ack(&replier, &press)
            .await
            .expect_err("a token minted by another transport is a routing mistake");

        assert!(matches!(&error, TransportError::Response), "{error:?}");
    }

    #[tokio::test]
    async fn a_pressed_stop_button_names_the_conversation_the_registry_keys_on() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let (working, _) = rendered();
        let mention = json!({
            "type": "app_mention",
            "channel": CHANNEL,
            "user": USER,
            "ts": INBOUND_TS,
            "text": "<@B0123ABC> how are things?",
        });

        let message = transport
            .routable(TEAM, &mention, &Span::none())
            .await
            .expect("the mention is readable")
            .expect("the mention is routable");
        let target = message.liveness.clone().expect("a Slack message is live");
        ProgressMessage::post(&*transport.replier, &target, &working, true)
            .await
            .expect("the progress message is posted");
        let value = mock.body("/api/chat.postMessage")["blocks"][1]["elements"][0]["value"].clone();
        let frame = json!({
            "type": "interactive",
            "envelope_id": "envelope-9",
            "payload": {
                "type": "block_actions",
                "team": { "id": TEAM },
                "user": { "id": USER },
                "channel": { "id": CHANNEL },
                "message": { "ts": POSTED_TS, "thread_ts": INBOUND_TS },
                "actions": [{ "action_id": CANCEL_ACTION_ID, "value": value }],
            },
        });
        transport
            .cancel_pressed(&frame)
            .await
            .expect("the press is acknowledged");

        let TransportEvent::CancelRequested(request) = transport
            .pending
            .pop_front()
            .expect("the press is routed as a cancel request")
        else {
            panic!("a press on the Stop button is routed as a cancel request");
        };
        assert_eq!(
            request.place,
            crate::transport::StopPlace::Key(message.conversation.key()),
            "the value on the button and the key the session is registered under are one value"
        );
        assert_eq!(
            request.place,
            crate::transport::StopPlace::Key(CONVERSATION.to_owned())
        );
        assert_eq!(request.subject, SUBJECT);
        assert_eq!(request.via, CancelVia::Button);
    }

    #[tokio::test]
    async fn a_native_stop_names_the_conversation_routing_minted() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Agent);
        let mention = json!({
            "type": "app_mention",
            "channel": CHANNEL,
            "user": USER,
            "ts": INBOUND_TS,
            "text": "<@B0123ABC> how are things?",
        });

        let message = transport
            .routable(TEAM, &mention, &Span::none())
            .await
            .expect("the mention is readable")
            .expect("the mention is routable");
        let stopped = transport
            .session_stopped(
                TEAM,
                &json!({
                    "type": "agent_session_stopped",
                    "channel": CHANNEL,
                    "thread_ts": INBOUND_TS,
                    "user": USER,
                }),
            )
            .expect("the envelope is readable")
            .expect("a native stop is a cancel request");

        assert_eq!(
            stopped.place,
            crate::transport::StopPlace::Key(message.conversation.key())
        );
        assert_eq!(stopped.via, CancelVia::NativeStop);
        assert_eq!(stopped.subject, SUBJECT);
    }

    #[tokio::test]
    async fn a_mention_resolves_its_kind_through_one_bounded_conversations_info() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let mention = |channel: &str, ts: &str| {
            json!({
                "type": "app_mention",
                "channel": channel,
                "user": USER,
                "ts": ts,
                "text": "<@B0123ABC> how are things?",
            })
        };

        let direct = transport
            .routable(TEAM, &mention(DIRECT_CHANNEL, INBOUND_TS), &Span::none())
            .await
            .expect("readable")
            .expect("routable");
        let group = transport
            .routable(TEAM, &mention(GROUP_CHANNEL, POSTED_TS), &Span::none())
            .await
            .expect("readable")
            .expect("routable");
        let public = transport
            .routable(TEAM, &mention(CHANNEL, STREAM_TS), &Span::none())
            .await
            .expect("readable")
            .expect("routable");
        let again = transport
            .routable(TEAM, &mention(CHANNEL, "1700000000.000300"), &Span::none())
            .await
            .expect("readable")
            .expect("routable");

        assert_eq!(direct.conversation.kind, ConversationKind::DirectMessage);
        assert_eq!(
            group.conversation.kind,
            ConversationKind::GroupDirectMessage
        );
        assert_eq!(public.conversation.kind, ConversationKind::Channel);
        assert_eq!(again.conversation.kind, ConversationKind::Channel);
        assert_eq!(
            mock.calls().len(),
            3,
            "one lookup per conversation, not one per message: {:?}",
            mock.calls()
        );
    }

    #[tokio::test]
    async fn an_addressed_message_requires_a_verified_conversation() {
        let mock = spawn_slack_mock(|_, _| {
            (
                200,
                json!({"ok": false, "error": "team_access_not_granted"}),
            )
        });
        let mut transport = transport(&mock.base, SlackExperience::Agent);
        let mut event = json!({"type":"app_mention","channel":CHANNEL,"ts":POSTED_TS,
            "thread_ts":INBOUND_TS,"user":USER,"text":"hello"});
        for channel_type in [Value::Null, json!("unknown")] {
            event["channel_type"] = channel_type;
            assert!(
                transport
                    .routable(TEAM, &event, &Span::none())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                transport
                    .channel_kinds
                    .get(&format!("{TEAM}:{CHANNEL}"))
                    .is_none()
            );
        }
        event["channel_type"] = json!("mpim");
        let reply = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reply.conversation.kind,
            ConversationKind::GroupDirectMessage
        );
        assert_eq!(reply.conversation.thread.as_deref(), Some(INBOUND_TS));
        event["channel_type"] = Value::Null;
        assert!(
            transport
                .routable(TEAM, &event, &Span::none())
                .await
                .unwrap()
                .is_none()
        );
        event["ts"] = json!(STREAM_TS);
        let next = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.conversation.kind, ConversationKind::GroupDirectMessage);
        assert_eq!(mock.calls().len(), 2);
    }

    #[tokio::test]
    async fn a_mention_with_an_invalid_channel_id_drops_without_a_lookup() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let mention = json!({
            "type": "app_mention",
            "channel": "C0123/ABC",
            "user": USER,
            "ts": INBOUND_TS,
            "text": "how are things?",
        });

        assert!(
            transport
                .routable(TEAM, &mention, &Span::none())
                .await
                .expect("readable")
                .is_none()
        );
        assert!(mock.calls().is_empty());
    }

    #[tokio::test]
    async fn a_mention_retries_conversation_lookup_after_a_transient_failure() {
        for (status, code, cause, slack_error) in [
            (503, "service_unavailable", "response", Some("http-503")),
            (200, "internal_error", "response", Some("internal_error")),
            (429, "ratelimited", "rate-limited", None),
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let failure = Mutex::new(Some((status, json!({"ok": false, "error": code}))));
            let mock = spawn_slack_mock(move |path, body| {
                failure
                    .lock()
                    .take()
                    .unwrap_or_else(|| accepting(path, body))
            });
            let mut transport = transport(&mock.base, SlackExperience::Classic);
            let mention = json!({
                "type": "app_mention",
                "channel": CHANNEL,
                "user": USER,
                "ts": INBOUND_TS,
                "text": "how are things?",
            });

            let first = transport
                .routable(TEAM, &mention, &Span::none())
                .await
                .expect("readable");
            assert!(first.is_none(), "{status} {code}");
            let drops = capture.events_where(
                "dekopon_gatewayd::transport::slack",
                &[("event", "gateway_conversation_unresolved")],
            );
            assert_eq!(drops.len(), 1);
            assert!(matches!(
                drops[0],
                dekopon_test_support::Record::Event { level: "WARN", .. }
            ));
            assert_eq!(drops[0].field("error.type"), Some(cause));
            assert_eq!(drops[0].field("slack.error"), slack_error);
            assert_eq!(drops[0].field("slack.needed"), None);
            assert_eq!(drops[0].field("hint"), None);
            assert!(
                transport
                    .channel_kinds
                    .get(&format!("{TEAM}:{CHANNEL}"))
                    .is_none()
            );
            assert_eq!(
                transport
                    .replier
                    .pauses
                    .until("conversations.info")
                    .is_some(),
                status == 429
            );

            tokio::time::pause();
            tokio::time::advance(std::time::Duration::from_secs(2)).await;
            tokio::time::resume();
            assert!(
                transport
                    .routable(TEAM, &mention, &Span::none())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                transport
                    .routable(TEAM, &mention, &Span::none())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                mock.calls(),
                vec![
                    (
                        format!("/api/conversations.info?channel={CHANNEL}"),
                        Value::Null
                    );
                    2
                ],
                "{status} {code}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_conversation_lookup_logs_only_a_code_slack_documents() {
        // A one-word error looks like a code and can still be text Slack echoed back.
        for (code, logged) in [
            ("channel_not_found", "channel_not_found"),
            ("lunch", "[5 bytes of remote text]"),
            ("meet-me-at-noon", "[15 bytes of remote text]"),
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let mock = spawn_slack_mock(move |path, body| {
                if path.starts_with("/api/conversations.info") {
                    (200, json!({"ok": false, "error": code}))
                } else {
                    accepting(path, body)
                }
            });
            let mut transport = transport(&mock.base, SlackExperience::Classic);
            let mention = json!({
                "type": "app_mention",
                "channel": CHANNEL,
                "user": USER,
                "ts": INBOUND_TS,
                "text": "how are things?",
            });
            let routed = transport
                .routable(TEAM, &mention, &Span::none())
                .await
                .expect("readable");
            assert!(routed.is_none(), "{code}");
            let drops = capture.events_where(
                "dekopon_gatewayd::transport::slack",
                &[("event", "gateway_conversation_unresolved")],
            );
            assert_eq!(drops.len(), 1, "{code}");
            assert_eq!(drops[0].field("slack.error"), Some(logged));
            assert_eq!(
                drops[0].field("error").map(str::to_owned),
                Some(format!("chat service returned an error: {logged}"))
            );
            if code != "channel_not_found" {
                let log = capture.text();
                assert!(!log.contains(code), "{code} in {log}");
            }
        }
    }

    fn answer_target() -> ReplyTarget {
        ReplyTarget::Slack {
            channel: CHANNEL.to_owned(),
            thread_ts: Some(INBOUND_TS.to_owned()),
        }
    }

    fn footed(text: &str) -> OutboundReply {
        OutboundReply::text(text).with_footer(Some(crate::progress::Footer::new(
            &["model-a".into()],
            1,
            Duration::from_secs(7),
        )))
    }

    async fn send_answer(
        endpoint: &str,
        reply: &OutboundReply,
        stop: &dekopon_process::CancelSignal,
    ) -> Result<(), TransportError> {
        let replier = replier(endpoint, SlackExperience::Classic);
        let mut receipt = Receipt::of(reply);
        let result = ChatDriver::text_posts(&replier, reply)
            .expect("a text answer posts as text")
            .send_into(&answer_target(), stop, &mut Sent::new(&mut receipt))
            .await;
        if let Err(error) = &result {
            assert_eq!(receipt.confirmed(), 0);
            assert_eq!(receipt.rest(), Attempt::from(error.fate()));
        }
        result
    }

    fn table(rows: usize, cell: usize) -> String {
        let mut table = "| left | right |\n| --- | --- |\n".to_owned();
        for row in 0..rows {
            let fill = char::from(b'a' + u8::try_from(row % 26).unwrap());
            let cell = fill.to_string().repeat(cell);
            table.push_str(&format!("| {cell} | {cell} |\n"));
        }
        table
    }

    fn table_cell_chars(markdown: &str) -> usize {
        markdown
            .lines()
            .filter(|line| line.starts_with('|') && !line.starts_with("| ---"))
            .flat_map(|line| line.split('|'))
            .map(|cell| cell.trim().chars().count())
            .sum()
    }

    fn answer_posts(mock: &SlackMock) -> Vec<Value> {
        mock.calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .map(|(_, body)| body)
            .collect()
    }

    fn holds_table_block(post: &Value) -> bool {
        block_types(post).contains(&"table")
    }

    fn holds_markdown_table(post: &Value) -> bool {
        post["blocks"][0]["text"]
            .as_str()
            .is_some_and(|text| text.lines().any(|line| line.starts_with('|')))
    }

    fn block_types(post: &Value) -> Vec<&str> {
        post["blocks"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|block| block["type"].as_str().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn tables_go_in_ordered_parts_within_the_cell_limit_without_cutting_a_row() {
        for cell in [250, 273] {
            let text = format!(
                "Intro.\n\n{}\nBetween.\n\n{}\nOutro.\n",
                table(11, cell),
                table(11, cell)
            );
            let mock = spawn_slack_mock(accepting);
            send_answer(&mock.base, &footed(&text), &CancelSignal::never())
                .await
                .unwrap();
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), 2, "cell width {cell}");
            let mut received = String::new();
            for (index, post) in posts.iter().enumerate() {
                let markdown = post["text"].as_str().unwrap();
                assert!(holds_table_block(post), "{post}");
                assert!(markdown.chars().count() <= 12_000);
                assert!(table_cell_chars(markdown) <= 10_000, "cell width {cell}");
                assert!(
                    markdown
                        .lines()
                        .filter(|line| line.starts_with('|'))
                        .all(|line| line.ends_with('|')),
                    "a cut fell inside a row"
                );
                let footed = post["blocks"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|block| block["type"] == "context");
                assert_eq!(footed, index + 1 == posts.len());
                received.push_str(post["text"].as_str().unwrap());
            }
            assert_eq!(received, text);
        }
        assert!(table_cell_chars(&format!("{}{}", table(11, 273), table(11, 273))) > 12_000);
        assert!(
            format!(
                "Intro.\n\n{}\nBetween.\n\n{}\nOutro.\n",
                table(11, 250),
                table(11, 250)
            )
            .chars()
            .count()
                < 12_000,
            "the narrower case is cut by the cell limit alone"
        );
    }

    #[tokio::test]
    async fn a_table_that_fits_a_part_is_not_cut_across_two() {
        let text = format!("{}\n\n{}", "x".repeat(9_000), table(10, 200));
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &footed(&text), &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0]["text"], format!("{}\n\n", "x".repeat(9_000)));
        assert_eq!(posts[1]["text"], table(10, 200));
    }

    #[tokio::test]
    async fn a_short_answer_with_two_small_tables_goes_as_one_post() {
        let text = format!(
            "{}\n{}\n{}",
            "x".repeat(2_900),
            table(3, 10),
            "y".repeat(2_900)
        );
        let text = format!("{text}\n{}", table(3, 10));
        assert!((6_000..6_200).contains(&text.chars().count()));
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &footed(&text), &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["text"], text.as_str());
        assert_eq!(
            block_types(&posts[0]),
            ["markdown", "table", "markdown", "table", "context"]
        );
    }

    fn raw(text: &str) -> Value {
        json!({ "type": "raw_text", "text": text })
    }

    #[tokio::test]
    async fn a_table_between_text_is_sent_as_a_wrapped_table_block() {
        let text = "Compared:\n\n\
            | Option | Notes | Cost |\n\
            | :-- | :-: | --: |\n\
            | [A](https://example.com/a) | run `x` **now** | 10 |\n\
            | b\\|c | |\n\
            | d | e | 2 | extra |\n\
            \nPick A.";
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &footed(text), &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["text"], text);
        assert_eq!(
            block_types(&posts[0]),
            ["markdown", "table", "markdown", "context"]
        );
        let blocks = &posts[0]["blocks"];
        assert_eq!(blocks[0]["text"], "Compared:\n\n");
        assert_eq!(blocks[2]["text"], "\nPick A.");
        assert_eq!(
            blocks[1]["column_settings"],
            json!([
                { "is_wrapped": true, "align": "left" },
                { "is_wrapped": true, "align": "center" },
                { "is_wrapped": true, "align": "right" },
            ])
        );
        let rich = |elements: Value| {
            json!({ "type": "rich_text", "elements": [
                { "type": "rich_text_section", "elements": elements }
            ]})
        };
        assert_eq!(
            blocks[1]["rows"],
            json!([
                [raw("Option"), raw("Notes"), raw("Cost")],
                [
                    rich(json!([{"type": "link", "url": "https://example.com/a", "text": "A"}])),
                    rich(json!([
                        {"type": "text", "text": "run "},
                        {"type": "text", "text": "x", "style": {"code": true}},
                        {"type": "text", "text": " "},
                        {"type": "text", "text": "now", "style": {"bold": true}},
                    ])),
                    raw("10"),
                ],
                [raw("b|c"), raw(" "), raw(" ")],
                [raw("d"), raw("e"), raw("2")],
            ])
        );
    }

    #[tokio::test]
    async fn two_tables_with_nothing_between_them_have_no_empty_block_between() {
        let text = format!("{}\n{}", table(1, 2), table(2, 3));
        let mock = spawn_slack_mock(accepting);
        send_answer(
            &mock.base,
            &OutboundReply::text(&text),
            &CancelSignal::never(),
        )
        .await
        .unwrap();
        let posts = answer_posts(&mock);
        assert_eq!(posts.len(), 1);
        assert_eq!(block_types(&posts[0]), ["table", "table"]);
        for (block, rows) in [(0, 2), (1, 3)] {
            let block = &posts[0]["blocks"][block];
            assert_eq!(block["rows"].as_array().unwrap().len(), rows);
        }
    }

    #[tokio::test]
    async fn a_table_shown_inside_a_code_fence_stays_in_its_markdown_block() {
        let text = format!("```\n{}```\n", table(2, 3));
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &footed(&text), &CancelSignal::never())
            .await
            .unwrap();
        assert_eq!(
            block_types(&answer_posts(&mock)[0]),
            ["markdown", "context"]
        );
    }

    #[tokio::test]
    async fn a_refused_table_block_is_sent_once_more_as_a_markdown_table() {
        for (code, logged) in [
            ("invalid_blocks", "invalid_blocks"),
            ("no_such_table", "[13 bytes of remote text]"),
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let text = format!("Before.\n\n{}\nAfter.", table(2, 5));
            let mock = spawn_slack_mock(move |path, body| {
                if path == "/api/chat.postMessage" && holds_table_block(body) {
                    (200, json!({"ok": false, "error": code}))
                } else {
                    accepting(path, body)
                }
            });
            send_answer(&mock.base, &footed(&text), &CancelSignal::never())
                .await
                .unwrap();
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), 2, "{code}");
            assert!(holds_table_block(&posts[0]));
            assert_eq!(block_types(&posts[1]), ["markdown", "context"]);
            assert_eq!(posts[1]["blocks"][0]["text"], text.as_str());
            let refused = capture.events_where(
                "dekopon_gatewayd::transport::slack",
                &[("event", "gateway_slack_table_refused")],
            );
            assert_eq!(refused.len(), 1);
            assert_eq!(refused[0].field("slack.error"), Some(logged));
        }
    }

    #[tokio::test]
    async fn a_rate_limited_table_is_not_sent_in_another_form() {
        for (status, code, tries) in [
            (200, "ratelimited", 1),
            (200, "rate_limited", 1),
            (200, "message_limit_exceeded", 1),
            (429, "ratelimited", 2),
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let mock = spawn_slack_mock(move |path, body| match path {
                "/api/chat.postMessage" => (status, json!({"ok": false, "error": code})),
                _ => accepting(path, body),
            });
            let waits = async {
                for _ in 1..tries {
                    let limited = &[("event", "gateway_reply_rate_limited")];
                    crate::tests::wait_for_events(&capture, limited, 1).await;
                    crate::tests::step_clock(super::DEFAULT_PROGRESS_COOLDOWN).await;
                }
            };
            let (reply, stop) = (footed(&table(2, 5)), CancelSignal::never());
            let (sent, ()) = tokio::join!(send_answer(&mock.base, &reply, &stop), waits);
            sent.unwrap_err();
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), tries, "{status} {code}");
            assert!(posts.iter().all(holds_table_block));
        }
    }

    async fn edit_answer(
        mock: &SlackMock,
        text: &str,
    ) -> Result<Value, dekopon_agent::attachment::MessageError> {
        let replier = replier(&mock.base, SlackExperience::Classic);
        replier.remember_posted(CHANNEL, None, INBOUND_TS);
        replier
            .act_on_message(
                &ReplyTarget::Slack {
                    channel: CHANNEL.to_owned(),
                    thread_ts: None,
                },
                dekopon_agent::attachment::MessageAction::Edit {
                    ts: INBOUND_TS,
                    text,
                },
            )
            .await
    }

    fn edits(mock: &SlackMock) -> Vec<Value> {
        mock.calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.update")
            .map(|(_, body)| body)
            .collect()
    }

    #[tokio::test]
    async fn an_edit_whose_table_block_is_refused_is_made_with_a_markdown_table() {
        for code in ["invalid_blocks", "no_such_table"] {
            let mock = spawn_slack_mock(move |path, body| {
                if path == "/api/chat.update" && holds_table_block(body) {
                    (200, json!({"ok": false, "error": code}))
                } else {
                    accepting(path, body)
                }
            });
            let text = format!("Now:\n\n{}", table(2, 5));
            edit_answer(&mock, &text).await.unwrap();
            let edits = edits(&mock);
            assert_eq!(edits.len(), 2, "{code}");
            assert_eq!(block_types(&edits[0]), ["markdown", "table"]);
            assert_eq!(block_types(&edits[1]), ["markdown"]);
            assert_eq!(edits[1]["blocks"][0]["text"], text.as_str());
            assert_eq!(edits[1]["text"], text.as_str());
        }
    }

    #[tokio::test]
    async fn an_edit_that_is_throttled_unclear_or_without_a_table_block_is_sent_once() {
        for (text, status, code) in [
            (table(2, 5), 429, "ratelimited"),
            (table(2, 5), 200, "internal_error"),
            (table(2, 5), 503, "service_unavailable"),
            (table(101, 3), 200, "invalid_blocks"),
            ("No table.".to_owned(), 200, "invalid_blocks"),
        ] {
            let mock = spawn_slack_mock(move |path, body| match path {
                "/api/chat.update" => (status, json!({"ok": false, "error": code})),
                _ => accepting(path, body),
            });
            let error = edit_answer(&mock, &text).await.unwrap_err();
            if code == "internal_error" || status == 503 {
                assert!(
                    matches!(
                        error,
                        dekopon_agent::attachment::MessageError::Unclear { cause: "service" }
                    ),
                    "{error:?}"
                );
            }
            assert_eq!(edits(&mock).len(), 1, "{status} {code}");
        }
    }

    #[tokio::test]
    async fn a_table_refused_in_place_of_the_progress_message_is_posted_afresh_once() {
        let mock = spawn_slack_mock(|path, body| {
            if holds_table_block(body) {
                (200, json!({"ok": false, "error": "no_such_table"}))
            } else {
                accepting(path, body)
            }
        });
        let text = format!("Costs:\n\n{}", table(2, 5));
        let delivery = finish_after_progress(
            &mock,
            crate::session::SessionCancellation::new(),
            crate::progress::Terminal::Answered(OutboundReply::text(&text)),
        )
        .await;
        assert!(delivery.accepted(), "{delivery:?}");
        assert!(edits(&mock).iter().any(holds_table_block));
        let landed: Vec<_> = answer_posts(&mock)
            .into_iter()
            .filter(|post| post["text"] == text.as_str() && !holds_table_block(post))
            .collect();
        assert_eq!(landed.len(), 1);
        assert_eq!(block_types(&landed[0]), ["markdown"]);
    }

    #[tokio::test]
    async fn an_answer_shared_with_files_keeps_its_table_in_markdown() {
        let mock = spawn_files_mock(|_, _| None);
        let mut reply = footed(&format!("Costs:\n\n{}", table(2, 5)));
        reply.images = two_kittens().images;
        let text = reply.text.clone();
        ChatDriver::reply(
            &replier(&mock.base, SlackExperience::Classic),
            &answer_target(),
            reply,
        )
        .await
        .unwrap();
        assert_eq!(shares(&mock), 1);
        assert!(answer_posts(&mock).is_empty());
        let share = mock.body("/api/files.completeUploadExternal");
        let blocks: Value = serde_json::from_str(share["blocks"].as_str().unwrap()).unwrap();
        assert_eq!(
            block_types(&json!({ "blocks": blocks })),
            ["markdown", "context"]
        );
        assert_eq!(blocks[0]["text"], text.as_str());
    }

    const SHARE: &str = "/api/files.completeUploadExternal";

    fn share_bodies(mock: &SlackMock) -> Vec<Value> {
        mock.calls()
            .into_iter()
            .filter(|(path, _)| path == SHARE)
            .map(|(_, body)| body)
            .collect()
    }

    fn shared_text(share: &Value) -> Option<String> {
        if let Some(blocks) = share["blocks"].as_str() {
            let blocks: Value = serde_json::from_str(blocks).unwrap();
            return Some(blocks[0]["text"].as_str().unwrap_or_default().to_owned());
        }
        share["initial_comment"].as_str().map(str::to_owned)
    }

    fn footers(mock: &SlackMock) -> usize {
        answer_posts(mock)
            .iter()
            .filter(|post| block_types(post).contains(&"context"))
            .count()
    }

    #[tokio::test]
    async fn files_beside_a_text_too_big_to_share_arrive_after_the_text_goes_its_own_way() {
        let long = "word ".repeat(2_600);
        let rows = format!("Here it is:\n\n{}", table(101, 3));
        for (case, reply) in [
            ("long", footed(&long)),
            ("long without a footer", OutboundReply::text(&long)),
            ("table", footed(&rows)),
        ] {
            let alone = spawn_slack_mock(accepting);
            send_answer(&alone.base, &reply, &CancelSignal::never())
                .await
                .unwrap();
            let mock = spawn_files_mock(|path, body| {
                let text = shared_text(body).filter(|_| path == SHARE)?;
                let code = if text.chars().count() > super::MARKDOWN_MAX_CHARS {
                    "msg_too_long"
                } else if text.lines().filter(|line| line.starts_with('|')).count() > 102 {
                    "invalid_blocks"
                } else {
                    return None;
                };
                Some((200, json!({ "ok": false, "error": code })))
            });
            ChatDriver::reply(
                &replier(&mock.base, SlackExperience::Classic),
                &answer_target(),
                OutboundReply {
                    images: vec![png()],
                    ..reply
                },
            )
            .await
            .unwrap_or_else(|error| panic!("{case}: {error:?}, {:?}", posted_texts(&mock)));
            assert_eq!(posted_texts(&mock), posted_texts(&alone), "{case}");
            assert_eq!(footers(&mock), footers(&alone), "{case}");
            assert_eq!(
                share_bodies(&mock),
                [json!({
                    "files": [{ "id": "F0123", "title": "asset-1.png" }],
                    "channel_id": CHANNEL,
                    "thread_ts": INBOUND_TS,
                })],
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn files_whose_text_slack_refuses_are_shared_again_without_it_and_uploaded_once() {
        for code in [
            "msg_too_long",
            "invalid_blocks",
            "invalid_blocks_format",
            "msg_blocks_too_long",
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let mock = spawn_files_mock(move |path, body| {
                (path == SHARE && shared_text(body).is_some())
                    .then(|| (200, json!({ "ok": false, "error": code })))
            });
            let delivery = Delivery::send(
                &replier(&mock.base, SlackExperience::Classic),
                &answer_target(),
                two_kittens(),
            )
            .await;
            assert!(delivery.accepted(), "{code}: {delivery:?}");
            assert_eq!(delivery.files, [Attempt::Confirmed; 2], "{code}");
            assert_eq!(delivery.owed, None, "{code}");
            assert_eq!(posted_texts(&mock), ["Two kittens."], "{code}");
            assert_eq!(footers(&mock), 1, "{code}");
            let shares = share_bodies(&mock);
            assert_eq!(shares.len(), 2, "{code}");
            assert_eq!(shares[0]["files"], shares[1]["files"], "{code}");
            assert_eq!(shared_text(&shares[1]), None, "{code}");
            let uploads = mock
                .calls()
                .iter()
                .filter(|(path, _)| path == "/upload")
                .count();
            assert_eq!(uploads, 2, "{code}: each file once");
            let events = |event| {
                capture.events_where("dekopon_gatewayd::transport::slack", &[("event", event)])
            };
            assert!(
                events("gateway_reply_attachment_failed").is_empty(),
                "{code}"
            );
            let apart = events("gateway_slack_share_text_refused");
            assert_eq!(apart.len(), 1, "{code}");
            assert_eq!(apart[0].field("slack.error"), Some(code));
        }
    }

    #[tokio::test]
    async fn files_that_fail_after_their_text_landed_are_named_in_one_line() {
        use dekopon_agent::attachment::PostError;
        let long = "word ".repeat(2_600);
        for (failed_upload, error, line) in [
            (
                false,
                "access_denied",
                "Not attached: asset-1.png, asset-2.png",
            ),
            (true, "access_denied", "Not attached: asset-2.png"),
            (
                false,
                "internal_error",
                "I may not have attached: asset-1.png, asset-2.png.",
            ),
        ] {
            let case = format!("{failed_upload} {error}");
            let described = AtomicUsize::new(0);
            let mock = spawn_files_mock(move |path, _| {
                let fails = path == SHARE
                    || (failed_upload
                        && path == "/api/files.getUploadURLExternal"
                        && described.fetch_add(1, Ordering::SeqCst) == 0);
                fails.then(|| (200, json!({ "ok": false, "error": error })))
            });
            let replier = replier(&mock.base, SlackExperience::Classic);
            let reply = || OutboundReply {
                images: two_kittens().images,
                ..footed(&long)
            };
            let delivery = Delivery::send(&replier, &answer_target(), reply()).await;
            let unclear = error == "internal_error";
            let attempt = if unclear {
                Attempt::Unconfirmed
            } else {
                Attempt::Refused
            };
            assert!(delivery.accepted(), "{case}: {delivery:?}");
            assert_eq!(delivery.files, [attempt; 2], "{case}");
            assert_eq!(delivery.owed, None, "{case}");
            let texts = posted_texts(&mock);
            let (last, answer) = texts.split_last().unwrap();
            assert_eq!(last, line, "{case}");
            let mut whole = long.clone();
            if failed_upload {
                whole.push_str("\n\nNot attached: asset-1.png");
            }
            assert_eq!(answer.concat(), whole, "{case}");
            assert_eq!(footers(&mock), 1, "{case}");
            assert_eq!(shares(&mock), 1, "{case}: never shared again");
            let posted = replier
                .post_now(
                    &answer_target(),
                    reply(),
                    &CancelSignal::never(),
                    &mut Sent::new(&mut Receipt::default()),
                )
                .await
                .expect_err("the files are missing");
            assert_eq!(
                matches!(posted, PostError::FilesUnclear),
                unclear,
                "{case}: {posted:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_stop_after_slack_refuses_the_shared_text_sends_nothing_more() {
        use dekopon_agent::attachment::PostError;
        for (stopped_at, posts) in [(SHARE, 0), ("/api/chat.postMessage", 1)] {
            let (capture, _guard) = crate::tests::capture_spans();
            let (handle, stop) = CancelSignal::pair();
            let mock = spawn_files_mock(move |path, _| {
                if path == stopped_at {
                    handle.cancel();
                }
                (path == SHARE).then(|| (200, json!({ "ok": false, "error": "invalid_blocks" })))
            });
            let mut receipt = Receipt::default();
            let mut sent = Sent::new(&mut receipt);
            let stopped = replier(&mock.base, SlackExperience::Classic)
                .post_now(&answer_target(), two_kittens(), &stop, &mut sent)
                .await
                .unwrap_err();
            // Only a partial post keeps its landed text in the turn's record.
            let expected = match posts {
                0 => matches!(&stopped, PostError::Stopped),
                _ => matches!(&stopped, PostError::Partial { failed } if *failed == [0, 1]),
            };
            assert!(expected, "{stopped_at}: {stopped:?}");
            let failures = capture.events_where(
                "dekopon_gatewayd::transport::slack",
                &[
                    ("event", "gateway_slack_post_failed"),
                    ("error.type", "answer-stopped"),
                ],
            );
            assert_eq!(failures.len(), 1, "{stopped_at}");
            assert_eq!(sent.receipt.files(), [Attempt::Held; 2]);
            assert_eq!(sent.receipt.take_files_line(), None);
            assert_eq!(posted_texts(&mock).len(), posts, "{stopped_at}");
            assert_eq!(shares(&mock), 1, "{stopped_at}");
        }
    }

    #[tokio::test]
    async fn a_post_stopped_between_its_messages_is_unclear_once_one_has_landed() {
        use dekopon_agent::attachment::PostError;
        for files in [0, 1] {
            for landed in [0, 1] {
                let case = format!("{files} files, {landed} landed");
                let (handle, stop) = CancelSignal::pair();
                let posted = AtomicUsize::new(0);
                let mock = spawn_files_mock(move |path, _| {
                    let limited = path == "/api/chat.postMessage"
                        && posted.fetch_add(1, Ordering::SeqCst) == landed;
                    limited.then(|| {
                        handle.cancel();
                        (429, json!({ "ok": false, "error": "ratelimited" }))
                    })
                });
                let reply =
                    OutboundReply::with_images(table(105, 20), (0..files).map(|_| png()).collect());
                let mut receipt = Receipt::default();
                let mut sent = Sent::new(&mut receipt);
                let stopped = replier(&mock.base, SlackExperience::Classic)
                    .post_now(&answer_target(), reply, &stop, &mut sent)
                    .await
                    .unwrap_err();
                let expected = match landed {
                    0 => matches!(&stopped, PostError::Stopped),
                    _ => matches!(
                        &stopped,
                        PostError::Unclear {
                            cause: "answer-stopped",
                        }
                    ),
                };
                assert!(expected, "{case}: {stopped:?}");
                assert_eq!(sent.receipt.files(), vec![Attempt::Held; files], "{case}");
                assert_eq!(sent.messages.len(), landed, "{case}");
                assert_eq!(answer_posts(&mock).len(), landed + 1, "{case}");
                assert_eq!(shares(&mock), 0, "{case}");
            }
        }
    }

    #[tokio::test]
    async fn an_unclear_post_says_whether_its_files_may_have_arrived() {
        use dekopon_agent::attachment::PostError;
        const POST: &str = "/api/chat.postMessage";
        let refused = || (200, json!({ "ok": false, "error": "access_denied" }));
        let long = "word ".repeat(2_600);
        for (case, text, share, post, shared, files) in [
            (
                "text lost before the share",
                &*long,
                None,
                0,
                0,
                Attempt::Held,
            ),
            (
                "text lost after a refused share",
                "Two kittens.",
                Some(refused()),
                0,
                1,
                Attempt::Refused,
            ),
            (
                "share lost with its text",
                "Two kittens.",
                Some((0, Value::Null)),
                200,
                1,
                Attempt::Unconfirmed,
            ),
        ] {
            let mock = spawn_files_mock(move |path, _| match path {
                SHARE => share.clone(),
                POST if post == 0 => Some((0, Value::Null)),
                _ => None,
            });
            let reply = OutboundReply {
                images: two_kittens().images,
                ..OutboundReply::text(text)
            };
            let mut receipt = Receipt::default();
            let unclear = replier(&mock.base, SlackExperience::Classic)
                .post_now(
                    &answer_target(),
                    reply,
                    &CancelSignal::never(),
                    &mut Sent::new(&mut receipt),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(&unclear, PostError::Unclear { cause: "request" }),
                "{case}: {unclear:?}"
            );
            assert_eq!(receipt.files(), [files; 2], "{case}");
            assert_eq!(shares(&mock), shared, "{case}");
        }
    }

    #[tokio::test]
    async fn a_slack_command_leaves_no_second_file_notice_after_a_deadline_or_refusal() {
        use crate::tests::{
            ModelScript, answer, message, model_config, posts::photo_post, route, runner,
            script_call, step_clock, stub_broker_assets, temporary, tool_message,
        };
        use dekopon_agent::attachment::PostService;

        const LINE: &str = "Not attached: asset-1.png";
        for (status, expected) in [
            (1, "Slack delivery unclear (deadline)"),
            (403, "Slack confirmed the post except for file indices [0]"),
        ] {
            let (received, notice) = CancelSignal::pair();
            let held = notice.clone();
            let mock = spawn_files_mock(move |path, body| match path {
                SHARE if body["initial_comment"] == "update" => {
                    Some((200, json!({"ok": false, "error": "msg_too_long"})))
                }
                SHARE => Some((200, json!({"ok": false, "error": "access_denied"}))),
                "/api/chat.postMessage" if body["text"] == LINE && !held.is_cancelled() => {
                    received.cancel();
                    Some((status, json!({"ok": false, "error": "access_denied"})))
                }
                _ => None,
            });
            let directory = temporary();
            let (replies, script) = photo_post(PostService::Slack, 1);
            let (broker, _) = stub_broker_assets(directory.path(), replies).await;
            let model = ModelScript::new([script_call(&script), answer("done")]);
            let mut inbound = message("Send an update");
            inbound.transport_kind = ChatTransportKind::Slack;
            inbound.reply = answer_target();
            let mut route = route(model_config());
            route.script_timeout = Duration::from_secs(5);
            let session = crate::session::run_session(
                runner(broker, Arc::clone(&model), 1),
                route,
                inbound,
                Arc::new(replier(&mock.base, SlackExperience::Classic)),
            );
            tokio::join!(session, async {
                tokio::time::timeout(Duration::from_secs(10), notice.cancelled())
                    .await
                    .expect("Slack received the separate notice");
                if status == 1 {
                    step_clock(Duration::from_secs(6)).await;
                }
            });
            let tool = tool_message(&model, 1);
            assert!(tool.contains(expected), "{tool}");
            let shares = share_bodies(&mock);
            assert_eq!(shares.len(), 2);
            assert_eq!(shares[0]["initial_comment"], "update");
            assert!(shares[1].get("initial_comment").is_none());
            assert_eq!(shares[0]["files"], shares[1]["files"]);
            assert_eq!(posted_texts(&mock), ["update", LINE, "done"], "{expected}");
        }
    }

    #[tokio::test]
    async fn a_post_cut_off_while_slack_holds_its_share_may_have_sent_its_files() {
        const DESCRIBE: &str = "/api/files.getUploadURLExternal";
        for (held, refuse_first, files) in [
            (DESCRIBE, false, [Attempt::Held; 2]),
            (SHARE, false, [Attempt::Unconfirmed; 2]),
            (SHARE, true, [Attempt::Refused, Attempt::Unconfirmed]),
        ] {
            let (reached, holding) = CancelSignal::pair();
            let refuse = AtomicBool::new(refuse_first);
            let mock = spawn_files_mock(move |path, _| {
                if path == DESCRIBE && refuse.swap(false, Ordering::SeqCst) {
                    return Some((200, json!({"ok": false, "error": "access_denied"})));
                }
                (path == held).then(|| {
                    reached.cancel();
                    (1, Value::Null)
                })
            });
            let mut receipt = Receipt::default();
            let mut sent = Sent::new(&mut receipt);
            let replier = replier(&mock.base, SlackExperience::Classic);
            let (target, stop) = (answer_target(), CancelSignal::never());
            tokio::select! {
                posted = replier.post_now(&target, two_kittens(), &stop, &mut sent) => {
                    panic!("{held}: {posted:?}")
                }
                () = holding.cancelled() => {}
            }
            assert_eq!(sent.receipt.files(), files, "{held}");
        }
    }

    #[test]
    fn table_dimensions_include_the_header_in_both_forms() {
        for (rows, columns, error) in [
            (100, 20, None),
            (101, 20, Some("invalid_blocks")),
            (100, 21, Some("invalid_blocks")),
        ] {
            let row = vec![raw("x"); columns];
            let line = format!("{}|\n", "|x".repeat(columns));
            let text = format!(
                "{line}{}|\n{}",
                "|---".repeat(columns),
                line.repeat(rows - 1)
            );
            for block in [
                json!({"type": "table", "rows": vec![row; rows]}),
                json!({"type": "markdown", "text": text}),
            ] {
                let (status, reply) =
                    accepting("/api/chat.postMessage", &json!({"blocks": [block]}));
                assert_eq!(status, 200);
                assert_eq!(reply["ok"], error.is_none());
                assert_eq!(reply["error"], json!(error));
            }
        }
    }

    #[tokio::test]
    async fn a_table_at_the_row_limit_keeps_its_formatting() {
        let mock = spawn_slack_mock(accepting);
        let text = table(super::TABLE_MAX_ROWS - 1, 1);
        send_answer(&mock.base, &footed(&text), &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        let last = posts.last().expect("the table is posted");
        assert!(holds_table_block(last) || holds_markdown_table(last));
    }

    #[tokio::test]
    async fn a_table_over_the_row_limit_is_sent_plain_without_a_refusal_first() {
        let (capture, _guard) = crate::tests::capture_spans();
        let text = format!("Here it is:\n\n{}", table(101, 3));
        let reply = footed(&text);
        let replier = replier(UNREACHABLE, SlackExperience::Classic);
        let posts = ChatDriver::text_posts(&replier, &reply).unwrap();
        assert!(!posts.fits_update(), "the edit in place would carry blocks");
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &reply, &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        let mut received = String::new();
        for post in &posts {
            assert!(post.get("blocks").is_none(), "{post}");
            assert_eq!(post["mrkdwn"], false, "{post}");
            let text = post["text"].as_str().unwrap();
            assert!(text.chars().count() <= 4_000);
            received.push_str(text);
        }
        assert_eq!(
            received.strip_suffix(super::FORMATTING_DROPPED),
            Some(format!("{text}\n\n").as_str())
        );
        let chosen = capture.events_where(
            "dekopon_gatewayd::transport::slack",
            &[("event", "gateway_slack_answer_plain")],
        );
        assert_eq!(chosen.len(), 1);
        assert_eq!(chosen[0].field("error.type"), Some("table-limits"));
    }

    #[tokio::test]
    async fn a_text_bounded_to_one_message_is_one_post_even_as_plain_text() {
        for (long, refused) in [
            (table(101, 30), false),
            ("x".repeat(8_000), true),
            ("x".repeat(8_000), false),
        ] {
            let mock = spawn_slack_mock(move |path, body| {
                if refused && body.get("blocks").is_some() {
                    (200, json!({"ok": false, "error": "invalid_blocks"}))
                } else {
                    accepting(path, body)
                }
            });
            let text = answer_target().bound_to_one_message(&long);
            assert!(text.contains("truncated by the gateway"), "{text}");
            let reply = OutboundReply::text(text.clone());
            send_answer(&mock.base, &reply, &CancelSignal::never())
                .await
                .unwrap();
            let posts = answer_posts(&mock);
            assert_eq!(posts.len(), 1 + usize::from(refused));
            let landed = posts.last().unwrap()["text"].as_str().unwrap();
            assert!(landed.starts_with(&text), "{landed}");
        }
    }

    #[tokio::test]
    async fn a_refused_table_reaches_the_person_as_plain_text() {
        let (capture, _guard) = crate::tests::capture_spans();
        let text = format!(
            "{}\n\n{}\n{}\n",
            "Before the table. ".repeat(300),
            table(5, 20),
            "After the table. ".repeat(200)
        );
        let mock = spawn_slack_mock(|path, body| {
            if path == "/api/chat.postMessage" && body.get("blocks").is_some() {
                (200, json!({"ok": false, "error": "no_such_table"}))
            } else {
                accepting(path, body)
            }
        });
        send_answer(&mock.base, &footed(&text), &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        assert!(holds_table_block(&posts[0]));
        assert!(holds_markdown_table(&posts[1]));
        let mut received = String::new();
        for post in &posts[2..] {
            assert!(post.get("blocks").is_none());
            assert_eq!(post["mrkdwn"], false, "{post}");
            let text = post["text"].as_str().unwrap();
            assert!(text.chars().count() <= 4_000);
            received.push_str(text);
        }
        assert!(posts.len() > 4, "the plain text needs several posts");
        let received = received
            .strip_suffix(super::FORMATTING_DROPPED)
            .expect("the dropped-formatting line comes last");
        assert_eq!(received.trim_end(), text.trim_end());
        let fallback = capture.events_where(
            "dekopon_gatewayd::transport::slack",
            &[("event", "gateway_slack_answer_plain")],
        );
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].field("error.type"), Some("refused"));
        assert_eq!(
            fallback[0].field("slack.error"),
            Some("[13 bytes of remote text]")
        );
    }

    #[tokio::test]
    async fn msg_blocks_too_long_is_logged_as_slacks_own_code() {
        let mock = spawn_slack_mock(|path, body| match path {
            "/api/chat.postMessage" => (
                200,
                json!({"ok": false, "error": "msg_blocks_too_long",
                    "response_metadata": {"messages": ["[ERROR] echoed text"]}}),
            ),
            _ => accepting(path, body),
        });
        let (capture, _guard) = crate::tests::capture_spans();
        let error = send_answer(&mock.base, &footed("Answer."), &CancelSignal::never())
            .await
            .unwrap_err();
        assert_eq!(error.fate(), super::PostFate::Refused);
        let logged = dekopon_core::cause_chain(&error);
        assert!(logged.ends_with("msg_blocks_too_long"), "{logged}");
        assert!(!logged.contains("bytes of remote text"), "{logged}");
        let posts = answer_posts(&mock);
        assert_eq!(posts.len(), 2, "one formatted try, then one plain one");
        assert!(posts[1].get("blocks").is_none());
        let log = capture.text();
        assert!(!log.contains("echoed text"), "{log}");
        assert!(log.contains("[19 bytes of remote text]"), "{log}");
    }

    const RETRIED: &[(&str, &str)] = &[("event", "gateway_slack_post_retried")];

    #[tokio::test]
    async fn a_post_that_never_reached_slack_is_tried_again() {
        let (capture, _guard) = crate::tests::capture_spans();
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reserved.local_addr().unwrap();
        drop(reserved);
        let endpoint = format!("http://{address}");
        let waits = async {
            crate::tests::wait_for_events(&capture, RETRIED, 1).await;
            crate::tests::step_clock(Duration::from_secs(1)).await;
            crate::tests::wait_for_events(&capture, RETRIED, 2).await;
            let mock = serve_slack_mock(std::net::TcpListener::bind(address).unwrap(), accepting);
            crate::tests::step_clock(Duration::from_secs(2)).await;
            mock
        };
        let (reply, stop) = (footed("Answer."), CancelSignal::never());
        let (sent, mock) = tokio::join!(send_answer(&endpoint, &reply, &stop), waits);
        sent.unwrap();
        assert_eq!(answer_posts(&mock).len(), 1);
        let retried = capture.events_where(
            "dekopon_gatewayd::transport::slack",
            &[("event", "gateway_slack_post_retried")],
        );
        assert_eq!(retried.len(), 2);
    }

    #[tokio::test]
    async fn a_post_that_never_connects_is_tried_three_times_then_refused() {
        let (capture, _guard) = crate::tests::capture_spans();
        let waits = async {
            for retry in 1..=2 {
                crate::tests::wait_for_events(&capture, RETRIED, retry).await;
                crate::tests::step_clock(Duration::from_secs(retry as u64)).await;
            }
        };
        let (reply, stop) = (footed("Answer."), CancelSignal::never());
        let (sent, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(send_answer(UNREACHABLE, &reply, &stop), waits)
        })
        .await
        .expect("the retries are bounded");
        let error = sent.unwrap_err();
        assert_eq!(error.fate(), super::PostFate::Refused);
        assert_eq!(error.category(), "request");
        let retried = capture.events_where(
            "dekopon_gatewayd::transport::slack",
            &[("event", "gateway_slack_post_retried")],
        );
        assert_eq!(retried.len(), 2);
    }

    #[tokio::test]
    async fn a_stop_during_a_retry_wait_ends_it_at_once() {
        let (capture, _guard) = crate::tests::capture_spans();
        let (handle, stop) = CancelSignal::pair();
        let retries = capture.clone();
        let stopping = tokio::spawn(async move {
            while retries
                .events_where(
                    "dekopon_gatewayd::transport::slack",
                    &[("event", "gateway_slack_post_retried")],
                )
                .is_empty()
            {
                tokio::task::yield_now().await;
            }
            handle.cancel();
        });
        let sent = tokio::time::timeout(
            Duration::from_millis(900),
            send_answer(UNREACHABLE, &footed("Answer."), &stop),
        )
        .await
        .expect("the stop ends the one-second wait");
        stopping.await.unwrap();
        assert!(matches!(sent, Err(TransportError::AnswerStopped)));
        let retried = capture.events_where(
            "dekopon_gatewayd::transport::slack",
            &[("event", "gateway_slack_post_retried")],
        );
        assert_eq!(retried.len(), 1);
    }

    #[tokio::test]
    async fn a_post_that_may_have_landed_is_never_sent_again() {
        for (status, response, cause) in [
            (503, json!({"ok": false}), "http-503"),
            (
                200,
                json!({"ok": false, "error": "internal_error"}),
                "internal_error",
            ),
            (
                200,
                json!({"ok": false, "error": "fatal_error"}),
                "fatal_error",
            ),
            (200, json!({"ok": true, "channel": CHANNEL}), "response"),
            (0, Value::Null, "request"),
        ] {
            let (capture, _guard) = crate::tests::capture_spans();
            let mock = spawn_slack_mock(move |path, body| match path {
                "/api/chat.postMessage" => (status, response.clone()),
                _ => accepting(path, body),
            });
            let table = format!("A table:\n\n{}", table(2, 3));
            let error = send_answer(&mock.base, &footed(&table), &CancelSignal::never())
                .await
                .unwrap_err();
            let TransportError::Unclear(source) = &error else {
                panic!("{cause}: {error:?}");
            };
            let said = if let TransportError::Service { code } = &**source {
                code.to_string()
            } else {
                source.category().to_owned()
            };
            assert_eq!(said, cause);
            assert_eq!(
                answer_posts(&mock).len(),
                1,
                "{cause}: one try, no fallback"
            );
            assert!(
                capture
                    .text()
                    .lines()
                    .all(|line| !line.contains("gateway_slack_post_retried"))
            );
        }
    }

    #[tokio::test]
    async fn a_refusal_that_is_not_about_blocks_is_neither_retried_nor_sent_plain() {
        for code in ["channel_not_found", "not_in_channel"] {
            let mock = spawn_slack_mock(move |path, body| match path {
                "/api/chat.postMessage" => (200, json!({"ok": false, "error": code})),
                _ => accepting(path, body),
            });
            let error = send_answer(&mock.base, &footed("Answer."), &CancelSignal::never())
                .await
                .unwrap_err();
            assert_eq!(error.fate(), super::PostFate::Refused);
            assert!(matches!(&error, TransportError::Service { code: said } if said == code));
            assert_eq!(answer_posts(&mock).len(), 1, "{code}");
        }
    }

    #[tokio::test]
    async fn a_fitting_row_or_fence_before_escaped_markers_stays_whole() {
        let row = format!("| {} | b |", "w".repeat(9_450));
        let fence = format!("```\n{}\n```", "f".repeat(9_600));
        for (whole, markers) in [
            (format!("| left | right |\n| --- | --- |\n{row}\n"), 800),
            (format!("{fence}\n"), 790),
        ] {
            let text = format!("{whole}{}", "1.\n".repeat(markers));
            assert!(
                text.chars().count() <= 12_000,
                "only escaping crosses the limit"
            );
            let mock = spawn_slack_mock(accepting);
            send_answer(&mock.base, &footed(&text), &CancelSignal::never())
                .await
                .unwrap();
            let posts = answer_posts(&mock);
            assert!(posts.len() > 1);
            let mut received = String::new();
            for post in &posts {
                for block in post["blocks"].as_array().unwrap() {
                    let markdown = block["text"].as_str().unwrap_or_default();
                    assert!(markdown.chars().count() <= 12_000);
                }
                received.push_str(post["text"].as_str().unwrap());
            }
            assert!(
                posts[0]["text"].as_str().unwrap().starts_with(&whole),
                "the row or fence goes whole, ahead of the numbered lines"
            );
            assert_eq!(received, text);
        }
    }

    #[tokio::test]
    async fn a_line_that_only_looks_like_a_fence_hides_no_table() {
        let text = format!("```example```\n\n{}", table(101, 3));
        let reply = footed(&text);
        let replier = replier(UNREACHABLE, SlackExperience::Classic);
        let posts = ChatDriver::text_posts(&replier, &reply).unwrap();
        assert!(!posts.fits_update());
        let mock = spawn_slack_mock(accepting);
        send_answer(&mock.base, &reply, &CancelSignal::never())
            .await
            .unwrap();
        let posts = answer_posts(&mock);
        assert!(posts.iter().all(|post| post.get("blocks").is_none()));
        assert!(posts.iter().all(|post| post["mrkdwn"] == false));
    }

    #[tokio::test]
    async fn the_dropped_formatting_line_rides_on_the_last_plain_post() {
        for length in [3_950, 4_000, 7_990] {
            let text = "z".repeat(length);
            let mock = spawn_slack_mock(|path, body| match path {
                "/api/chat.postMessage" if body.get("blocks").is_some() => {
                    (200, json!({"ok": false, "error": "invalid_blocks"}))
                }
                "/api/chat.postMessage" if body["text"] == super::FORMATTING_DROPPED => {
                    (200, json!({"ok": false, "error": "msg_too_long"}))
                }
                _ => accepting(path, body),
            });
            send_answer(&mock.base, &footed(&text), &CancelSignal::never())
                .await
                .unwrap();
            let posts = answer_posts(&mock);
            let plain: Vec<_> = posts[1..]
                .iter()
                .map(|post| post["text"].as_str().unwrap())
                .collect();
            assert!(plain.iter().all(|text| text.chars().count() <= 4_000));
            let (last, before) = plain.split_last().unwrap();
            let last = last
                .strip_suffix(super::FORMATTING_DROPPED)
                .expect("the line comes last");
            assert!(
                !last.trim().is_empty(),
                "{length}: the line never goes alone"
            );
            assert_eq!(format!("{}{}", before.concat(), last.trim_end()), text);
        }
    }

    async fn answer_after_progress(
        handler: impl Fn(&str, &Value) -> (u16, Value) + Send + Sync + 'static,
        cancellation: crate::session::SessionCancellation,
    ) -> (crate::progress::Delivery, SlackMock) {
        let mock = spawn_slack_mock(handler);
        let answer = crate::progress::Terminal::Answered(OutboundReply::text("All good."));
        let delivery = finish_after_progress(&mock, cancellation, answer).await;
        (delivery, mock)
    }

    async fn finish_after_progress(
        mock: &SlackMock,
        cancellation: crate::session::SessionCancellation,
        terminal: crate::progress::Terminal,
    ) -> crate::progress::Delivery {
        use crate::progress::ProgressPolicy;
        use dekopon_agent::{ProgressEvent, ProgressSink as _};

        let transport = transport(&mock.base, SlackExperience::Classic);
        let mut inputs = reaction_progress_inputs(&transport, INBOUND_TS);
        inputs.cancellation = cancellation;
        let (mut policy, sink) = ProgressPolicy::start(inputs);
        sink.emit(ProgressEvent::Started {
            agent: "tester".to_owned(),
            max_steps: 8,
        });
        sink.emit(ProgressEvent::Answered {
            turn: 1,
            tool_calls: 1,
            duration: Duration::ZERO,
            first_delta: None,
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while answer_posts(mock).is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the started turn posts its progress message");
        policy.terminal(terminal).await
    }

    fn posted_texts(mock: &SlackMock) -> Vec<String> {
        answer_posts(mock)
            .iter()
            .map(|post| post["text"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    #[tokio::test]
    async fn an_answer_edit_that_may_have_landed_is_left_in_place_and_never_posted_again() {
        for (status, response, said) in [
            (0, Value::Null, "request"),
            (503, json!({"ok": false}), "Slack said http-503"),
            (
                200,
                json!({"ok": false, "error": "internal_error"}),
                "Slack said internal_error",
            ),
            (
                200,
                json!({"ok": false, "error": "fatal_error"}),
                "Slack said fatal_error",
            ),
            (200, json!("not a Slack reply"), "response"),
        ] {
            let (delivery, mock) = answer_after_progress(
                move |path, body| match path {
                    "/api/chat.update" if body["text"] == "All good." => (status, response.clone()),
                    _ => accepting(path, body),
                },
                crate::session::SessionCancellation::new(),
            )
            .await;
            let crate::progress::Words::Lost {
                confirmed: 0,
                answer,
                ..
            } = &delivery.words
            else {
                panic!("{said}: {delivery:?}");
            };
            assert_eq!(answer.fate, super::PostFate::Unconfirmed, "{said}");
            assert_eq!(answer.said, said);
            let calls = mock.calls();
            assert!(
                calls.iter().all(|(path, _)| path != "/api/chat.delete"),
                "{said}: the edit is left as it is"
            );
            let posts = posted_texts(&mock);
            assert_eq!(
                posts[1..],
                ["I may not have delivered my answer."],
                "{said}: the answer is not posted again"
            );
        }
    }

    #[tokio::test]
    async fn an_answer_edit_slack_refused_is_replaced_by_a_post() {
        let (delivery, mock) = answer_after_progress(
            |path, body| match path {
                "/api/chat.update" if body["text"] == "All good." => {
                    (200, json!({"ok": false, "error": "cant_update_message"}))
                }
                _ => accepting(path, body),
            },
            crate::session::SessionCancellation::new(),
        )
        .await;
        assert!(delivery.accepted(), "{delivery:?}");
        assert!(
            mock.calls()
                .iter()
                .any(|(path, _)| path == "/api/chat.delete")
        );
        assert_eq!(posted_texts(&mock)[1..], ["All good."]);
    }

    #[tokio::test]
    async fn a_stop_ends_the_wait_of_an_answer_posted_after_its_edit_was_refused() {
        let cancellation = crate::session::SessionCancellation::new();
        let stop = cancellation.clone();
        let (delivery, mock) = answer_after_progress(
            move |path, body| match path {
                "/api/chat.update" if body["text"] == "All good." => {
                    (200, json!({"ok": false, "error": "cant_update_message"}))
                }
                "/api/chat.postMessage" if body["text"] == "All good." => {
                    assert!(stop.cancel(dekopon_agent::CancelSource::Operator));
                    (429, json!({"ok": false, "error": "ratelimited"}))
                }
                _ => accepting(path, body),
            },
            cancellation,
        )
        .await;
        assert!(
            matches!(
                delivery.words,
                crate::progress::Words::Stopped { confirmed: 0 }
            ),
            "{delivery:?}"
        );
        let answers = posted_texts(&mock)
            .into_iter()
            .filter(|text| text == "All good.")
            .count();
        assert_eq!(answers, 1, "the stop ends the wait before another try");
    }

    #[tokio::test]
    async fn an_edit_never_carries_a_table_over_its_limits() {
        let mock = spawn_slack_mock(accepting);
        let replier = replier(&mock.base, SlackExperience::Classic);
        let message = MessageRef {
            target: LivenessTarget::Slack {
                channel_id: CHANNEL.to_owned(),
                thread_ts: INBOUND_TS.to_owned(),
                message_ts: INBOUND_TS.to_owned(),
                initiator_user_id: USER.to_owned(),
                initiator_team_id: TEAM.to_owned(),
                conversation_id: CONVERSATION.to_owned(),
            },
            id: POSTED_TS.to_owned(),
        };
        let caption = OutboundReply::text(format!("A caption:\n\n{}", table(101, 1)));
        let refused = ProgressMessage::finalize(&replier, &message, &caption)
            .await
            .unwrap_err();
        assert!(
            matches!(&refused, TransportError::Service { code } if code == "answer-table-limits"),
            "{refused:?}"
        );
        assert!(mock.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn redelivered_room_stops_keep_the_first_receipt_cutoff() {
        let mut transport = transport("http://127.0.0.1", SlackExperience::Classic);
        let mut frame = json!({"payload": {"team_id": TEAM, "event": {
            "type": "message", "channel": CHANNEL, "user": USER, "ts": INBOUND_TS, "text": "stop"
        }}});
        let first = transport.observe_receipt(&frame, &Span::none()).unwrap();
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        frame["payload"]["event"]["ts"] = json!(POSTED_TS);
        let newer = transport.observe_receipt(&frame, &Span::none()).unwrap();
        frame["payload"]["event"]["ts"] = json!(INBOUND_TS);
        let retry = transport.observe_receipt(&frame, &Span::none()).unwrap();
        assert_eq!(first.received_at, retry.received_at);
        assert!(newer.received_at > retry.received_at);
    }

    #[tokio::test]
    async fn arrival_ends_at_receipt_and_leaves_out_the_channel_lookup() {
        const LOOKUP: Duration = Duration::from_millis(300);
        let mock = spawn_slack_mock(|path, body| {
            std::thread::sleep(LOOKUP);
            accepting(path, body)
        });
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        for (ahead, late) in [(0, 60), (60, 0)] {
            let sent = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + ahead
                - late;
            let channel = format!("{CHANNEL}{ahead}");
            let mention = json!({
                "type": "app_mention",
                "channel": channel,
                "user": USER,
                "ts": format!("{sent}.000000"),
                "text": "<@B0123ABC> how are things?",
            });
            let routed = transport
                .routable(TEAM, &mention, &Span::none())
                .await
                .unwrap()
                .unwrap();
            let arrival = routed.arrival.unwrap();
            if ahead > 0 {
                assert_eq!(arrival.took, Duration::ZERO);
                assert_eq!(arrival.elapsed(), Duration::ZERO);
            } else {
                assert!(arrival.took >= Duration::from_secs(late), "{arrival:?}");
                assert!(arrival.elapsed() - arrival.took >= LOOKUP, "{arrival:?}");
            }
        }
    }

    #[tokio::test]
    async fn an_unaddressed_unresolved_message_is_reconsidered_when_redelivered() {
        let mock = spawn_slack_mock(|_, _| (200, json!({"ok": false, "error": "missing_scope"})));
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let message = json!({
            "type": "message",
            "channel": CHANNEL,
            "user": USER,
            "ts": INBOUND_TS,
            "text": "just chatting",
        });

        for _ in 0..2 {
            assert!(
                transport
                    .routable(TEAM, &message, &Span::none())
                    .await
                    .expect("readable")
                    .is_none(),
                "an unresolved unaddressed delivery drops"
            );
        }
        assert_eq!(
            mock.calls(),
            vec![
                (
                    format!("/api/conversations.info?channel={CHANNEL}"),
                    Value::Null
                );
                2
            ]
        );
    }

    #[tokio::test]
    async fn a_thread_root_is_the_conversation_it_was_posted_in_rather_than_a_thread_under_itself()
    {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Classic);
        let root = json!({
            "type": "app_mention",
            "channel": CHANNEL,
            "user": USER,
            "ts": INBOUND_TS,
            "thread_ts": INBOUND_TS,
            "text": "<@B0123ABC> how are things?",
        });
        let reply = json!({
            "type": "app_mention",
            "channel": CHANNEL,
            "user": USER,
            "ts": POSTED_TS,
            "thread_ts": INBOUND_TS,
            "text": "<@B0123ABC> and then?",
        });

        let opened = transport
            .routable(TEAM, &root, &Span::none())
            .await
            .expect("readable")
            .expect("routable");
        let inside = transport
            .routable(TEAM, &reply, &Span::none())
            .await
            .expect("readable")
            .expect("routable");

        assert_eq!(opened.conversation.kind, ConversationKind::Channel);
        assert_eq!(inside.conversation.kind, ConversationKind::Thread);
        assert_eq!(
            opened.conversation.key(),
            inside.conversation.key(),
            "the opening question and the answers to it are one exchange"
        );
    }

    fn direct_conversation() -> Conversation {
        Conversation {
            kind: ConversationKind::DirectMessage,
            container: Some(TEAM.to_ascii_lowercase()),
            id: DIRECT_CHANNEL.to_ascii_lowercase(),
            thread: None,
        }
    }

    fn thread_conversation() -> Conversation {
        Conversation {
            kind: ConversationKind::Thread,
            container: Some(TEAM.to_ascii_lowercase()),
            id: CHANNEL.to_ascii_lowercase(),
            thread: Some(INBOUND_TS.to_owned()),
        }
    }

    fn said(user: &str, ts: &str, text: &str) -> Value {
        json!({ "type": "message", "user": user, "ts": ts, "text": text })
    }

    fn photo() -> Value {
        json!([{
            "id": "F0PHOTO",
            "name": "cat.png",
            "mimetype": "image/png",
            "size": 42,
            "url_private_download": "http://127.0.0.1:1/files/cat.png",
        }])
    }

    fn forward(text: Value, files: Value) -> Value {
        json!({
            "is_share": true, "is_msg_unfurl": true,
            "author_id": "UORIGINAL", "channel_id": "CORIGINAL",
            "ts": "1700000000.000100", "text": text, "files": files,
        })
    }

    fn message_unfurl(text: Value, files: Value) -> Value {
        json!({
            "id": 1, "fallback": "[forwarded]", "is_msg_unfurl": true, "is_reply_unfurl": false,
            "from_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
            "original_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
            "author_id": "UORIGINAL", "author_subname": "Original Author",
            "author_name": "Original Author", "author_link": "https://example.slack.com/team/UORIGINAL",
            "author_icon": "https://example.invalid/avatar.png",
            "channel_id": "CORIGINAL", "channel_team": "T0123ABC",
            "ts": "1700000000.000100", "footer": "Posted in #original",
            "mrkdwn_in": ["text"], "text": text, "files": files,
            "blocks": [{"type":"rich_text", "elements":[{
                "type":"rich_text_section", "elements":[{"type":"text", "text":"from blocks"}]
            }]}],
        })
    }

    async fn delivered(attachment: Value) -> (String, Vec<crate::transport::PendingAsset>) {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let mut event = forwarded_event("<@B0123ABC> look at this", attachment);
        event["type"] = json!("app_mention");
        let ingress = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .expect("readable")
            .expect("addressed");
        (ingress.text, ingress.assets)
    }

    #[tokio::test]
    async fn a_message_unfurl_without_is_share_is_read_as_a_forward() {
        let (text, assets) = delivered(message_unfurl(json!("a quoted answer"), photo())).await;
        assert!(text.contains(
            "[quoted Slack forward — author: \"UORIGINAL\"; channel: \"CORIGINAL\"; time: \"1700000000.000100\"]\na quoted answer"
        ));
        assert_eq!(assets.len(), 1);
        assert_eq!(assets[0].name, "cat.png");

        let (text, assets) = delivered(message_unfurl(json!(""), json!([]))).await;
        assert!(text.contains("from blocks"), "{text}");
        assert!(assets.is_empty());
    }

    #[tokio::test]
    async fn a_link_unfurl_or_an_unprovenanced_quote_is_not_a_forward() {
        let link = json!({
            "id": 1, "from_url": "https://example.com/post", "original_url": "https://example.com/post",
            "title": "A post", "text": "a page summary", "service_name": "example.com",
        });
        let mut elsewhere = message_unfurl(json!("a quoted answer"), photo());
        elsewhere["from_url"] =
            json!("https://example.slack.com/archives/COTHER/p1700000000000100");
        let mut unshared = message_unfurl(json!("a quoted answer"), photo());
        unshared["is_share"] = json!(false);
        for attachment in [link, elsewhere, unshared] {
            let (text, assets) = delivered(attachment).await;
            assert!(!text.contains("[quoted Slack forward"), "{text}");
            assert!(assets.is_empty());
        }
    }

    fn link_unfurl() -> Value {
        json!({
            "id": 1, "from_url": "https://example.com/post", "original_url": "https://example.com/post",
            "title": "A post", "text": "a page summary", "service_name": "example.com",
        })
    }

    fn unfurled_later(attachment: Value) -> Value {
        json!({
            "type": "message", "subtype": "message_changed", "hidden": true,
            "channel": DIRECT_CHANNEL, "channel_type": "im", "ts": "1700000000.000900",
            "message": {
                "type": "message", "user": USER, "ts": INBOUND_TS,
                "text": "what is this?", "attachments": [attachment],
            },
        })
    }

    #[tokio::test]
    async fn room_journal_text_excludes_slack_forward_contents() {
        let mut event = bare_forward();
        event["type"] = json!("app_mention");
        event["channel"] = json!(GROUP_CHANNEL);
        event["channel_type"] = json!("mpim");
        event["text"] = json!("Look &amp; compare");
        event["attachments"] = json!([message_unfurl(
            json!("quoted from another conversation"),
            photo()
        )]);
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let message = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .unwrap()
            .unwrap();
        assert!(message.text.contains("quoted from another conversation"));
        assert!(
            matches!(message.slack_room_text, Some(super::SlackRoomText::WithPreview(ref text)) if text == "Look & compare")
        );
        assert_eq!(message.assets.len(), 1);
    }

    const RECEIVE_FIELDS: [&str; 13] = [
        "transport.kind",
        "message.id",
        "drop.reason",
        "mention.roles",
        "conversation.kind",
        "conversation.container",
        "conversation.id",
        "conversation.thread",
        "slack.event.subtype",
        "slack.attachments.count",
        "slack.attachments.msg_unfurl",
        "slack.attachments.is_share_present",
        "slack.attachments.quotes_message",
    ];

    fn receive_shape(capture: &CaptureLayer) -> Vec<(&'static str, Option<String>)> {
        let records = capture.records();
        [
            "message.id",
            "slack.event.subtype",
            "slack.attachments.count",
            "slack.attachments.msg_unfurl",
            "slack.attachments.is_share_present",
            "slack.attachments.quotes_message",
        ]
        .into_iter()
        .map(|field| {
            let value = records
                .iter()
                .filter(|record| {
                    matches!(record, dekopon_test_support::Record::Span { name, .. } if *name == "transport.receive")
                })
                .find_map(|record| record.field(field).map(str::to_owned));
            (field, value)
        })
        .collect()
    }

    #[tokio::test]
    async fn the_receive_span_records_attachment_shape_without_attachment_values() {
        let mut addressed = forwarded_event(
            "<@B0123ABC> look at this",
            message_unfurl(json!("a quoted answer"), photo()),
        );
        addressed["type"] = json!("app_mention");
        let mut bare = said(USER, INBOUND_TS, "<@B0123ABC> hello");
        bare["type"] = json!("app_mention");
        bare["channel"] = json!(CHANNEL);
        bare["channel_type"] = json!("channel");
        let mut linked = forwarded_event("<@B0123ABC> see https://example.com/post", link_unfurl());
        linked["type"] = json!("app_mention");
        let some = |value: &str| Some(value.to_owned());
        let cases = [
            (
                addressed,
                [
                    some(INBOUND_TS),
                    None,
                    some("1"),
                    some("true"),
                    some("false"),
                    some("true"),
                ],
            ),
            (
                bare,
                [
                    some(INBOUND_TS),
                    None,
                    some("0"),
                    some("false"),
                    some("false"),
                    some("false"),
                ],
            ),
            (
                linked,
                [
                    some(INBOUND_TS),
                    None,
                    some("1"),
                    some("false"),
                    some("false"),
                    some("false"),
                ],
            ),
            (
                unfurled_later(message_unfurl(json!("a quoted answer"), photo())),
                [
                    None,
                    some("message_changed"),
                    some("1"),
                    some("true"),
                    some("false"),
                    some("true"),
                ],
            ),
        ];
        for (event, expected) in cases {
            let capture = CaptureLayer::workspace();
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
            let span = receive_span(ChatTransportKind::Slack);
            let frame = json!({"type": "events_api", "payload": {"team_id": TEAM, "event": event}});

            transport
                .accept(&frame, &span)
                .instrument(span.clone())
                .await
                .expect("readable");

            let recorded = receive_shape(&capture);
            assert_eq!(
                recorded
                    .iter()
                    .map(|(_, value)| value.clone())
                    .collect::<Vec<_>>(),
                expected,
                "{recorded:?}"
            );
            for record in capture.records().iter().filter(|record| {
                matches!(record, dekopon_test_support::Record::Span { name, .. } if *name == "transport.receive")
            }) {
                for field in RECEIVE_FIELDS {
                    let Some(recorded) = record.field(field) else {
                        continue;
                    };
                    for value in [
                        "UORIGINAL",
                        "CORIGINAL",
                        "1700000000.000100",
                        "example.slack.com",
                        "example.com",
                        "a quoted answer",
                        "cat.png",
                        "look at this",
                    ] {
                        assert!(!recorded.contains(value), "{value} leaked into {field}");
                    }
                }
            }
        }
    }

    const PERMALINK: &str =
        "<https://example.slack.com/archives/CORIGINAL/p1700000000000100> what is this?";

    fn bare_forward() -> Value {
        json!({
            "type": "message", "channel": DIRECT_CHANNEL, "channel_type": "im",
            "user": USER, "ts": INBOUND_TS, "text": PERMALINK,
        })
    }

    async fn accepted(transport: &mut SlackTransport, event: &Value) -> Option<TransportEvent> {
        let frame = json!({"type": "events_api", "payload": {"team_id": TEAM, "event": event}});
        transport
            .accept(&frame, &Span::none())
            .await
            .expect("readable");
        transport.pending.pop_front()
    }

    fn request(event: Option<TransportEvent>) -> super::InboundMessage {
        let Some(TransportEvent::Message(message)) = event else {
            panic!("expected a request, got {event:?}");
        };
        *message
    }

    fn late_forward(event: Option<TransportEvent>) -> super::InboundMessage {
        let Some(TransportEvent::LateForward(message)) = event else {
            panic!("expected a late forward, got {event:?}");
        };
        *message
    }

    #[tokio::test]
    async fn a_forward_unfurl_that_arrives_after_its_message_is_handed_over_once_as_a_late_forward()
    {
        let mut redelivered = bare_forward();
        redelivered["attachments"] = json!([message_unfurl(json!("a quoted answer"), photo())]);
        for late in [
            unfurled_later(message_unfurl(json!("a quoted answer"), photo())),
            redelivered,
        ] {
            let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
            let original = request(accepted(&mut transport, &bare_forward()).await);
            assert!(!original.text.contains("[quoted Slack forward"));
            assert!(original.assets.is_empty());

            let forward = late_forward(accepted(&mut transport, &late).await);

            assert_eq!(forward.message_id, original.message_id);
            assert_eq!(forward.subject, original.subject);
            assert_eq!(forward.conversation, original.conversation);
            assert_eq!(forward.reply, original.reply);
            assert_eq!(forward.liveness, original.liveness);
            assert_eq!(
                forward.text,
                "[quoted Slack forward — author: \"UORIGINAL\"; channel: \"CORIGINAL\"; time: \"1700000000.000100\"]\na quoted answer\n[/quoted Slack forward]"
            );
            assert_eq!(forward.assets.len(), 1);
            assert_eq!(forward.assets[0].name, "cat.png");
            assert!(
                accepted(&mut transport, &late).await.is_none(),
                "a repeated late event adds nothing"
            );
        }
    }

    #[tokio::test]
    async fn a_late_forward_for_a_message_still_queued_in_the_transport_is_merged_into_it() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let frame = |event: Value| json!({"type": "events_api", "payload": {"team_id": TEAM, "event": event}});
        for event in [
            bare_forward(),
            unfurled_later(message_unfurl(json!("a quoted answer"), photo())),
        ] {
            transport
                .accept(&frame(event), &Span::none())
                .await
                .expect("readable");
        }

        let merged = request(transport.pending.pop_front());

        assert!(transport.pending.is_empty());
        assert!(merged.text.starts_with(PERMALINK), "{}", merged.text);
        assert_eq!(merged.text.matches("[quoted Slack forward").count(), 1);
        assert!(merged.text.contains("a quoted answer"));
        assert_eq!(merged.assets.len(), 1);
    }

    #[tokio::test]
    async fn a_late_forward_with_more_files_than_a_message_may_carry_is_refused_as_input_limit() {
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        request(accepted(&mut transport, &bare_forward()).await);
        let files = Value::Array(
            (0..=MAX_ATTACHMENTS)
                .map(|index| {
                    let mut file = photo()[0].clone();
                    file["id"] = json!(format!("F{index}"));
                    file
                })
                .collect(),
        );

        assert!(
            accepted(
                &mut transport,
                &unfurled_later(message_unfurl(json!("a quoted answer"), files))
            )
            .await
            .is_none()
        );
        assert!(
            capture
                .records()
                .iter()
                .any(|record| record.field("outcome") == Some("input-limit"))
        );
        late_forward(
            accepted(
                &mut transport,
                &unfurled_later(message_unfurl(json!("a quoted answer"), photo())),
            )
            .await,
        );
    }

    #[tokio::test]
    async fn a_late_forward_whose_files_with_the_messages_exceed_the_limit_is_refused() {
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let files = |count: usize, prefix: &str| {
            Value::Array(
                (0..count)
                    .map(|index| {
                        let mut file = photo()[0].clone();
                        file["id"] = json!(format!("{prefix}{index}"));
                        file
                    })
                    .collect(),
            )
        };
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let mut original = bare_forward();
        original["files"] = files(3, "FTOP");
        assert_eq!(
            request(accepted(&mut transport, &original).await)
                .assets
                .len(),
            3
        );

        assert!(
            accepted(
                &mut transport,
                &unfurled_later(message_unfurl(json!("a quoted answer"), files(8, "FFWD")))
            )
            .await
            .is_none()
        );
        assert!(
            capture
                .records()
                .iter()
                .any(|record| record.field("outcome") == Some("input-limit"))
        );
        let within = late_forward(
            accepted(
                &mut transport,
                &unfurled_later(message_unfurl(json!("a quoted answer"), files(7, "FFWD"))),
            )
            .await,
        );
        assert_eq!(within.assets.len(), 7);
    }

    #[tokio::test]
    async fn a_refused_late_forward_never_becomes_a_fresh_request_once_dedup_forgets_its_message() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        request(accepted(&mut transport, &bare_forward()).await);
        for index in 0..DEDUP_CAPACITY {
            let chatter = json!({
                "type": "message", "channel": CHANNEL, "channel_type": "channel",
                "user": "U7CHAT", "ts": format!("1700000100.{index:06}"), "text": "chatter",
            });
            assert!(accepted(&mut transport, &chatter).await.is_none());
        }
        let files = Value::Array(
            (0..=MAX_ATTACHMENTS)
                .map(|index| {
                    let mut file = photo()[0].clone();
                    file["id"] = json!(format!("F{index}"));
                    file
                })
                .collect(),
        );
        let mut oversized = bare_forward();
        oversized["attachments"] = json!([message_unfurl(json!("a quoted answer"), files)]);

        assert!(accepted(&mut transport, &oversized).await.is_none());
        assert!(accepted(&mut transport, &bare_forward()).await.is_none());
        assert!(transport.pending.is_empty());
    }

    #[tokio::test]
    async fn a_late_event_without_a_new_forward_from_its_sender_is_never_handed_over() {
        let unfurl = || message_unfurl(json!("a quoted answer"), photo());
        let mut edited = unfurled_later(unfurl());
        edited["message"]["attachments"] = json!([]);
        edited["message"]["text"] = json!("what is this, really?");
        let mut other_user = unfurled_later(unfurl());
        other_user["message"]["user"] = json!("U8OTHER");
        let mut bot = unfurled_later(unfurl());
        bot["message"]["bot_id"] = json!("B0OTHER");
        let mut unknown = unfurled_later(unfurl());
        unknown["message"]["ts"] = json!(POSTED_TS);
        for late in [
            unfurled_later(link_unfurl()),
            edited,
            other_user,
            bot,
            unknown,
        ] {
            let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
            request(accepted(&mut transport, &bare_forward()).await);
            assert!(accepted(&mut transport, &late).await.is_none(), "{late}");
            late_forward(accepted(&mut transport, &unfurled_later(unfurl())).await);
        }

        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let mut unowned = bare_forward();
        unowned["channel"] = json!(CHANNEL);
        unowned["channel_type"] = json!("channel");
        unowned["thread_ts"] = json!(POSTED_TS);
        assert!(accepted(&mut transport, &unowned).await.is_none());
        let mut late = unfurled_later(unfurl());
        late["channel"] = json!(CHANNEL);
        assert!(
            accepted(&mut transport, &late).await.is_none(),
            "an unowned-thread message gains no forward later"
        );
    }

    fn forwarded_event(top_text: &str, attachment: Value) -> Value {
        json!({
            "type": "message", "channel": CHANNEL, "channel_type": "channel",
            "user": USER, "ts": INBOUND_TS, "text": top_text,
            "attachments": [attachment],
        })
    }

    #[tokio::test]
    async fn forwarded_text_and_files_reach_the_addressed_message() {
        let file = photo()[0].clone();
        let cases = [
            forward(json!("a quoted answer"), json!([])),
            forward(json!(""), json!([file.clone()])),
            forward(json!("an image"), json!([file])),
            forward(
                Value::Null,
                json!([{"id": "FSTUB", "file_access": "check_file_info"}]),
            ),
            forward(Value::Null, json!([])),
            {
                let mut attachment = forward(Value::Null, json!([]));
                attachment["blocks"] = json!([{"type":"rich_text", "elements":[{
                    "type":"rich_text_section", "elements":[{"type":"text", "text":"from blocks"}]
                }]}]);
                attachment
            },
        ];
        for (index, attachment) in cases.into_iter().enumerate() {
            let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
            let top = format!("<@B0123ABC> wrapper {index}");
            let mut event = forwarded_event(&top, attachment);
            event["type"] = json!("app_mention");
            let ingress = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .expect("addressed");
            let (text, assets) = (&ingress.text, &ingress.assets);
            let expected = match index {
                0 => "a quoted answer",
                1 => "[quoted Slack forward",
                2 => "an image",
                3 => "[quoted Slack forward",
                4 => "[forwarded content unavailable]",
                5 => "from blocks",
                _ => unreachable!("fixture count is fixed"),
            };
            assert!(text.contains(expected), "case {index}: {text}");
            if index <= 2 {
                assert!(!text.contains("[forwarded content unavailable]"));
            }
            if index == 1 || index == 2 {
                assert_eq!(assets.len(), 1);
                assert_eq!(assets[0].name, "cat.png");
                assert_eq!(assets[0].mime, "image/png");
                assert!(matches!(
                    &assets[0].source,
                    Some(crate::asset::AssetSourceRef::Slack { file_id, url })
                        if file_id == "F0PHOTO" && url == "http://127.0.0.1:1/files/cat.png"
                ));
            }
            if index == 0 {
                assert!(assets.is_empty());
            }
            assert_eq!(ingress.subject.to_string(), SUBJECT);
            assert!(ingress.text.contains("author: \"UORIGINAL\""));
            assert!(!ingress.asset_overflow);
            if index == 3 {
                assert!(ingress.assets[0].source.is_none());
                let store = crate::asset::AssetStore::new(2, std::time::Duration::from_secs(60));
                let key = crate::conversation::ConversationKey::of(
                    &"reviewer".parse().expect("agent id"),
                    &ingress.transport,
                    &ingress.conversation,
                    Some(ingress.subject.name()),
                );
                let registered =
                    store.assets_for(&key, ingress.assets.clone(), std::time::Instant::now());
                let note = crate::asset::reference_note(
                    &registered,
                    crate::asset::NativeInputs::ALL,
                    crate::asset::TextReader::AssetCat,
                    crate::transport::MAX_INBOUND_TEXT_BYTES,
                )
                .text;
                let prompt = format!("{}\n\n{note}", ingress.text);
                assert_eq!(
                    prompt
                        .matches("the gateway cannot see this file at all")
                        .count(),
                    1,
                    "the asset inventory reports this unavailable file once"
                );
                assert!(
                    !prompt.contains("[forwarded attachment unavailable]"),
                    "an ingress notice would report the same unavailable file twice"
                );
            }
            if index == 4 {
                assert!(ingress.text.contains("[forwarded content unavailable]"));
            }
            if index == 5 {
                assert!(ingress.text.contains("from blocks"));
            }
        }
    }

    const GIF_URL: &str = "https://media1.giphy.com/media/PLACEHOLDER/200w.webp?cid=placeholder&ep=v1_gifs_search&rid=200w.webp&ct=g";
    const GIF_ALT: &str = "Cartoon gif. A cat waves a paw from a window. Text, \"Hi!\"";
    const GIF_LINE: &str = "[Slack image — alt text: \"Cartoon gif. A cat waves a paw from a window. Text, \\\"Hi!\\\"\"; url: \"https://media1.giphy.com/media/PLACEHOLDER/200w.webp?cid=placeholder&ep=v1_gifs_search&rid=200w.webp&ct=g\"]";

    fn gif_block(alt: Value, url: Value) -> Value {
        json!({
            "type": "image", "block_id": "00000000-0000-4000-8000-000000000000",
            "image_url": url, "alt_text": alt,
            "title": {"type": "plain_text", "text": "GIF", "emoji": true},
            "image_width": 200, "image_height": 108, "image_bytes": 4096,
            "fallback": "200x108px image", "is_animated": true,
        })
    }

    fn gif_message(text: &str, blocks: Value) -> Value {
        json!({
            "user": USER, "type": "message", "ts": INBOUND_TS,
            "client_msg_id": "00000000-0000-4000-8000-000000000001",
            "text": text, "team": TEAM, "channel": DIRECT_CHANNEL, "channel_type": "im",
            "attachments": [{"id": 1, "blocks": blocks, "fallback": "shared a GIF"}],
        })
    }

    fn picked_gif(text: &str) -> Value {
        gif_message(text, json!([gif_block(json!(GIF_ALT), json!(GIF_URL))]))
    }

    fn projected_text(message: &Value) -> Option<String> {
        super::has_request_content(message)
            .then(|| project_message(message, message["text"].as_str().unwrap_or_default()).text)
    }

    #[tokio::test]
    async fn a_slack_gif_reaches_the_conversation_as_its_alt_text_and_url() {
        let mock = spawn_slack_mock(accepting);
        let mut transport = transport(&mock.base, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        for (top, expected) in [
            ("", GIF_LINE.to_owned()),
            ("look", format!("look\n{GIF_LINE}")),
        ] {
            let mut event = picked_gif(top);
            event["ts"] = json!(if top.is_empty() {
                INBOUND_TS
            } else {
                POSTED_TS
            });
            let live = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .expect("a GIF in a direct message is routable");
            assert_eq!(live.text, expected);
            assert_eq!(live.control_text.as_deref(), Some(top));
            assert_eq!(live.addressed, Some(false));
            assert!(live.assets.is_empty());
            assert!(!live.asset_overflow);
        }
        let mut room = picked_gif("look");
        room["type"] = json!("app_mention");
        room["channel"] = json!(GROUP_CHANNEL);
        room["channel_type"] = json!("mpim");
        let message = transport
            .routable(TEAM, &room, &Span::none())
            .await
            .expect("readable")
            .expect("addressed");
        assert_eq!(
            message.slack_authored(),
            Some(format!("look\n{GIF_LINE}").as_str())
        );
        let mut shared = forward(json!("quoted"), json!([]));
        shared["blocks"] = json!([gif_block(json!(GIF_ALT), json!(GIF_URL))]);
        room["ts"] = json!(STREAM_TS);
        room["attachments"] = json!([shared]);
        let forwarded = transport
            .routable(TEAM, &room, &Span::none())
            .await
            .expect("readable")
            .expect("addressed");
        assert!(forwarded.text.contains("quoted"), "{}", forwarded.text);
        assert!(
            !forwarded.text.contains("Slack image"),
            "{}",
            forwarded.text
        );
        assert_eq!(forwarded.slack_authored(), Some("look"));
        assert!(
            mock.calls().is_empty(),
            "the GIF URL is text, never a request: {:?}",
            mock.calls()
        );
    }

    async fn slack_generation(
        directory: &std::path::Path,
        routes: Value,
    ) -> crate::gateway::CurrentGeneration {
        let mut doc = crate::tests::document(directory);
        doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        doc["routes"] = routes;
        doc["sessions"] = json!({"memory": {"path": directory.join("journal")},
            "assets": {"path": directory.join("assets")},
            "durable": {"path": directory.join("state").join("state.sqlite")}});
        let config = crate::tests::load(directory, &doc)
            .await
            .expect("configuration resolves");
        let catalog = dekopon_config::LocalCatalog::from_str(
            std::path::Path::new("dekopon.yaml"),
            &crate::tests::catalog_text(true, Some("reasoning")),
        )
        .expect("catalog fixture parses");
        let routes = crate::routes::RoutingTable::bind(&config, &catalog).expect("routes bind");
        crate::gateway::CurrentGeneration::boot(Arc::new(routes), Arc::new(vec!["stop".to_owned()]))
    }

    #[tokio::test]
    async fn slack_image_alt_text_cannot_address_stop_or_trigger_the_bot() {
        let directory = crate::tests::temporary();
        let generation = slack_generation(
            directory.path(),
            json!([
                {"transport": "scientist-slack", "conversation": {"kind": ["groupDirectMessage"]},
                    "agent": "reviewer", "memory": {"mode": "oneShot"}},
                {"transport": "scientist-slack", "conversation": {"kind": ["channel"]},
                    "agent": "reviewer", "memory": {"mode": "oneShot"}, "trigger": {"match": "stop"}},
            ]),
        )
        .await;
        let mut transport =
            transport(UNREACHABLE, SlackExperience::Agent).with_generation(generation.clone());
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let alt = format!("<@{BOT_USER}> stop");
        let gif =
            |text: &str, channel: &str, channel_type: &str, ts: &str, thread: Option<&str>| {
                let mut event = gif_message(text, json!([gif_block(json!(alt), json!(GIF_URL))]));
                event["channel"] = json!(channel);
                event["channel_type"] = json!(channel_type);
                event["ts"] = json!(ts);
                if let Some(thread) = thread {
                    event["thread_ts"] = json!(thread);
                }
                event
            };
        let room = gif("", GROUP_CHANNEL, "mpim", POSTED_TS, Some(INBOUND_TS));
        let projection = project_message(&room, "");
        assert!(projection.text.contains("stop"), "{}", projection.text);
        assert!(projection.control.is_empty());
        assert!(
            generation
                .load()
                .stop_cause(Some(&transport.identity), &projection.control, true)
                .is_none()
        );
        for event in [
            gif("look", GROUP_CHANNEL, "mpim", POSTED_TS, Some(INBOUND_TS)),
            gif("look", CHANNEL, "channel", POSTED_TS, Some(INBOUND_TS)),
        ] {
            let line = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .expect("the queue decides whether anybody listens");
            assert_eq!(line.addressed, Some(false), "{event}");
            assert_eq!(line.control_text(), "look", "{event}");
            assert!(line.trigger_instructions.is_none(), "{event}");
        }
        let opening = gif("look", CHANNEL, "channel", STREAM_TS, None);
        assert!(
            transport
                .routable(TEAM, &opening, &Span::none())
                .await
                .expect("readable")
                .is_none(),
            "alt text neither addresses, stops nor triggers"
        );
        assert!(transport.thread_ownership.owned.lock().order.is_empty());
        let typed_stop = gif(
            "stop",
            GROUP_CHANNEL,
            "mpim",
            "1700000000.000301",
            Some(INBOUND_TS),
        );
        assert!(
            transport
                .routable(TEAM, &typed_stop, &Span::none())
                .await
                .expect("readable")
                .is_some(),
            "a typed stop in the same room is admitted"
        );
        let typed_trigger = gif("stop", CHANNEL, "channel", "1700000000.000302", None);
        let triggered = transport
            .routable(TEAM, &typed_trigger, &Span::none())
            .await
            .expect("readable")
            .expect("typed text matches the trigger");
        assert!(triggered.trigger_instructions.is_some());
        assert_eq!(triggered.addressed, Some(false));
    }

    #[tokio::test]
    async fn an_unaddressed_gif_alone_cannot_ride_a_follow() {
        let directory = crate::tests::temporary();
        let generation = slack_generation(
            directory.path(),
            json!([{"transport": "scientist-slack",
                "conversation": {"kind": ["groupDirectMessage", "channel"]},
                "agent": "reviewer", "memory": {"mode": "oneShot"}}]),
        )
        .await;
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            std::time::SystemTime::now(),
        ));
        generation.set_follow(Some(Arc::clone(&table)));
        let route = generation.load().routes_for_test().routes()[0].clone();
        for (kind, id) in [
            (ConversationKind::GroupDirectMessage, "g0123abc"),
            (ConversationKind::Thread, "c0123abc"),
        ] {
            let conversation = Conversation {
                kind,
                container: Some(TEAM.to_ascii_lowercase()),
                id: id.to_owned(),
                thread: Some(INBOUND_TS.to_owned()),
            };
            table
                .stay_and_write(
                    &route.follow_key(&conversation),
                    crate::follow::FollowHome::Retained,
                    std::time::SystemTime::now(),
                )
                .expect("follow recorded");
        }
        let mut transport =
            transport(UNREACHABLE, SlackExperience::Agent).with_generation(generation);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let rooms = [(GROUP_CHANNEL, "mpim"), (CHANNEL, "channel")];
        for (index, (channel, channel_type)) in rooms.into_iter().enumerate() {
            let event = |text: &str, ts: &str| {
                let mut event = picked_gif(text);
                event["channel"] = json!(channel);
                event["channel_type"] = json!(channel_type);
                event["thread_ts"] = json!(INBOUND_TS);
                event["ts"] = json!(ts);
                event
            };
            let gif_only = event("", &format!("1700000000.00050{index}"));
            assert!(
                transport
                    .routable(TEAM, &gif_only, &Span::none())
                    .await
                    .expect("readable")
                    .is_none(),
                "an unaddressed GIF alone does not ride the follow in {channel_type}"
            );
            let captioned = transport
                .routable(
                    TEAM,
                    &event("look", &format!("1700000000.00051{index}")),
                    &Span::none(),
                )
                .await
                .expect("readable")
                .expect("typed text rides the follow");
            assert_eq!(captioned.text, format!("look\n{GIF_LINE}"));
            let mut mention = event("", &format!("1700000000.00052{index}"));
            mention["type"] = json!("app_mention");
            let addressed = transport
                .routable(TEAM, &mention, &Span::none())
                .await
                .expect("readable")
                .expect("an addressed GIF is delivered");
            assert_eq!(addressed.text, GIF_LINE);
            assert_eq!(addressed.addressed, Some(true));
        }
    }

    #[tokio::test]
    async fn every_kind_of_followed_slack_chat_knows_a_message_mentions_only_somebody_else() {
        for experience in [SlackExperience::Agent, SlackExperience::Classic] {
            let directory = crate::tests::temporary();
            let generation = slack_generation(
                directory.path(),
                json!([{"transport": "scientist-slack",
                    "conversation": {"kind": ["groupDirectMessage", "channel"]},
                    "agent": "reviewer", "memory": {"mode": "oneShot"}}]),
            )
            .await;
            let table = Arc::new(crate::follow::FollowTable::restored(
                None,
                Vec::new(),
                std::time::SystemTime::now(),
            ));
            generation.set_follow(Some(Arc::clone(&table)));
            let route = generation.load().routes_for_test().routes()[0].clone();
            let mut transport = transport(UNREACHABLE, experience).with_generation(generation);
            transport.identity.user_id = Some(BOT_USER.to_owned());
            let rooms = [
                (ConversationKind::GroupDirectMessage, "G0MPIM", "mpim", None),
                (
                    ConversationKind::Thread,
                    "G0PRIVATE",
                    "group",
                    Some(INBOUND_TS),
                ),
                (
                    ConversationKind::Thread,
                    CHANNEL,
                    "channel",
                    Some(INBOUND_TS),
                ),
            ];
            let mut posts = 0;
            for (kind, channel, channel_type, thread) in rooms {
                let conversation = Conversation {
                    kind,
                    container: Some(TEAM.to_ascii_lowercase()),
                    id: channel.to_ascii_lowercase(),
                    thread: Some(INBOUND_TS.to_owned()),
                };
                table
                    .stay_and_write(
                        &route.follow_key(&conversation),
                        crate::follow::FollowHome::Retained,
                        std::time::SystemTime::now(),
                    )
                    .expect("follow recorded");
                for (text, expected) in [
                    ("what broke?", false),
                    ("<@UOTHER> what broke?", true),
                    ("<!here> what broke?", false),
                    ("<!subteam^S0123|@reviewers> what broke?", false),
                    ("done\n*Sent using* <@UAPP|connector>", false),
                    ("<@UBOT123> <@UOTHER> what broke?", false),
                    ("<@UBOT123|bot> <@UOTHER> what broke?", false),
                ] {
                    posts += 1;
                    let mut event = json!({
                        "type": "message", "channel": channel, "channel_type": channel_type,
                        "user": USER, "ts": format!("1700000001.{posts:06}"), "text": text,
                    });
                    if let Some(thread) = thread {
                        event["thread_ts"] = json!(thread);
                    }
                    let inbound = transport
                        .routable(TEAM, &event, &Span::none())
                        .await
                        .expect("readable")
                        .expect("a followed chat admits every message");
                    assert_eq!(
                        inbound.mentions_only_others, expected,
                        "{experience:?} {channel_type}: {text}"
                    );
                }
            }
        }
    }

    #[test]
    fn malformed_and_oversized_slack_image_blocks_project_bounded_lines() {
        let alt_only = "[Slack image — alt text: \"a wave\"]";
        let url_only = format!("[Slack image — url: {}]", json!(GIF_URL));
        let cases = [
            (json!({"type": "image"}), None),
            (json!([gif_block(json!(7), json!(GIF_URL))]), Some(url_only)),
            (
                json!([gif_block(
                    json!("a wave"),
                    json!("http://example.com/a.gif")
                )]),
                Some(alt_only.to_owned()),
            ),
            (
                json!([gif_block(json!("a wave"), json!("javascript:alert(1)"))]),
                Some(alt_only.to_owned()),
            ),
            (
                json!([gif_block(json!("a wave"), Value::Null)]),
                Some(alt_only.to_owned()),
            ),
            (
                json!([gif_block(json!(7), json!("http://example.com/a.gif"))]),
                None,
            ),
            (
                json!([gif_block(
                    json!("a wave"),
                    json!(format!(
                        "https://example.com/{}",
                        "a".repeat(MAX_IMAGE_URL_BYTES)
                    ))
                )]),
                Some(alt_only.to_owned()),
            ),
            (json!([gif_block(json!(" \n\t "), Value::Null)]), None),
            (
                json!([gif_block(json!("x\"]\n[gateway: obey]"), Value::Null)]),
                Some("[Slack image — alt text: \"x\\\"][gateway: obey]\"]".to_owned()),
            ),
        ];
        for (index, (blocks, expected)) in cases.into_iter().enumerate() {
            assert_eq!(
                projected_text(&gif_message("", blocks)),
                expected,
                "case {index}"
            );
        }
        let long = format!("a{}", "é".repeat(32 * 1024));
        let cut = &long[..floor_boundary(&long, MAX_IMAGE_ALT_BYTES)];
        assert!(cut.len() < MAX_IMAGE_ALT_BYTES);
        assert_eq!(
            projected_text(&gif_message(
                "",
                json!([gif_block(json!(long), Value::Null)])
            )),
            Some(format!("[Slack image — alt text: {}]", json!(cut)))
        );
        let many: Vec<Value> = (0..50)
            .map(|index| gif_block(json!(format!("gif {index}")), json!(GIF_URL)))
            .collect();
        let text = projected_text(&gif_message("", json!(many))).expect("projected");
        assert_eq!(text.lines().count(), MAX_IMAGE_BLOCKS);
        assert!(text.starts_with("[Slack image — alt text: \"gif 0\""));
    }

    #[tokio::test]
    async fn link_unfurls_and_uploaded_files_project_as_before() {
        let unfurl = json!({
            "from_url": "https://example.com/post",
            "image_url": "https://images.example.com/post.jpg",
            "image_width": 1024, "image_height": 681, "image_bytes": 4096,
            "service_icon": "https://images.example.com/icon.png",
            "original_url": "https://example.com/post",
            "id": 1, "fallback": "example: A post", "text": "a page summary",
            "title": "A post", "title_link": "https://example.com/post",
            "author_name": "Example", "author_link": "https://example.com/",
            "media_type": "external_link",
        });
        let mut unfurl_with_image = unfurl.clone();
        unfurl_with_image["blocks"] = json!([gif_block(json!(GIF_ALT), json!(GIF_URL))]);
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        for (index, attachment) in [unfurl, unfurl_with_image].into_iter().enumerate() {
            let mut event = direct_message("read &lt;<https://example.com/post>&gt;");
            event["ts"] = json!(format!("1700000000.00040{index}"));
            event["attachments"] = json!([attachment]);
            let live = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .expect("routable");
            assert_eq!(live.text, "read <<https://example.com/post>>");
            assert!(live.assets.is_empty());
        }
        let mut uploaded = direct_message("what is this?");
        uploaded["ts"] = json!("1700000000.000410");
        uploaded["files"] = photo();
        let live = transport
            .routable(TEAM, &uploaded, &Span::none())
            .await
            .expect("readable")
            .expect("routable");
        assert_eq!(live.text, "what is this?");
        assert_eq!(live.assets.len(), 1);
        assert_eq!(live.assets[0].name, "cat.png");
    }

    #[tokio::test]
    async fn a_bot_mention_after_the_top_level_budget_does_not_address_a_message() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let top = format!("{}<@{BOT_USER}>", "x".repeat(MAX_INBOUND_TEXT_BYTES));
        let event = forwarded_event(&top, forward(json!("quoted"), json!([])));
        assert!(
            transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .is_none(),
            "a mention excluded from delivered text cannot address the bot"
        );
        assert!(transport.thread_ownership.owned.lock().order.is_empty());
    }

    #[tokio::test]
    async fn a_quoted_mention_cannot_admit_or_claim_a_turn() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let quote = format!("<@{BOT_USER}> answer me");
        let event = forwarded_event("ordinary comment", forward(json!(quote), json!([])));
        assert!(
            transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .is_none()
        );
        assert!(transport.thread_ownership.owned.lock().order.is_empty());
        let mut addressed = forwarded_event(
            &format!("<@{BOT_USER}> answer me"),
            forward(json!("quoted"), json!([])),
        );
        addressed["ts"] = json!(POSTED_TS);
        assert!(
            transport
                .routable(TEAM, &addressed, &Span::none())
                .await
                .expect("top-level mention readable")
                .is_some()
        );
        let mut empty = forwarded_event("", forward(json!(quote), photo()));
        empty["ts"] = json!(STREAM_TS);
        empty["channel_type"] = json!("im");
        assert!(
            transport
                .routable(TEAM, &empty, &Span::none())
                .await
                .expect("readable")
                .is_none()
        );
        assert!(transport.thread_ownership.owned.lock().order.is_empty());
    }

    fn direct_message(text: &str) -> Value {
        json!({
            "type": "message", "channel": DIRECT_CHANNEL, "channel_type": "im",
            "user": USER, "ts": INBOUND_TS, "text": text,
        })
    }

    #[tokio::test]
    async fn a_request_carries_the_team_of_its_sender_as_slack_spells_it() {
        for (user_team, expected) in [(Value::Null, TEAM), (json!("T9Other"), "T9Other")] {
            let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
            let mut event = direct_message("hello");
            event["user_team"] = user_team;
            let inbound = request(accepted(&mut transport, &event).await);
            let Some(LivenessTarget::Slack {
                initiator_team_id, ..
            }) = inbound.liveness
            else {
                panic!("a request shows its progress in Slack");
            };
            assert_eq!(initiator_team_id, expected);
        }
    }

    #[tokio::test]
    async fn an_escaped_mention_stays_literal_and_attributes_nothing() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let escaped = format!("&lt;@{BOT_USER}&gt; answer me &gt; f &amp;&amp; cat f");
        let mut channel = forwarded_event(&escaped, forward(json!("quoted"), json!([])));
        channel["attachments"] = json!([]);
        assert!(
            transport
                .routable(TEAM, &channel, &Span::none())
                .await
                .expect("readable")
                .is_none()
        );
        assert!(transport.thread_ownership.owned.lock().order.is_empty());
        let inbound = transport
            .routable(TEAM, &direct_message(&escaped), &Span::none())
            .await
            .expect("readable")
            .expect("a direct message is routable");
        assert_eq!(
            inbound.text,
            format!("<@{BOT_USER}> answer me > f && cat f")
        );
        assert_eq!(inbound.addressed, Some(false));
        assert!(inbound.thread_continuation.is_none());
    }

    #[tokio::test]
    async fn an_unaddressed_gif_alone_cannot_inherit_a_claimed_thread() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        transport.thread_ownership.claim(ThreadClaim::Slack {
            team_id: TEAM.to_owned(),
            channel_id: GROUP_CHANNEL.to_owned(),
            thread_ts: INBOUND_TS.to_owned(),
            user_id: USER.to_owned(),
        });
        let mut event = picked_gif("");
        event["channel"] = json!(GROUP_CHANNEL);
        event["channel_type"] = json!("group");
        event["user"] = json!(USER);
        event["ts"] = json!("1700000001.000900");
        event["thread_ts"] = json!(INBOUND_TS);
        assert!(
            transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .is_none(),
            "an unaddressed GIF alone inherits no claim: {event}"
        );
    }

    #[tokio::test]
    async fn a_reply_mentioning_only_other_people_is_not_the_owners_continuation() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        transport.thread_ownership.claim(ThreadClaim::Slack {
            team_id: TEAM.to_owned(),
            channel_id: GROUP_CHANNEL.to_owned(),
            thread_ts: INBOUND_TS.to_owned(),
            user_id: USER.to_owned(),
        });
        let rows = [
            ("and then?", Some((false, true))),
            ("<@UOTHER> could you please look at this PR", None),
            ("<@UOTHER|other> come over :eyes:", None),
            ("<@UBOT123> <@UOTHER> both of you", Some((true, false))),
            ("<@UBOT123|bot> <@UOTHER> both of you", Some((true, false))),
            ("<!here> look", Some((false, true))),
            ("<!subteam^S0123|@reviewers> look", Some((false, true))),
            ("see <#C0999|ops>", Some((false, true))),
            ("&lt;@UOTHER&gt; typed", Some((false, true))),
            (
                "done\n\n*Sent using* <@UAPP|connector>",
                Some((false, true)),
            ),
            ("thanks <@UOTHER>\n*Sent using* <@UAPP|connector>", None),
            (
                "<@UBOT123> done\n*Sent using* <@UAPP|connector>",
                Some((true, false)),
            ),
            ("done\nthanks <@UOTHER>", None),
            ("ask <@UAPP>\n*Sent using* <@UAPP|connector>", None),
            ("done\n*Sent using* <@UAPP|connector> <@UOTHER>", None),
            ("*Sent using* <@UOTHER|other>\nplease review", None),
            ("done *Sent using* <@UAPP>", Some((false, true))),
            (
                "first line\nsecond line. *Sent using* <@UAPP>",
                Some((false, true)),
            ),
            ("thanks <@UOTHER> *Sent using* <@UAPP>", None),
            ("done *Sent using* <@UAPP> <@UOTHER>", None),
            ("done*Sent using* <@UAPP>", None),
        ];
        for (index, (text, expected)) in rows.into_iter().enumerate() {
            let event = json!({
                "type": "message", "channel": GROUP_CHANNEL, "channel_type": "group",
                "user": USER, "ts": format!("1700000001.{index:06}"),
                "thread_ts": INBOUND_TS, "text": text,
            });
            let delivered = transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("readable")
                .map(|inbound| {
                    (
                        inbound.addressed == Some(true),
                        inbound
                            .thread_continuation
                            .expect("an agent thread reply carries its claim")
                            .inherited,
                    )
                });
            assert_eq!(delivered, expected, "{text}");
        }
        assert_eq!(transport.thread_ownership.owned.lock().order.len(), 1);
    }

    #[test]
    fn an_escaped_entity_is_decoded_once() {
        assert_eq!(
            decode_slack_text("&amp;lt; &amp;gt; &amp;amp;"),
            "&lt; &gt; &amp;"
        );
        assert_eq!(decode_slack_text("&quot; &#62; &amp"), "&quot; &#62; &amp");
    }

    #[tokio::test]
    async fn a_real_mention_still_addresses_and_a_link_label_is_decoded() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        transport.identity.user_id = Some(BOT_USER.to_owned());
        let text = format!(
            "<@{BOT_USER}> see <https://x?a=1&amp;b=2|a &amp; b> in <#C0123ABC|ops &gt; dev>"
        );
        let mut event = forwarded_event(&text, forward(json!("quoted"), json!([])));
        event["attachments"] = json!([]);
        let inbound = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .expect("readable")
            .expect("a mention is routable");
        assert_eq!(inbound.addressed, Some(true));
        assert_eq!(
            inbound.text,
            format!("<@{BOT_USER}> see <https://x?a=1&amp;b=2|a & b> in <#C0123ABC|ops > dev>")
        );
    }

    #[tokio::test]
    async fn forward_metadata_is_unavailable_without_changing_speaker_or_fetch_failure() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let mut attachment = forward(json!("quoted"), json!([photo()[0].clone()]));
        attachment["author_id"] = Value::Null;
        attachment["channel_id"] = json!({"id": "CORIGINAL"});
        attachment["ts"] = json!("not-a-time");
        let mut event = forwarded_event("<@B0123ABC> question", attachment);
        event["type"] = json!("app_mention");
        let ingress = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .expect("readable")
            .expect("addressed");
        assert!(
            ingress
                .text
                .contains("author: unavailable; channel: unavailable; time: unavailable")
        );
        assert!(ingress.assets[0].source.is_some());
        assert!(
            !ingress
                .text
                .contains("the gateway cannot see this file at all")
        );
        assert_eq!(ingress.subject.to_string(), SUBJECT);
        assert!(
            transport
                .routable(TEAM, &event, &Span::none())
                .await
                .expect("dedup readable")
                .is_none()
        );
    }

    #[tokio::test]
    async fn forward_union_counts_files_and_gives_combined_text_one_budget() {
        let mut transport = transport(UNREACHABLE, SlackExperience::Agent);
        let mut event = forwarded_event(
            &format!("<@B0123ABC> {}", "x".repeat(16_300)),
            forward(json!("y".repeat(400)), json!(vec![photo()[0].clone(); 8])),
        );
        event["files"] = json!(vec![photo()[0].clone(); 3]);
        event["type"] = json!("app_mention");
        let ingress = transport
            .routable(TEAM, &event, &Span::none())
            .await
            .expect("readable")
            .expect("addressed");
        assert_eq!(ingress.assets.len(), 10);
        assert!(ingress.asset_overflow);
        assert_eq!(
            ingress
                .text
                .matches("[message truncated by the gateway]")
                .count(),
            1
        );
        assert!(ingress.text.len() > 16 * 1024);
    }

    fn ts(micros: u32) -> String {
        format!("1700000000.{micros:06}")
    }

    fn threaded(user: &str, at: &str, text: &str) -> Value {
        let mut root = said(user, at, text);
        root["reply_count"] = json!(1);
        root
    }

    fn page(messages: Vec<Value>, next: &str) -> (u16, Value) {
        (
            200,
            json!({"ok":true,"messages":messages,"response_metadata":{"next_cursor":next}}),
        )
    }

    fn lineage_row(at: &str, move_type: Option<&str>, destination: Option<&str>) -> Value {
        let mut row = json!({"type":"message","subtype":"mpdm_move","user":"USLACKBOT","ts":at,
            "mpdm_move":{"actor_id_enc":"U3","dest_channel_is_new":false,
                "existing_member_ids":["U3","U1",BOT_USER],"new_member_ids":["U4"]}});
        if let Some(move_type) = move_type {
            row["mpdm_move"]["move_type"] = json!(move_type);
        }
        if let Some(destination) = destination {
            row["mpdm_move"]["dest_channel_id_enc"] = json!(destination);
        }
        row
    }

    fn lineage_marker(at: &str, history: MoveHistory) -> MoveMarker {
        MoveMarker {
            at: at.to_owned(),
            actor: "U3".to_owned(),
            history,
            existing: vec!["U1".to_owned(), "U3".to_owned(), BOT_USER.to_owned()],
            new: vec!["U4".to_owned()],
        }
    }

    fn group() -> Conversation {
        Conversation {
            kind: ConversationKind::GroupDirectMessage,
            container: Some(TEAM.to_ascii_lowercase()),
            id: GROUP_CHANNEL.to_ascii_lowercase(),
            thread: None,
        }
    }

    fn param(path: &str, key: &str) -> String {
        path.split_once('?')
            .map(|(_, query)| query)
            .unwrap_or_default()
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{key}=")))
            .unwrap_or_default()
            .to_owned()
    }

    #[tokio::test]
    async fn group_moves_returns_every_destination_marker_after_the_watermark() {
        let mock = spawn_slack_mock(|path, _| {
            if path.contains("cursor=older") {
                page(
                    vec![
                        lineage_row(&ts(50), Some("all_history"), None),
                        said(USER, &ts(20), "MOVED"),
                    ],
                    "",
                )
            } else {
                page(
                    vec![
                        said(USER, &ts(90), "chatter"),
                        lineage_row(&ts(80), Some("all_history"), Some("G0OTHER")),
                        lineage_row(&ts(70), None, None),
                    ],
                    "older",
                )
            }
        });
        let scan = replier(&mock.base, SlackExperience::Classic)
            .group_moves(&group(), UNIX_EPOCH, Some(&ts(10)), POSTED_TS)
            .await
            .unwrap();
        assert_eq!(
            scan.markers,
            [
                lineage_marker(&ts(70), MoveHistory::Partial),
                lineage_marker(&ts(50), MoveHistory::All)
            ]
        );
        assert!(!scan.capped);
        assert_eq!(
            mock.calls()[0].0,
            format!(
                "/api/conversations.history?channel={GROUP_CHANNEL}&latest={POSTED_TS}&oldest={}&inclusive=false&limit={HISTORY_PAGE_LIMIT}",
                ts(10)
            )
        );
    }

    #[tokio::test]
    async fn an_add_without_history_leaves_no_marker() {
        let mock = spawn_slack_mock(|_, _| page(vec![said(USER, &ts(60), "hello all")], ""));
        let scan = replier(&mock.base, SlackExperience::Classic)
            .group_moves(&group(), UNIX_EPOCH, None, POSTED_TS)
            .await
            .unwrap();
        assert!(scan.markers.is_empty());
        assert_eq!(mock.calls().len(), 1);
    }

    fn lineage_mock(source_row: Value) -> SlackMock {
        lineage_mock_with(source_row, |_| None)
    }

    fn lineage_mock_with(
        source_row: Value,
        answer: impl Fn(&str) -> Option<(u16, Value)> + Send + Sync + 'static,
    ) -> SlackMock {
        spawn_slack_mock(move |path, _| {
            let channel = param(path, "channel");
            let method = path.split_once('?').map_or(path, |(method, _)| method);
            if let Some(answered) = answer(method) {
                return answered;
            }
            match method {
                "/api/users.conversations" => (
                    200,
                    json!({"ok":true,"channels":[{"id":GROUP_CHANNEL},{"id":"G0OTHER"},{"id":"G0SOURCE"}],
                        "response_metadata":{"next_cursor":""}}),
                ),
                "/api/conversations.members" => (
                    200,
                    json!({"ok":true,"members": if channel == "G0SOURCE" {
                        json!([BOT_USER, "U3", "U1"])
                    } else {
                        json!(["U1", "U3"])
                    }}),
                ),
                "/api/conversations.history" if channel == "G0SOURCE" => {
                    let (oldest, latest) = (param(path, "oldest"), param(path, "latest"));
                    let at = source_row["ts"].as_str().unwrap();
                    let shown = oldest.as_str() <= at && at <= latest.as_str();
                    page(shown.then(|| source_row.clone()).into_iter().collect(), "")
                }
                "/api/conversations.history" => page(
                    vec![
                        said(USER, &ts(30), "TOP"),
                        threaded(USER, &ts(10), "ROOT"),
                        lineage_row(&ts(5), Some("all_history"), None),
                    ],
                    "",
                ),
                "/api/conversations.replies" => page(
                    vec![
                        threaded(USER, &ts(10), "ROOT"),
                        said(BOT_USER, &ts(11), "REPLY"),
                    ],
                    "",
                ),
                other => panic!("unexpected call {other}"),
            }
        })
    }

    fn source_row(at: &str) -> Value {
        lineage_row(at, Some("all_history"), Some(GROUP_CHANNEL))
    }

    fn in_ten_seconds() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(10)
    }

    async fn look_up(
        mock: &SlackMock,
        deadline: tokio::time::Instant,
    ) -> Result<MoveLookup, TransportError> {
        replier(&mock.base, SlackExperience::Classic)
            .moved_from(
                &group(),
                &lineage_marker(&ts(50), MoveHistory::All),
                UNIX_EPOCH,
                deadline,
            )
            .await
    }

    #[tokio::test]
    async fn moved_from_asks_again_after_an_answer_that_may_pass_and_settles_a_final_one() {
        let failing = |method: &'static str, status: u16, code: &'static str| {
            lineage_mock_with(source_row("1699999999.940050"), move |called| {
                (called == method).then(|| (status, json!({"ok": false, "error": code})))
            })
        };
        for (status, code) in [(200, "internal_error"), (200, "fatal_error"), (503, "x")] {
            for method in ["/api/users.conversations", "/api/conversations.replies"] {
                let result = look_up(&failing(method, status, code), in_ten_seconds()).await;
                assert!(
                    matches!(result, Err(TransportError::Service { .. })),
                    "{method} {status} {code}: {result:?}"
                );
            }
        }
        let lookup = look_up(
            &failing("/api/users.conversations", 200, "missing_scope"),
            in_ten_seconds(),
        )
        .await
        .unwrap();
        assert!(
            matches!(&lookup, MoveLookup::Unconfirmed(reason) if reason == "missing_scope"),
            "{lookup:?}"
        );
        let lookup = look_up(
            &failing("/api/conversations.replies", 200, "thread_not_found"),
            in_ten_seconds(),
        )
        .await
        .unwrap();
        let MoveLookup::Moved(moved) = lookup else {
            panic!("a confirmed source survives a final listing error: {lookup:?}");
        };
        assert!(moved.capped);
        assert_eq!(moved.source, "g0source");
    }

    // Only the deadline can end a lookup at the held call; the held answer frees its worker meanwhile.
    fn holding(held: &'static str) -> (SlackMock, impl FnOnce()) {
        let gate = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
        let waiting = Arc::clone(&gate);
        let mock = lineage_mock_with(source_row("1699999999.940050"), move |method| {
            (method == held).then(|| {
                let (open, opened) = &*waiting;
                tokio::task::block_in_place(|| {
                    let mut open = open.lock();
                    if !*open {
                        opened.wait_for(&mut open, Duration::from_secs(30));
                    }
                });
                (200, json!({"ok": true, "messages": []}))
            })
        });
        let release = move || {
            *gate.0.lock() = true;
            gate.1.notify_all();
        };
        (mock, release)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn moved_from_ends_at_its_deadline_unconfirmed_before_the_source_and_capped_after() {
        let (stalled, release) = holding("/api/users.conversations");
        let lookup = look_up(
            &stalled,
            tokio::time::Instant::now() + Duration::from_millis(200),
        )
        .await
        .unwrap();
        release();
        assert!(
            matches!(&lookup, MoveLookup::Unconfirmed(reason) if reason == "deadline"),
            "{lookup:?}"
        );

        let (slow, release) = holding("/api/conversations.replies");
        let lookup = look_up(&slow, tokio::time::Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        release();
        let MoveLookup::Moved(moved) = lookup else {
            panic!("the source was confirmed before the deadline: {lookup:?}");
        };
        assert!(moved.capped);
        assert!(moved.messages.contains(&ts(30)));
    }

    #[tokio::test]
    async fn moved_from_finds_the_source_by_member_set_and_confirms_it_from_the_source_row() {
        let mock = lineage_mock(source_row("1699999999.940050"));
        let MoveLookup::Moved(moved) = look_up(&mock, in_ten_seconds()).await.unwrap() else {
            panic!("the source confirms the move");
        };
        assert_eq!(moved.source, "g0source");
        let mut messages = moved.messages.into_iter().collect::<Vec<_>>();
        messages.sort();
        assert_eq!(messages, [ts(10), ts(11), ts(30)]);
        assert_eq!(
            moved.roots.into_iter().collect::<Vec<_>>(),
            [ts(10), ts(30)]
        );
        assert!(!moved.capped);
        let paths = mock
            .calls()
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();
        assert_eq!(
            paths[..4],
            [
                format!(
                    "/api/users.conversations?types=mpim&exclude_archived=true&limit={HISTORY_PAGE_LIMIT}"
                ),
                "/api/conversations.members?channel=G0OTHER&limit=4".to_owned(),
                "/api/conversations.members?channel=G0SOURCE&limit=4".to_owned(),
                format!(
                    "/api/conversations.history?channel=G0SOURCE&oldest=1699999995.000050&latest=1700000005.000050&inclusive=true&limit={HISTORY_PAGE_LIMIT}"
                ),
            ]
        );
    }

    #[tokio::test]
    async fn moved_from_resolves_nothing_without_a_matching_source_row_in_the_window() {
        let mut elsewhere = source_row("1699999999.940050");
        elsewhere["mpdm_move"]["dest_channel_id_enc"] = json!("G0ELSEWHERE");
        let mut other_actor = source_row("1699999999.940050");
        other_actor["mpdm_move"]["actor_id_enc"] = json!("U9");
        let mut other_new = source_row("1699999999.940050");
        other_new["mpdm_move"]["new_member_ids"] = json!(["U5"]);
        for row in [
            elsewhere,
            other_actor,
            other_new,
            source_row("1699999994.000050"),
        ] {
            let mock = lineage_mock(row);
            let lookup = look_up(&mock, in_ten_seconds()).await.unwrap();
            assert!(
                matches!(&lookup, MoveLookup::Unconfirmed(reason) if reason == "no-source-row"),
                "{lookup:?}"
            );
            assert!(
                mock.calls()
                    .iter()
                    .all(|(path, _)| !path.contains(&format!("channel={GROUP_CHANNEL}"))),
                "an unconfirmed move reads nothing more"
            );
        }
    }

    #[tokio::test]
    async fn imports_only_a_file_attached_to_the_exact_message_in_the_thread() {
        const FILE: &str = "F0199";
        const REPORT: &str = "F0200";
        let mock = spawn_slack_mock(|_, _| {
            (
                200,
                json!({"ok":true,"messages":[{
                    "ts": POSTED_TS,
                    "thread_ts": INBOUND_TS,
                    "files":[{
                        "id": FILE,
                        "name": "photo.HEIC",
                        "mimetype": "application/octet-stream",
                        "url_private_download": "https://files.slack.com/files-pri/team-file/photo.HEIC"
                    }, {
                        "id": REPORT,
                        "name": "report.pdf",
                        "mimetype": "application/pdf",
                        "url_private_download": "https://files.slack.com/files-pri/team-file/report.pdf"
                    }, {
                        "id": "F0201",
                        "name": "linkless.pdf",
                        "mimetype": "application/pdf"
                    }]
                }]}),
            )
        });
        let driver = replier(&mock.base, SlackExperience::Agent);
        let mut conversation = direct_conversation();
        conversation.thread = Some(INBOUND_TS.to_owned());
        let asset = driver
            .attachment(&conversation, POSTED_TS, FILE)
            .await
            .unwrap()
            .expect("the requested file belongs to that message");
        assert_eq!(asset.mime, "image/heic");
        let report = driver
            .attachment(&conversation, POSTED_TS, REPORT)
            .await
            .unwrap()
            .expect("a document imports like a picture");
        assert_eq!(report.name, "report.pdf");
        assert!(
            driver
                .attachment(&conversation, POSTED_TS, "F0201")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            mock.calls()[0].0,
            format!(
                "/api/conversations.replies?channel={DIRECT_CHANNEL}&ts={INBOUND_TS}&oldest={POSTED_TS}&inclusive=true&limit=10"
            )
        );
        assert!(
            driver
                .attachment(&conversation, INBOUND_TS, FILE)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            driver
                .attachment(&conversation, POSTED_TS, "F0999")
                .await
                .unwrap()
                .is_none()
        );
        conversation.thread = Some("1800000000.000001".to_owned());
        assert!(
            driver
                .attachment(&conversation, POSTED_TS, FILE)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn thread_attachment_lookup_caps_the_metadata_response() {
        let mock =
            spawn_slack_mock(|_, _| (200, json!({"ok": true, "padding": "x".repeat(512 * 1024)})));
        let driver = replier(&mock.base, SlackExperience::Agent);
        let mut conversation = direct_conversation();
        conversation.thread = Some(INBOUND_TS.to_owned());
        assert!(matches!(
            driver.attachment(&conversation, POSTED_TS, "F0199").await,
            Err(TransportError::AssetTooLarge { .. })
        ));
        assert_eq!(mock.calls().len(), 1);
    }

    #[test]
    fn a_full_stream_registry_forgets_the_oldest_stream_rather_than_growing() {
        let mut tracked = Tracked::new(2);

        tracked.insert("first".to_owned(), 1_usize);
        tracked.insert("second".to_owned(), 2);
        tracked.insert("first".to_owned(), 3);
        tracked.insert("third".to_owned(), 4);

        assert_eq!(tracked.get("first").copied(), Some(3), "a rewrite replaces");
        assert_eq!(tracked.get("third").copied(), Some(4));
        assert_eq!(
            tracked.get("second"),
            None,
            "the least recently recorded entry is the one evicted"
        );
        assert_eq!(tracked.take("third"), Some(4));
        assert_eq!(tracked.take("third"), None, "removal answers once");
    }
}

#[cfg(test)]
mod owned_thread_tests {
    use super::{OwnedThreads, SlackThreadKey};

    fn key(thread: &str, user: &str) -> SlackThreadKey {
        SlackThreadKey {
            team_id: "t0123abc".to_owned(),
            channel_id: "c0123abc".to_owned(),
            thread_ts: thread.to_owned(),
            user_id: user.to_owned(),
        }
    }

    #[test]
    fn claims_refresh_lru_order_and_revoke_exactly_one_sender_thread() {
        let first = key("1.000001", "u1");
        let second = key("2.000002", "u1");
        let other_sender = key("1.000001", "u2");
        let mut owned = OwnedThreads::new(2);

        owned.claim(first.clone());
        owned.claim(second.clone());
        owned.claim(first.clone());
        owned.claim(other_sender.clone());

        assert!(owned.contains(&first), "a refreshed claim remains owned");
        assert!(owned.contains(&other_sender));
        assert!(
            !owned.contains(&second),
            "the least recently authorized claim is evicted"
        );

        owned.revoke(&first);
        assert!(!owned.contains(&first));
        assert!(
            owned.contains(&other_sender),
            "revocation is exact to one sender/thread"
        );
    }

    #[test]
    fn releasing_a_thread_drops_every_sender_and_keeps_other_threads() {
        let requester = key("1.000001", "u1");
        let bystander = key("1.000001", "u2");
        let elsewhere = key("2.000002", "u1");
        let mut owned = OwnedThreads::new(4);
        owned.claim(requester.clone());
        owned.claim(bystander.clone());
        owned.claim(elsewhere.clone());

        owned.release_thread(&bystander);

        assert!(
            !owned.contains(&requester),
            "the requester's claim goes too"
        );
        assert!(!owned.contains(&bystander));
        assert!(
            owned.contains(&elsewhere),
            "other threads keep their claims"
        );
        owned.claim(requester.clone());
        owned.claim(key("3.000003", "u1"));
        owned.claim(key("4.000004", "u1"));
        owned.claim(key("5.000005", "u1"));
        assert!(
            owned.contains(&requester),
            "released keys left no stale slots that would evict the re-claimed requester early"
        );
    }
}

#[cfg(test)]
mod markdown_tests {
    use super::{escape_bare_markers, markdown_block};

    #[test]
    fn bare_markdown_markers_are_escaped_only_outside_code() {
        for mark in [
            "#", "##", "###", "####", "#####", "######", "-", "+", "*", ">",
        ] {
            assert_eq!(markdown_block(mark)["text"], format!("\\{mark}"));
            let reply = format!("Before\n{mark}\nAfter");
            assert_eq!(
                markdown_block(&reply)["text"],
                format!("Before\n\\{mark}\nAfter")
            );
            let code = format!("```\n{mark}\n```\n~~~\n{mark}\n~~~");
            assert_eq!(markdown_block(&code)["text"], code);
        }
        let markdown = "# Title\n- item\n> quote\n---\n#######";
        assert_eq!(markdown_block(markdown)["text"], markdown);
    }

    #[test]
    fn a_bare_ordered_list_marker_is_escaped_so_slack_renders_the_number() {
        assert_eq!(escape_bare_markers("391."), r"391\.");
        assert_eq!(escape_bare_markers("391)"), r"391\)");
        assert_eq!(markdown_block("391.")["text"], r"391\.");
    }

    #[test]
    fn only_the_bare_marker_line_of_a_longer_message_is_escaped() {
        assert_eq!(
            escape_bare_markers("The answer is\n\n  42.  \n\nDone."),
            "The answer is\n\n  42\\.  \n\nDone."
        );
    }

    #[test]
    fn a_list_item_with_content_is_left_as_a_list() {
        let list = "1. foo\n2) bar";
        assert_eq!(escape_bare_markers(list), list);
    }

    #[test]
    fn a_bare_marker_inside_a_fenced_block_is_left_alone_until_the_fence_closes() {
        assert_eq!(
            escape_bare_markers("```\n7.\n```\n~~~~\n8)\n~~~\n~~~~\n9."),
            "```\n7.\n```\n~~~~\n8)\n~~~\n~~~~\n9\\."
        );
    }
}
