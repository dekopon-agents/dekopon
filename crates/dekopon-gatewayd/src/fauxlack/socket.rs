use std::{collections::BTreeMap, io, sync::Arc, time::Duration};

use dekopon_agent::{BudgetLimit, CancelSource};
use dekopon_broker_protocol::ChatTransportKind;
use dekopon_concurrency::{Queue, Receiver, Refuse, Semaphore, offload};
use dekopon_core::base64::{Engine as _, STANDARD};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::{
        UnixListener, UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::oneshot,
    task::JoinSet,
};

use super::{
    Fauxlack, File, Server,
    bind::{SocketGuard, bind},
    request::{self, Checked, Invalid, Spot},
    upload::{Upload, UploadError},
    wire::{self, FILE_CHUNK_BYTES, FileChunk, MAX_LINE_BYTES, Outcome},
    world::{Arrival, Draft, Message, Publication, Step, Watch, number},
};
use crate::{
    ResolvedConfig, TransportConfig,
    message_status::{Tracking, TurnEnd, TurnWatch},
    session::MessageOutcome,
    transport::{TransportError, receive_span},
};

const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECTIONS: usize = 64;
const OPEN_TURNS: usize = 256;
const STEPS: usize = 256;
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error(transparent)]
    Invalid(#[from] Invalid),
    #[error("this line is over {} KiB; send longer text as a file", MAX_LINE_BYTES / 1024)]
    LineTooLong,
    #[error("this line is not a request: {0}")]
    Malformed(#[from] serde_json::Error),
    #[error("nothing was posted here to stop")]
    NothingPosted,
    #[error(transparent)]
    Upload(#[from] UploadError),
    #[error("the gateway could not take the files: {0}")]
    Files(dekopon_core::TaskOutcome),
    #[error("the gateway could not take the files: {0}")]
    Blob(#[from] dekopon_model::asset::BlobError),
    #[error("the pretend chat did not take the message: {0}")]
    Post(#[source] super::PostError),
    #[error(
        "the gateway is already stopping and takes no stop; it ends the turn itself if the answer takes too long"
    )]
    StopTooLate(#[source] super::PostError),
    #[error("the gateway is full; try again when a running turn has ended")]
    Busy(#[source] dekopon_concurrency::TryAcquireError),
}

impl Refusal {
    const fn outcome(&self) -> Outcome {
        match self {
            Self::Busy(_) | Self::Post(super::PostError::Full) => Outcome::Busy,
            Self::Invalid(_)
            | Self::LineTooLong
            | Self::Malformed(_)
            | Self::NothingPosted
            | Self::Upload(_)
            | Self::Files(_)
            | Self::Blob(_)
            | Self::Post(_)
            | Self::StopTooLate(_) => Outcome::Refused,
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum Ended {
    #[error("{0}")]
    Refused(#[from] Refusal),
    #[error("the connection broke")]
    Connection(#[from] io::Error),
    #[error("the command stopped reading")]
    Stuck(#[from] tokio::time::error::Elapsed),
    #[error("a line could not be written as JSON")]
    Encode(#[source] serde_json::Error),
}

pub(crate) async fn listen(
    config: &ResolvedConfig,
    tasks: &mut JoinSet<()>,
) -> Result<(), TransportError> {
    let (Some(path), Some(world)) = (&config.fauxlack_socket, &config.service.fauxlack) else {
        return Ok(());
    };
    let agents = config
        .transports
        .iter()
        .filter_map(|transport| match transport {
            TransportConfig::Fauxlack { server, bot, .. } => {
                Some((world.find(server)?, bot.clone()))
            }
            TransportConfig::SlackSocketMode { .. }
            | TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. }
            | TransportConfig::WhatsappCloudApi { .. }
            | TransportConfig::GithubWebhook { .. }
            | TransportConfig::CheckWebhook { .. } => None,
        })
        .collect();
    tasks.spawn(serve(bind(path).await?, world.clone(), agents));
    Ok(())
}

async fn serve(
    (listener, _guard): (UnixListener, SocketGuard),
    world: Fauxlack,
    agents: Vec<(Server, String)>,
) {
    // A post before its agent is here would reach nobody, so early callers wait in the backlog.
    for (server, agent) in &agents {
        server.until_attached(agent).await;
    }
    let turns = Arc::new(Semaphore::refusing("fauxlack.turns", OPEN_TURNS));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept(), if connections.len() < CONNECTIONS => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(Connection::new(stream, &world, &turns).run());
                }
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_fauxlack_accept_failed",
                        class: error.kind(),
                        error: &error
                    );
                    tokio::time::sleep(ACCEPT_RETRY).await;
                }
            },
            Some(finished) = connections.join_next() => if let Err(error) = finished {
                dekopon_core::error_event!(
                    event: "gateway_fauxlack_connection_failed",
                    class: dekopon_core::TaskOutcome::from_join_error(error).category()
                );
            },
        }
    }
}

struct Connection {
    reader: BufReader<OwnedReadHalf>,
    lines: Lines,
    world: Fauxlack,
    turns: Arc<Semaphore<Refuse>>,
}

struct Lines {
    writer: OwnedWriteHalf,
    contents: bool,
}

struct Turn {
    agent: String,
    ended: oneshot::Receiver<TurnEnd>,
}

impl Connection {
    fn new(stream: UnixStream, world: &Fauxlack, turns: &Arc<Semaphore<Refuse>>) -> Self {
        let (reader, writer) = stream.into_split();
        Self {
            reader: BufReader::new(reader),
            lines: Lines {
                writer,
                contents: false,
            },
            world: world.clone(),
            turns: Arc::clone(turns),
        }
    }

    async fn run(mut self) {
        let ended = match self.answer().await {
            Err(Ended::Refused(refusal)) => {
                tracing::info!(
                    name: "gateway.fauxlack.request.refused",
                    error = %refusal,
                    "gateway.fauxlack.request.refused"
                );
                self.lines
                    .send(&wire::Line::Refused {
                        reason: refusal.to_string(),
                        outcome: refusal.outcome(),
                    })
                    .await
            }
            ended => ended,
        };
        if let Err(error) = ended {
            tracing::debug!(
                name: "gateway.fauxlack.connection.ended",
                error = %dekopon_core::error_chain(&error),
                "gateway.fauxlack.connection.ended"
            );
        }
    }

    async fn answer(&mut self) -> Result<(), Ended> {
        let line = match next_line(&mut self.reader).await? {
            Line::Text(line) => line,
            Line::TooLong => return Err(Refusal::LineTooLong.into()),
            Line::End => return Ok(()),
        };
        match serde_json::from_slice(&line).map_err(Refusal::from)? {
            wire::Request::Post(post) => {
                self.lines.contents = post.contents;
                let post = request::post(&self.world, post).map_err(Refusal::from)?;
                self.post(post).await
            }
            wire::Request::Read(read) => {
                self.lines.contents = read.contents;
                let spot = request::read(&self.world, &read.place).map_err(Refusal::from)?;
                self.read(&spot).await
            }
            wire::Request::Stop => Err(Refusal::NothingPosted.into()),
        }
    }

    async fn read(&mut self, spot: &Spot) -> Result<(), Ended> {
        let mut messages = spot
            .server
            .snapshot(|message| {
                message.container == spot.container
                    && (spot.thread.is_none() || message.thread == spot.thread)
            })
            .messages;
        messages.sort_by_key(|message| message.thread.as_deref().and_then(number));
        for message in &messages {
            self.lines.message(&spot.server, message).await?;
        }
        self.lines.send(&wire::Line::Shown).await
    }

    async fn post(&mut self, post: Checked) -> Result<(), Ended> {
        let Checked {
            spot:
                Spot {
                    server,
                    container,
                    thread,
                },
            person,
            text,
            upload,
        } = post;
        let files = self.receive(&server, upload).await?;
        let agents = server
            .container(&container)
            .map(|container| server.addressed(container, &text))
            .unwrap_or_default();
        // The pretend chat keeps the post and what answers it until this and every turn it asks for end.
        let following = Arc::new(());
        let mut arrivals = BTreeMap::new();
        let mut turns = Vec::new();
        let mut named = Vec::new();
        for agent in agents {
            let held = self.turns.try_acquire().map_err(Refusal::Busy)?;
            let received = receive_span(ChatTransportKind::Fauxlack);
            let trace = received.in_scope(|| dekopon_agent::session_trace_parent().trace());
            let (answer, ended) = oneshot::channel();
            let tracking =
                Tracking::watched(TurnWatch { answer, held }, Some(Arc::clone(&following)));
            arrivals.insert(agent.clone(), Arrival { received, tracking });
            named.push(wire::Turn {
                agent: agent.clone(),
                trace: trace.to_string(),
            });
            turns.push(Turn { agent, ended });
        }
        let (sender, steps) = Queue::refusing("fauxlack.steps", STEPS);
        let posted = server
            .publish_watched(
                Draft {
                    author: &person,
                    container: &container,
                    thread: thread.as_deref(),
                    text: &text,
                    context: None,
                    files,
                    answers: None,
                    publication: Publication::Posted,
                },
                Watch {
                    arrivals,
                    steps: Some(sender),
                    asked: Arc::downgrade(&following),
                },
            )
            .await
            .map_err(Refusal::Post)?;
        let message = posted.message();
        self.lines
            .send(&wire::Line::Posted {
                id: message.id.clone(),
                place: container,
                thread: message.thread.clone(),
                note: turns.is_empty().then(|| unheard(&server, message)),
                turns: named,
            })
            .await?;
        self.follow(&server, message, turns, steps).await
    }

    async fn receive(
        &mut self,
        server: &Server,
        mut upload: Upload,
    ) -> Result<Vec<Arc<File>>, Ended> {
        let assets = loop {
            if let Some(assets) = upload.complete().await.map_err(Refusal::from)? {
                break assets;
            }
            let line = match next_line(&mut self.reader).await? {
                Line::Text(line) => line,
                Line::TooLong => return Err(Refusal::LineTooLong.into()),
                Line::End => return Err(Refusal::from(upload.unfinished()).into()),
            };
            match serde_json::from_slice::<FileChunk<'_>>(&line) {
                Ok(chunk) => upload.write(&chunk.data).await.map_err(Refusal::from)?,
                Err(error) => return Err(Refusal::from(upload.interrupted(error)).into()),
            }
        };
        let mut files = Vec::with_capacity(assets.len());
        for asset in assets {
            let bytes = offload(move || asset.blob.read())
                .await
                .map_err(|error| Refusal::Files(error.into()))?
                .map_err(Refusal::from)?;
            files.push((asset.name, asset.mime, bytes));
        }
        Ok(server.new_files(files))
    }

    async fn follow(
        &mut self,
        server: &Server,
        asked: &Message,
        turns: Vec<Turn>,
        mut steps: Receiver<Step>,
    ) -> Result<(), Ended> {
        let Self { reader, lines, .. } = self;
        let mut changes = server.changes();
        let mut answered = 0;
        let agents: Vec<_> = turns.iter().map(|turn| turn.agent.clone()).collect();
        let mut running: FuturesUnordered<_> = turns
            .into_iter()
            .map(|turn| dekopon_concurrency::wait("fauxlack.turn_end", turn.ended))
            .collect();
        let mut control = std::pin::pin!(next_line(reader));
        let mut listening = true;
        while !running.is_empty() {
            tokio::select! {
                biased;
                Some(step) = steps.recv() => lines.step(step).await?,
                Some(ended) = running.next() => {
                    while let Ok(step) = steps.try_recv() {
                        lines.step(step).await?;
                    }
                    answered = lines.answers(server, asked, answered).await?;
                    lines.send(&ending(server, asked, ended)).await?;
                }
                Ok(()) = changes.changed() => {
                    answered = lines.answers(server, asked, answered).await?;
                }
                line = &mut control, if listening => {
                    listening = false;
                    match line? {
                        Line::Text(line) => match serde_json::from_slice(&line)
                            .map_err(Refusal::from)?
                        {
                            wire::Request::Stop => for agent in &agents {
                                server.stop(asked, agent).await.map_err(Refusal::StopTooLate)?;
                            },
                            wire::Request::Post(_) | wire::Request::Read(_) => {
                                tracing::debug!(name: "gateway.fauxlack.request.second", "gateway.fauxlack.request.second");
                            }
                        },
                        // The command is gone, and the turn it asked for runs on.
                        Line::End => return Ok(()),
                        Line::TooLong => return Err(Refusal::LineTooLong.into()),
                    }
                }
            }
        }
        Ok(())
    }
}

fn unheard(server: &Server, message: &Message) -> String {
    let mut agents = server.agents();
    agents.retain(|agent| {
        server
            .container(&message.container)
            .is_some_and(|container| container.members.contains(agent))
    });
    request::mention(server, &agents).map_or_else(
        || format!("No agent is in {}, so nothing answers.", message.container),
        |mention| format!("This text mentions no agent, so nothing answers. {mention}"),
    )
}

fn ending(
    server: &Server,
    asked: &Message,
    ended: Result<TurnEnd, oneshot::error::RecvError>,
) -> wire::Line {
    let (outcome, reason) = match ended {
        Ok(end) if end.outcome == MessageOutcome::Unauthorized => (
            Outcome::Refused,
            server.person(&asked.author).map(|person| {
                format!(
                    "The broker's policy does not let {} use this agent here; its log says why under the trace id.",
                    person.subject.canonical()
                )
            }),
        ),
        Ok(end) => {
            let (outcome, reason) = outcome(end);
            (outcome, reason.map(ToOwned::to_owned))
        }
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_fauxlack_turn_dropped",
                class: "unanswered",
                error: &error
            );
            (
                Outcome::Failed,
                Some("The gateway let this message go without an answer.".to_owned()),
            )
        }
    };
    wire::Line::Ended { outcome, reason }
}

impl Lines {
    async fn send(&mut self, line: &impl serde::Serialize) -> Result<(), Ended> {
        let mut line = serde_json::to_vec(line).map_err(Ended::Encode)?;
        line.push(b'\n');
        tokio::time::timeout(WRITE_TIMEOUT, self.writer.write_all(&line)).await??;
        Ok(())
    }

    async fn step(&mut self, Step { agent, call }: Step) -> Result<(), Ended> {
        self.send(&wire::Line::Call { agent, call }).await
    }

    async fn answers(
        &mut self,
        server: &Server,
        asked: &Message,
        mut answered: u64,
    ) -> Result<u64, Ended> {
        for (completed, message) in server.answers(&asked.id, answered) {
            self.message(server, &message).await?;
            answered = completed;
        }
        Ok(answered)
    }

    async fn message(&mut self, server: &Server, message: &Message) -> Result<(), Ended> {
        let files = message.files.iter().map(|file| wire::File {
            name: file.name.clone(),
            mime: file.mime.clone(),
            bytes: file.bytes.len() as u64,
        });
        self.send(&wire::Line::Message(wire::Message {
            id: message.id.clone(),
            thread: message.thread.clone(),
            author: message.author.clone(),
            name: server
                .person(&message.author)
                .map_or_else(String::new, |person| person.name.clone()),
            text: message.text.clone(),
            context: message.context.clone(),
            files: files.collect(),
        }))
        .await?;
        if self.contents {
            for chunk in message
                .files
                .iter()
                .flat_map(|file| file.bytes.chunks(FILE_CHUNK_BYTES))
            {
                self.send(&FileChunk {
                    data: STANDARD.encode(chunk).into(),
                })
                .await?;
            }
        }
        Ok(())
    }
}

fn outcome(end: TurnEnd) -> (Outcome, Option<&'static str>) {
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

enum Line {
    Text(Vec<u8>),
    TooLong,
    End,
}

async fn next_line(reader: &mut (impl AsyncBufRead + Unpin)) -> std::io::Result<Line> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_caller_that_never_reads_is_dropped_at_the_write_deadline() {
        let (socket, _caller) = UnixStream::pair().unwrap();
        let mut lines = Lines {
            writer: socket.into_split().1,
            contents: false,
        };
        let started = tokio::time::Instant::now();
        let line = "x".repeat(MAX_LINE_BYTES - 3);
        let stalled = loop {
            if let Err(error) = lines.send(&line).await {
                break error;
            }
        };
        assert!(matches!(stalled, Ended::Stuck(_)));
        assert!(started.elapsed() >= WRITE_TIMEOUT);
    }
}
