use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_concurrency::{
    Backpressure, Mutex, OffloadError, Queue, Receiver, Semaphore, Sender, offload,
};
use futures_util::{StreamExt as _, future::join, stream::FuturesUnordered};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};
use tracing::{Instrument as _, Span};

use super::{
    HISTORY_PAGE_LIMIT, Observation, SlackChannelKind, SlackReplier, canonical_timestamp, may_pass,
    slack_instant, slack_timestamp, timed,
};
use crate::{
    store::{DurableStore, StoreFailed},
    transport::{InboundMessage, ReplyTarget, TransportError},
};

// Slack stamps messages with its own clock, and the saved time can come from this host's.
const OVERLAP: Duration = Duration::from_secs(5);
const LOOK_BACK: Duration = Duration::from_secs(60 * 60);
const SAVE_EVERY: Duration = Duration::from_secs(60);
// Slack's last try of a message comes about six minutes after its first.
const SLACK_RETRIES: Duration = Duration::from_secs(10 * 60);
const MAX_KNOWN: usize = 4096;
pub(super) const READ_TIME: Duration = Duration::from_secs(3 * 60);
const LIST_PAGES: usize = 10;
const OWNED_LIST_PAGES: usize = 3;
const REPLY_PAGES: usize = 10;
const READ_BUFFER: usize = 8;
const READS_AT_ONCE: usize = 4;
const SECOND_TRY: Duration = Duration::from_secs(1);
const MAX_HELD: usize = 1024;

// Slack's fixed-width timestamps sort as text.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub(super) struct Stamp(String);

impl Stamp {
    pub(super) fn parse(ts: &str) -> Option<Self> {
        canonical_timestamp(ts).then(|| Self(ts.to_owned()))
    }

    fn at(time: SystemTime) -> Self {
        Self(slack_timestamp(time))
    }

    fn earlier(&self, by: Duration) -> Self {
        slack_instant(&self.0)
            .and_then(|at| at.checked_sub(by))
            .map_or_else(|| self.clone(), Self::at)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Line {
    key: String,
    ts: Stamp,
}

impl Line {
    pub(super) fn of(team: &str, event: &Value) -> Option<Self> {
        if !matches!(event["type"].as_str(), Some("message" | "app_mention"))
            || event["subtype"] == "message_changed"
        {
            return None;
        }
        event["user"].as_str()?;
        let ts = Stamp::parse(event["ts"].as_str()?)?;
        Some(Self {
            key: delivery_key(team, event["channel"].as_str()?, &ts.0),
            ts,
        })
    }

    pub(super) fn of_message(team: &str, message: &InboundMessage) -> Option<Self> {
        let ts = message.message_id.native_id()?;
        let ReplyTarget::Slack { channel, .. } = &message.reply else {
            return None;
        };
        Some(Self {
            key: delivery_key(team, channel, ts),
            ts: Stamp::parse(ts)?,
        })
    }

    pub(super) fn key(&self) -> &str {
        &self.key
    }

    pub(super) fn ts(&self) -> &Stamp {
        &self.ts
    }
}

pub(super) fn delivery_key(team: &str, channel: &str, ts: &str) -> String {
    format!("{team}:{channel}:{ts}").to_ascii_lowercase()
}

#[derive(Clone, Deserialize, Serialize)]
struct ReadLine {
    key: String,
    at: Stamp,
}

#[derive(Clone, Deserialize, Serialize)]
struct Saved {
    until: Stamp,
    received: VecDeque<Line>,
    read: VecDeque<ReadLine>,
    unacknowledged: VecDeque<Line>,
}

impl Saved {
    fn knows(&self, key: &str) -> bool {
        self.received.iter().any(|line| line.key == key)
            || self.read.iter().any(|line| line.key == key)
    }

    fn forget_covered(&mut self, now: SystemTime) {
        let covered = self.until.earlier(OVERLAP);
        self.received.retain(|line| line.ts > covered);
        let retried = Stamp::at(now).earlier(SLACK_RETRIES);
        self.read.retain(|line| line.at > retried);
    }
}

enum Connection {
    Down,
    CatchingUp { heard: Stamp },
    Current,
}

struct Acknowledging {
    line: Line,
    until: Stamp,
    frame_before: SystemTime,
}

pub(super) struct Since {
    pub(super) from: Stamp,
    pub(super) older_left: bool,
}

pub(super) struct Heard {
    note: String,
    store: Option<Arc<DurableStore>>,
    saved: Option<Saved>,
    connection: Connection,
    last_frame: SystemTime,
    frame_before: SystemTime,
    due: Instant,
    acknowledging: Option<Acknowledging>,
    writes: u64,
    written: Arc<Mutex<u64>>,
}

impl Heard {
    pub(super) fn new(transport: &str) -> Self {
        let now = SystemTime::now();
        Self {
            note: format!("slack-heard-{transport}"),
            store: None,
            saved: None,
            connection: Connection::Down,
            last_frame: now,
            frame_before: now,
            due: Instant::now(),
            acknowledging: None,
            writes: 0,
            written: Arc::new(Mutex::new("slack.heard_written", 0)),
        }
    }

    pub(super) async fn opened(
        &mut self,
        store: Option<&Arc<DurableStore>>,
    ) -> Result<Option<Since>, StoreFailed> {
        if self.saved.is_none() {
            self.store = store.cloned();
            self.saved = self.load().await?;
        }
        let now = SystemTime::now();
        (self.last_frame, self.frame_before) = (now, now);
        self.due = Instant::now() + SAVE_EVERY;
        let Some(saved) = &self.saved else {
            self.saved = Some(Saved {
                until: Stamp::at(now),
                received: VecDeque::new(),
                read: VecDeque::new(),
                unacknowledged: VecDeque::new(),
            });
            self.connection = Connection::Current;
            self.save().await?;
            return Ok(None);
        };
        let heard = saved.until.clone().min(Stamp::at(now)).earlier(OVERLAP);
        let from = saved
            .unacknowledged
            .iter()
            .map(|line| line.ts.earlier(OVERLAP))
            .fold(heard.clone(), Stamp::min);
        self.connection = Connection::CatchingUp { heard };
        let oldest = Stamp::at(now).earlier(LOOK_BACK);
        Ok(Some(Since {
            older_left: from < oldest,
            from: from.max(oldest),
        }))
    }

    async fn load(&self) -> Result<Option<Saved>, StoreFailed> {
        let Some(store) = self.store.clone() else {
            return Ok(None);
        };
        let note = self.note.clone();
        let text = joined(offload(move || store.note(&note)).await)?;
        match text.as_deref().map(serde_json::from_str).transpose() {
            Ok(saved) => Ok(saved),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_slack_heard_unreadable",
                    class: "malformed",
                    error: &error
                );
                Ok(None)
            }
        }
    }

    pub(super) fn known(&self) -> impl Iterator<Item = &str> {
        self.saved.iter().flat_map(|saved| {
            saved
                .received
                .iter()
                .map(|line| line.key.as_str())
                .chain(saved.read.iter().map(|line| line.key.as_str()))
        })
    }

    pub(super) fn heard(&self, line: &Line) -> bool {
        let Some(saved) = &self.saved else {
            return false;
        };
        saved.knows(&line.key)
            || match &self.connection {
                Connection::CatchingUp { heard } => {
                    line.ts <= *heard
                        && !saved.unacknowledged.iter().any(|lost| lost.key == line.key)
                }
                Connection::Current | Connection::Down => false,
            }
    }

    pub(super) fn has_read(&self, key: &str) -> bool {
        self.saved
            .as_ref()
            .is_some_and(|saved| saved.read.iter().any(|line| line.key == key))
    }

    pub(super) fn frame(&mut self) {
        self.frame_before = std::mem::replace(&mut self.last_frame, SystemTime::now());
    }

    pub(super) fn due(&self) -> Instant {
        self.due
    }

    pub(super) async fn received(&mut self, line: Line) -> Result<(), StoreFailed> {
        let Some(saved) = self.saved.as_mut().filter(|saved| !saved.knows(&line.key)) else {
            return Ok(());
        };
        self.acknowledging = Some(Acknowledging {
            line: line.clone(),
            until: saved.until.clone(),
            frame_before: self.frame_before,
        });
        match self.connection {
            Connection::Current => saved.until = saved.until.clone().max(line.ts.clone()),
            Connection::CatchingUp { .. } | Connection::Down => {}
        }
        saved.unacknowledged.retain(|lost| lost.key != line.key);
        saved.received.push_back(line);
        if saved.received.len() > MAX_KNOWN {
            saved.received.pop_front();
        }
        self.save().await
    }

    pub(super) fn acknowledged(&mut self) {
        self.acknowledging = None;
    }

    // The message can be older than the saved time, when this was a later try of Slack's.
    fn take_back(&mut self) {
        if let (Some(message), Some(saved)) = (self.acknowledging.take(), self.saved.as_mut()) {
            saved.received.retain(|line| line.key != message.line.key);
            saved.until = message.until;
            saved.unacknowledged.push_back(message.line);
            self.last_frame = message.frame_before;
        }
    }

    pub(super) fn took(&mut self, lines: &[Line]) {
        if let Some(saved) = &mut self.saved {
            let at = Stamp::at(SystemTime::now());
            saved.read.extend(lines.iter().map(|line| ReadLine {
                key: line.key.clone(),
                at: at.clone(),
            }));
            while saved.read.len() > MAX_KNOWN {
                saved.read.pop_front();
            }
        }
    }

    pub(super) async fn minute(&mut self) -> Result<(), StoreFailed> {
        self.due = Instant::now() + SAVE_EVERY;
        self.advance();
        self.save().await
    }

    pub(super) async fn caught_up(&mut self) -> Result<(), StoreFailed> {
        self.connection = Connection::Current;
        if let Some(saved) = &mut self.saved {
            saved.unacknowledged.clear();
            if let Some(newest) = saved.received.iter().map(|line| &line.ts).max().cloned() {
                saved.until = saved.until.clone().max(newest);
            }
        }
        self.minute().await
    }

    pub(super) async fn closed(&mut self) -> Result<(), StoreFailed> {
        self.take_back();
        self.advance();
        self.connection = Connection::Down;
        self.save().await
    }

    // A dead network goes unnoticed for a while, so only a frame proves the time until it.
    fn advance(&mut self) {
        let Some(saved) = &mut self.saved else {
            return;
        };
        match self.connection {
            Connection::Current => {
                saved.until = saved.until.clone().max(Stamp::at(self.last_frame));
                saved.forget_covered(SystemTime::now());
            }
            Connection::CatchingUp { .. } | Connection::Down => {}
        }
    }

    pub(super) async fn save(&mut self) -> Result<(), StoreFailed> {
        match self.write() {
            Some(write) => joined(offload(write).await),
            None => Ok(()),
        }
    }

    fn write(&mut self) -> Option<impl FnOnce() -> Result<(), StoreFailed> + Send + 'static> {
        let (store, saved) = (self.store.clone()?, self.saved.clone()?);
        self.writes += 1;
        let (order, written, note) = (self.writes, Arc::clone(&self.written), self.note.clone());
        Some(move || {
            let mut written = written.lock();
            // A write whose caller was cancelled can still run, after the one made on closing.
            if *written > order {
                return Ok(());
            }
            store.keep_note(&note, &saved)?;
            *written = order;
            Ok(())
        })
    }
}

impl Drop for Heard {
    fn drop(&mut self) {
        self.take_back();
        self.advance();
        if let Some(write) = self.write() {
            match write() {
                // The store has reported the failure and stops the gateway.
                Ok(()) | Err(StoreFailed) => {}
            }
        }
    }
}

fn joined<T>(outcome: Result<Result<T, StoreFailed>, OffloadError>) -> Result<T, StoreFailed> {
    outcome.unwrap_or_else(|error| {
        dekopon_core::error_event!(
            event: "gateway_slack_heard_unsaved",
            class: dekopon_core::TaskOutcome::from(error).category()
        );
        Err(StoreFailed)
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Chat {
    Direct {
        channel: String,
    },
    Room {
        channel: String,
        thread: Option<String>,
    },
    Thread {
        channel: String,
        thread: String,
    },
    Owned {
        channel: String,
        threads: Vec<String>,
    },
}

impl Chat {
    fn channel(&self) -> &str {
        match self {
            Self::Direct { channel }
            | Self::Room { channel, .. }
            | Self::Thread { channel, .. }
            | Self::Owned { channel, .. } => channel,
        }
    }

    fn thread(&self) -> Option<&str> {
        match self {
            Self::Thread { thread, .. } => Some(thread),
            Self::Direct { .. } | Self::Room { .. } | Self::Owned { .. } => None,
        }
    }

    pub(super) fn covers(&self, channel: &str, root: Option<&str>) -> bool {
        self.channel().eq_ignore_ascii_case(channel)
            && match self {
                Self::Direct { .. } | Self::Room { .. } => true,
                Self::Thread { thread, .. } => root == Some(thread),
                Self::Owned { threads, .. } => {
                    root.is_some_and(|root| threads.iter().any(|thread| thread == root))
                }
            }
    }
}

pub(super) enum Read {
    DirectMessages(Vec<String>),
    Chat { chat: Chat, rows: Vec<Value> },
}

pub(super) struct Held {
    pub(super) frame: Value,
    pub(super) received: Span,
    pub(super) observed: Option<Observation>,
}

impl Held {
    pub(super) fn event(&self) -> &Value {
        &self.frame["payload"]["event"]
    }

    fn is_in(&self, chat: &Chat) -> bool {
        let event = self.event();
        event["channel"]
            .as_str()
            .is_some_and(|channel| chat.covers(channel, root(event)))
    }
}

fn root(event: &Value) -> Option<&str> {
    event["thread_ts"]
        .as_str()
        .or_else(|| event["message"]["thread_ts"].as_str())
}

enum DirectMessages {
    Unlisted,
    Listed,
}

pub(super) struct CatchUp {
    reader: JoinSet<()>,
    reads: Receiver<Read>,
    unread: Vec<Chat>,
    directs: DirectMessages,
    held: Vec<Held>,
}

impl CatchUp {
    pub(super) fn start(
        replier: Arc<SlackReplier>,
        since: Stamp,
        (followed, owned): (Vec<Chat>, Vec<Chat>),
        read_time: Duration,
        held: Vec<Held>,
    ) -> Self {
        let (sender, reads) = Queue::backpressure("slack.missed", READ_BUFFER);
        let chats: Vec<Chat> = followed.into_iter().chain(owned).collect();
        let unread = chats.clone();
        let reader = Reader {
            replier,
            since,
            sender,
            requests: Semaphore::backpressure("slack.missed_requests", READS_AT_ONCE),
            deadline: Instant::now() + read_time,
        };
        let mut tasks = JoinSet::new();
        tasks.spawn(
            async move { reader.run(chats).await }
                .instrument(tracing::info_span!("slack.catch_up")),
        );
        Self {
            reader: tasks,
            reads,
            unread,
            directs: DirectMessages::Unlisted,
            held,
        }
    }

    pub(super) async fn next(&mut self) -> Option<Read> {
        self.reads.recv().await
    }

    pub(super) fn stop(&mut self) {
        self.reader.abort_all();
    }

    // Past this, frames stay unread in the socket, and Slack tries an unacknowledged one again.
    pub(super) fn has_room(&self) -> bool {
        self.held.len() < MAX_HELD
    }

    pub(super) fn waits_for(&self, event: &Value) -> bool {
        if !matches!(event["type"].as_str(), Some("message" | "app_mention")) {
            return false;
        }
        let Some(channel) = event["channel"].as_str() else {
            return false;
        };
        let unlisted = match self.directs {
            DirectMessages::Unlisted => event["channel_type"] == "im",
            DirectMessages::Listed => false,
        };
        unlisted
            || self
                .unread
                .iter()
                .any(|chat| chat.covers(channel, root(event)))
    }

    pub(super) fn hold(&mut self, held: Held) {
        self.held.push(held);
    }

    pub(super) fn listed(&mut self, channels: Vec<String>) -> Vec<Held> {
        self.directs = DirectMessages::Listed;
        self.unread
            .extend(channels.into_iter().map(|channel| Chat::Direct { channel }));
        let (waiting, released) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|held| self.waits_for(held.event()));
        self.held = waiting;
        released
    }

    pub(super) fn done(&mut self, chat: &Chat) -> Vec<Held> {
        self.unread.retain(|unread| unread != chat);
        let (released, waiting) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|held| held.is_in(chat) && !self.waits_for(held.event()));
        self.held = waiting;
        released
    }

    pub(super) fn into_held(self) -> Vec<Held> {
        self.held
    }

    pub(super) async fn finish(mut self) -> Vec<Held> {
        while let Some(ended) = self.reader.join_next().await {
            if let Err(error) = ended {
                dekopon_core::error_event!(
                    event: "gateway_slack_catch_up_failed",
                    class: dekopon_core::TaskOutcome::from_join_error(error).category()
                );
            }
        }
        self.held
    }
}

enum Stopped {
    Refused(TransportError),
    OutOfTime,
    PageLimit,
}

impl From<TransportError> for Stopped {
    fn from(error: TransportError) -> Self {
        Self::Refused(error)
    }
}

impl Stopped {
    fn report(&self, transport: &str, chat: &str, thread: Option<&str>) {
        let (class, error) = match self {
            Self::Refused(error) => (error.category(), Some(dekopon_core::cause_chain(error))),
            Self::OutOfTime => ("deadline", None),
            Self::PageLimit => ("page-limit", None),
        };
        dekopon_core::warn_event!(
            event: "gateway_slack_catch_up_incomplete",
            class: class,
            transport,
            conversation.id = chat,
            conversation.thread = thread,
            error
        );
    }
}

struct Listing<'a> {
    channel: &'a str,
    kind: SlackChannelKind,
    rows: &'a mut Vec<Value>,
}

impl Listing<'_> {
    fn take(&mut self, row: &Value) {
        let mut row = row.clone();
        if let Some(fields) = row.as_object_mut() {
            fields.insert("type".to_owned(), "message".into());
            fields.insert("channel".to_owned(), self.channel.into());
            fields.insert("channel_type".to_owned(), self.kind.channel_type().into());
            self.rows.push(row);
        }
    }
}

#[derive(Default)]
struct Roots {
    listed: HashSet<String>,
    answered: Vec<String>,
}

struct Pages {
    cursor: String,
    left: usize,
}

impl Pages {
    fn at_most(left: usize) -> Self {
        Self {
            cursor: String::new(),
            left,
        }
    }
}

struct Reader {
    replier: Arc<SlackReplier>,
    since: Stamp,
    sender: Sender<Read, Backpressure>,
    requests: Semaphore<Backpressure>,
    deadline: Instant,
}

impl Reader {
    async fn run(self, chats: Vec<Chat>) {
        let directs = async {
            let channels = self.direct_messages().await;
            let listed = Read::DirectMessages(channels.clone());
            if self.sender.send(listed).await.is_ok() {
                let directs = channels.into_iter().map(|channel| Chat::Direct { channel });
                self.deliver_all(directs).await;
            }
        };
        join(self.deliver_all(chats.into_iter()), directs).await;
    }

    async fn deliver_all(&self, chats: impl Iterator<Item = Chat>) {
        chats
            .map(|chat| self.deliver(chat))
            .collect::<FuturesUnordered<_>>()
            .collect::<()>()
            .await;
    }

    async fn deliver(&self, chat: Chat) {
        let mut rows = Vec::new();
        if let Err(stopped) = self.read(&chat, &mut rows).await {
            stopped.report(&self.replier.name, chat.channel(), chat.thread());
        }
        match self.sender.send(Read::Chat { chat, rows }).await {
            // Nobody waits for this read any more, and the next connection does it again.
            Ok(()) | Err(_) => {}
        }
    }

    async fn direct_messages(&self) -> Vec<String> {
        let limit = HISTORY_PAGE_LIMIT.to_string();
        let query = [
            ("types", "im"),
            ("exclude_archived", "true"),
            ("limit", limit.as_str()),
        ];
        let (mut pages, mut channels) = (Pages::at_most(LIST_PAGES), Vec::new());
        loop {
            let page = self
                .page("users.conversations", &query, &mut pages)
                .await
                .and_then(|page| {
                    listed(&page["channels"]).map(|rows| {
                        channels.extend(
                            rows.iter()
                                .filter_map(|channel| channel["id"].as_str())
                                .map(str::to_owned),
                        );
                    })
                });
            if let Err(stopped) = page {
                stopped.report(&self.replier.name, "direct messages", None);
                return channels;
            }
            if pages.cursor.is_empty() {
                return channels;
            }
        }
    }

    async fn read(&self, chat: &Chat, rows: &mut Vec<Value>) -> Result<(), Stopped> {
        let channel = chat.channel();
        let kind = match chat {
            Chat::Direct { .. } => SlackChannelKind::Im,
            Chat::Room { .. } => SlackChannelKind::Mpim,
            Chat::Thread { .. } | Chat::Owned { .. } => self.channel_kind(channel).await?,
        };
        let mut listing = Listing {
            channel,
            kind,
            rows,
        };
        match chat {
            Chat::Direct { .. } => self.room(&mut listing, None).await,
            Chat::Room { thread, .. } => self.room(&mut listing, thread.as_deref()).await,
            Chat::Thread { thread, .. } => {
                self.replies(&mut listing, thread, &mut Pages::at_most(REPLY_PAGES))
                    .await
            }
            Chat::Owned { threads, .. } => self.owned(&mut listing, threads).await,
        }
    }

    async fn room(&self, listing: &mut Listing<'_>, thread: Option<&str>) -> Result<(), Stopped> {
        let mut roots = Roots::default();
        let listed = self.recent(listing, None, LIST_PAGES, &mut roots).await;
        if let Some(thread) = thread
            && !roots.listed.contains(thread)
        {
            roots.answered.insert(0, thread.to_owned());
        }
        let replied = self.threads(listing, &roots.answered).await;
        listed.and(replied)
    }

    async fn owned(&self, listing: &mut Listing<'_>, threads: &[String]) -> Result<(), Stopped> {
        if let [thread] = threads {
            return self
                .replies(listing, thread, &mut Pages::at_most(REPLY_PAGES))
                .await;
        }
        let oldest = threads
            .iter()
            .filter_map(|thread| Stamp::parse(thread))
            .min();
        let already = listing.rows.len();
        let mut roots = Roots::default();
        let listed = self
            .recent(listing, oldest.as_ref(), OWNED_LIST_PAGES, &mut roots)
            .await;
        listing.rows.truncate(already);
        // A thread the list didn't reach can have a new reply too.
        let unread: Vec<String> = threads
            .iter()
            .filter(|thread| roots.answered.contains(thread) || !roots.listed.contains(*thread))
            .cloned()
            .collect();
        let replied = self.threads(listing, &unread).await;
        match listed {
            Ok(()) | Err(Stopped::PageLimit) => replied,
            Err(stopped @ (Stopped::Refused(_) | Stopped::OutOfTime)) => Err(stopped),
        }
    }

    async fn threads(&self, listing: &mut Listing<'_>, roots: &[String]) -> Result<(), Stopped> {
        let mut pages = Pages::at_most(REPLY_PAGES);
        let mut refused = Ok(());
        for root in roots {
            pages.cursor.clear();
            match self.replies(listing, root, &mut pages).await {
                Ok(()) => {}
                // A deleted thread says nothing about the others.
                Err(Stopped::Refused(error)) => {
                    refused = refused.and(Err(Stopped::Refused(error)));
                }
                Err(stopped @ (Stopped::OutOfTime | Stopped::PageLimit)) => {
                    return Err(stopped);
                }
            }
        }
        refused
    }

    // A thread's newest reply shows only on its first message, which can be much older than the gap.
    async fn recent(
        &self,
        listing: &mut Listing<'_>,
        back_to: Option<&Stamp>,
        most: usize,
        roots: &mut Roots,
    ) -> Result<(), Stopped> {
        let limit = HISTORY_PAGE_LIMIT.to_string();
        let query = [("channel", listing.channel), ("limit", limit.as_str())];
        let mut pages = Pages::at_most(most);
        loop {
            let page = self
                .page("conversations.history", &query, &mut pages)
                .await?;
            let mut reached = false;
            for row in listed(&page["messages"])? {
                let Some(ts) = row["ts"].as_str().and_then(Stamp::parse) else {
                    continue;
                };
                if ts > self.since {
                    listing.take(row);
                }
                if row["latest_reply"]
                    .as_str()
                    .and_then(Stamp::parse)
                    .is_some_and(|latest| latest > self.since)
                {
                    roots.answered.push(ts.0.clone());
                }
                reached |= back_to.is_some_and(|oldest| ts <= *oldest);
                roots.listed.insert(ts.0);
            }
            if pages.cursor.is_empty() || reached {
                return Ok(());
            }
        }
    }

    async fn replies(
        &self,
        listing: &mut Listing<'_>,
        root: &str,
        pages: &mut Pages,
    ) -> Result<(), Stopped> {
        let limit = HISTORY_PAGE_LIMIT.to_string();
        let query = [
            ("channel", listing.channel),
            ("ts", root),
            ("oldest", self.since.0.as_str()),
            ("limit", limit.as_str()),
        ];
        loop {
            let page = self.page("conversations.replies", &query, pages).await?;
            // Slack repeats the thread's first message whatever `oldest` says.
            for row in listed(&page["messages"])? {
                if row["ts"]
                    .as_str()
                    .and_then(Stamp::parse)
                    .is_some_and(|ts| ts > self.since)
                {
                    listing.take(row);
                }
            }
            if pages.cursor.is_empty() {
                return Ok(());
            }
        }
    }

    async fn channel_kind(&self, channel: &str) -> Result<SlackChannelKind, Stopped> {
        let query = [("channel", channel)];
        let page = self
            .page("conversations.info", &query, &mut Pages::at_most(1))
            .await?;
        SlackChannelKind::of_info(&page["channel"])
            .ok_or(Stopped::Refused(TransportError::Response))
    }

    async fn page(
        &self,
        method: &str,
        query: &[(&str, &str)],
        pages: &mut Pages,
    ) -> Result<Value, Stopped> {
        pages.left = pages.left.checked_sub(1).ok_or(Stopped::PageLimit)?;
        let mut query = query.to_vec();
        if !pages.cursor.is_empty() {
            query.push(("cursor", pages.cursor.as_str()));
        }
        let page = match self.request(method, &query).await {
            Err(Stopped::Refused(error)) if passes(&error) => {
                sleep(SECOND_TRY).await;
                self.request(method, &query).await
            }
            answered => answered,
        }?;
        page["response_metadata"]["next_cursor"]
            .as_str()
            .unwrap_or_default()
            .clone_into(&mut pages.cursor);
        Ok(page)
    }

    async fn request(&self, method: &str, query: &[(&str, &str)]) -> Result<Value, Stopped> {
        let _permit = loop {
            // Slack pauses one method, so its reads wait without a permit and the others go on.
            if let Some(until) = self.replier.pauses.until(method) {
                if until >= self.deadline {
                    return Err(Stopped::OutOfTime);
                }
                sleep_until(until).await;
                continue;
            }
            let permit = self.requests.acquire().await;
            if self.replier.pauses.until(method).is_none() {
                break permit;
            }
        };
        timed(self.deadline, self.replier.history_page(method, query))
            .await?
            .ok_or(Stopped::OutOfTime)
    }
}

fn passes(error: &TransportError) -> bool {
    match error {
        TransportError::Request(_) => true,
        TransportError::Service { code } => may_pass(code),
        TransportError::AssetType { .. }
        | TransportError::MediaSend(_)
        | TransportError::Attachment(_)
        | TransportError::AttachmentTask { .. }
        | TransportError::MissingCredential { .. }
        | TransportError::EmptyCredential { .. }
        | TransportError::NonUtf8Credential { .. }
        | TransportError::RestCooldown
        | TransportError::ProgressCooldown
        | TransportError::ReplyRefused { .. }
        | TransportError::AssetTooLarge { .. }
        | TransportError::AssetRefused { .. }
        | TransportError::DisallowedIntents
        | TransportError::Response
        | TransportError::MalformedResponse(_)
        | TransportError::AnswerStopped { .. }
        | TransportError::Undelivered { .. }
        | TransportError::PartialDelivery { .. }
        | TransportError::AttachmentsMissing { .. }
        | TransportError::ConnectTimeout
        | TransportError::RecoveryExhausted { .. }
        | TransportError::IdentityChanged
        | TransportError::Closed
        | TransportError::Io(_)
        | TransportError::InsecureSocket { .. }
        | TransportError::Subject(_)
        | TransportError::Entropy(_) => false,
    }
}

fn listed(rows: &Value) -> Result<&Vec<Value>, Stopped> {
    rows.as_array()
        .ok_or(Stopped::Refused(TransportError::Response))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const TEAM: &str = "T0123ABC";

    fn ago(seconds: u64) -> SystemTime {
        SystemTime::now() - Duration::from_secs(seconds)
    }

    fn line(at: SystemTime) -> Line {
        Line::of(
            TEAM,
            &json!({"type": "message", "channel": "D0123ABC", "user": "U9XYZ",
                "ts": Stamp::at(at)}),
        )
        .unwrap()
    }

    async fn heard_until(at: SystemTime) -> Heard {
        let mut heard = Heard::new("fixture");
        assert!(heard.opened(None).await.unwrap().is_none());
        heard.saved.as_mut().unwrap().until = Stamp::at(at);
        heard
    }

    fn until(heard: &Heard) -> &Stamp {
        &heard.saved.as_ref().unwrap().until
    }

    #[tokio::test]
    async fn the_time_moves_to_the_last_frame_and_not_to_the_present() {
        let mut heard = heard_until(ago(200)).await;
        heard.last_frame = ago(80);
        heard.minute().await.unwrap();
        assert_eq!(*until(&heard), Stamp::at(heard.last_frame));
        heard.last_frame = ago(40);
        heard.closed().await.unwrap();
        assert_eq!(*until(&heard), Stamp::at(heard.last_frame));
    }

    #[tokio::test]
    async fn the_time_stays_before_a_message_that_was_not_acknowledged() {
        let mut heard = heard_until(ago(200)).await;
        heard.last_frame = ago(100);
        let lost = line(ago(50));
        heard.frame();
        heard.received(lost.clone()).await.unwrap();
        assert!(heard.heard(&lost));
        heard.closed().await.unwrap();
        assert!(!heard.heard(&lost));
        assert!(*until(&heard) < lost.ts);

        let kept = line(ago(20));
        heard.connection = Connection::Current;
        heard.received(kept.clone()).await.unwrap();
        heard.acknowledged();
        heard.closed().await.unwrap();
        assert!(heard.heard(&kept));
        assert_eq!(*until(&heard), kept.ts);
    }

    #[tokio::test]
    async fn a_later_try_that_was_not_acknowledged_is_read_and_its_neighbours_are_not() {
        let mut heard = heard_until(ago(200)).await;
        heard.last_frame = ago(30);
        let lost = line(ago(120));
        heard.frame();
        heard.received(lost.clone()).await.unwrap();
        heard.closed().await.unwrap();
        assert!(*until(&heard) > lost.ts);
        let since = heard.opened(None).await.unwrap().unwrap();
        assert!(since.from < lost.ts);
        assert!(!heard.heard(&lost));
        assert!(heard.heard(&line(ago(110))));
        assert!(!heard.heard(&line(ago(10))));
        heard.caught_up().await.unwrap();
        heard.closed().await.unwrap();
        let since = heard.opened(None).await.unwrap().unwrap();
        assert!(since.from > lost.ts);
    }

    #[tokio::test]
    async fn the_time_waits_for_the_read_after_a_gap() {
        let mut heard = heard_until(ago(200)).await;
        heard.closed().await.unwrap();
        let gap = until(&heard).clone();
        assert!(heard.opened(None).await.unwrap().is_some());
        let live = line(ago(0));
        heard.received(live.clone()).await.unwrap();
        heard.acknowledged();
        heard.minute().await.unwrap();
        assert_eq!(*until(&heard), gap);
        heard.caught_up().await.unwrap();
        assert!(*until(&heard) >= live.ts);
    }

    #[tokio::test]
    async fn a_read_message_stays_known_until_slack_has_stopped_trying() {
        let mut heard = heard_until(ago(200)).await;
        let lines = [line(ago(150)), line(ago(140))];
        heard.took(&lines);
        heard.minute().await.unwrap();
        assert!(lines.iter().all(|line| heard.heard(line)));
        heard.saved.as_mut().unwrap().read[0].at = Stamp::at(ago(11 * 60));
        heard.minute().await.unwrap();
        assert!(!heard.heard(&lines[0]));
        assert!(heard.heard(&lines[1]));
    }
}
