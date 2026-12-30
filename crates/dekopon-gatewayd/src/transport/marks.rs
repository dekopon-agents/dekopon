use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use dekopon_broker_protocol::Conversation;
use dekopon_concurrency::{Mutex, offload};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::slack::{SlackChannelKind, canonical_timestamp, slack_instant, slack_timestamp};
use crate::store::{DurableStore, StoreFailed};

const SLACK_TICK: Duration = Duration::from_micros(1);

pub(in crate::transport) const HORIZON: Duration = Duration::from_hours(24);

pub(in crate::transport) fn oldest(now: SystemTime) -> String {
    slack_timestamp(now.checked_sub(HORIZON).unwrap_or(SystemTime::UNIX_EPOCH))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Service {
    Slack,
    Discord,
}

impl Service {
    const fn storage(self) -> &'static str {
        match self {
            Self::Slack => "slack-marks",
            Self::Discord => "discord-marks",
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Slack => "Slack",
            Self::Discord => "Discord",
        }
    }

    const fn lock(self) -> &'static str {
        match self {
            Self::Slack => "slack.marks",
            Self::Discord => "discord.marks",
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub(in crate::transport) enum Kind {
    Slack(SlackChannelKind),
    Discord(Conversation),
}

impl Kind {
    fn sent(&self, stamp: &str) -> Option<SystemTime> {
        match self {
            Self::Slack(_) => slack_instant(stamp),
            Self::Discord(_) => Some(super::discord::snowflake_time(stamp.parse().ok()?)),
        }
    }

    fn just_before(&self, stamp: &str) -> String {
        match self {
            Self::Slack(_) => slack_instant(stamp)
                .and_then(|at| at.checked_sub(SLACK_TICK))
                .map_or_else(|| stamp.to_owned(), slack_timestamp),
            Self::Discord(_) => discord_before(stamp).unwrap_or_else(|| stamp.to_owned()),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(in crate::transport) struct ChatMarks {
    pub(in crate::transport) kind: Kind,
    pub(in crate::transport) top: Option<String>,
    pub(in crate::transport) threads: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    discord_waiting: Option<Waiting>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    slack_waiting: BTreeMap<String, Waiting>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Waiting {
    #[serde(skip)]
    stopped_at: Option<SystemTime>,
    before: String,
    newest: String,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    dealt: BTreeSet<String>,
}

impl Waiting {
    fn close_at(&mut self, mark: &str) {
        // An empty interval keeps settled IDs for a later rewind without moving the mark.
        mark.clone_into(&mut self.before);
        mark.clone_into(&mut self.newest);
    }
}

impl ChatMarks {
    pub(in crate::transport) fn new(kind: Kind) -> Self {
        Self {
            kind,
            top: None,
            threads: BTreeMap::new(),
            discord_waiting: None,
            slack_waiting: BTreeMap::new(),
        }
    }

    fn waiting_mut(&mut self, root: &str) -> Option<&mut Waiting> {
        match self.kind {
            Kind::Discord(_) => self.discord_waiting.as_mut(),
            Kind::Slack(_) => self.slack_waiting.get_mut(root),
        }
    }

    fn set_waiting(&mut self, root: &str, waiting: Option<Waiting>) {
        match (self.waiting_mut(root), waiting) {
            (Some(current), Some(next)) => {
                current.before = next.before;
                current.newest = next.newest;
            }
            (None, Some(next)) => match self.kind {
                Kind::Discord(_) => self.discord_waiting = Some(next),
                Kind::Slack(_) => {
                    self.slack_waiting.insert(root.to_owned(), next);
                }
            },
            (_, None) => match self.kind {
                Kind::Discord(_) => {
                    if let Some(current) = &mut self.discord_waiting
                        && let Some(mark) = self.threads.get(root)
                    {
                        current.close_at(mark);
                    }
                }
                Kind::Slack(_) => {
                    self.slack_waiting.remove(root);
                }
            },
        }
    }

    fn hold(&mut self, root: &str, ts: &str) {
        if self.threads.contains_key(root) {
            return;
        }
        let before = self.kind.just_before(ts);
        let mark = match self.kind {
            Kind::Discord(_) => {
                self.discord_waiting = Some(Waiting {
                    stopped_at: None,
                    before: before.clone(),
                    newest: ts.to_owned(),
                    dealt: BTreeSet::new(),
                });
                before
            }
            Kind::Slack(_) => match self.for_unmarked_thread() {
                Some(mark) if mark < before.as_str() => mark.to_owned(),
                Some(_) | None => before,
            },
        };
        self.threads.insert(root.to_owned(), mark);
    }

    pub(in crate::transport) fn newest(&self) -> Option<&str> {
        self.top
            .iter()
            .chain(self.threads.values())
            .max()
            .map(String::as_str)
    }

    pub(in crate::transport) fn for_unmarked_thread(&self) -> Option<&str> {
        self.top.as_deref().or_else(|| self.newest())
    }
}

pub(in crate::transport) struct LookMark {
    pub(in crate::transport) marks: ChatMarks,
    pub(in crate::transport) waiting: bool,
}

type Saved = BTreeMap<String, ChatMarks>;

#[derive(Default, Deserialize, Serialize)]
struct SavedMarks {
    team: Option<String>,
    chats: Saved,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    discord_taken: BTreeSet<Post>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ChatKey {
    pub(crate) channel: String,
    pub(crate) thread: Option<String>,
}

impl ChatKey {
    pub(super) fn discord(channel: &str) -> Self {
        Self {
            channel: channel.to_owned(),
            thread: None,
        }
    }

    fn slack(channel: &str, kind: SlackChannelKind, thread: &str) -> Self {
        let thread = match kind {
            SlackChannelKind::Im | SlackChannelKind::Mpim => None,
            SlackChannelKind::Channel | SlackChannelKind::PrivateChannel => Some(thread.to_owned()),
        };
        Self {
            channel: channel.to_owned(),
            thread,
        }
    }
}

fn expire(saved: &mut Saved, now: SystemTime) {
    let oldest = now.checked_sub(HORIZON).unwrap_or(SystemTime::UNIX_EPOCH);
    saved.retain(|_, chat| {
        let recent = |ts: &str| chat.kind.sent(ts).is_some_and(|sent| sent >= oldest);
        let mut keep = |root: &str, waiting: &mut Waiting| {
            waiting.dealt.retain(|ts| recent(ts));
            if !recent(&waiting.newest) {
                if let Some(last) = waiting.dealt.last()
                    && let Some(mark) = chat.threads.get_mut(root)
                {
                    if *mark < *last {
                        mark.clone_from(last);
                    }
                    match chat.kind {
                        Kind::Discord(_) => {
                            waiting.close_at(mark);
                            return true;
                        }
                        Kind::Slack(_) => {}
                    }
                }
                return false;
            }
            if !recent(&waiting.before) {
                waiting.before = match chat.kind {
                    // Slack excludes the starting timestamp, including when a waiter lies exactly on the cutoff.
                    Kind::Slack(_) => slack_timestamp(
                        oldest
                            .checked_sub(Duration::from_nanos(1))
                            .unwrap_or(oldest),
                    ),
                    Kind::Discord(_) => discord_stamp(super::discord::snowflake_before(oldest)),
                };
            }
            true
        };
        if let Some(waiting) = &mut chat.discord_waiting
            && !keep("", waiting)
        {
            chat.discord_waiting = None;
        }
        chat.slack_waiting
            .retain(|root, waiting| keep(root, waiting));
        chat.threads.retain(|root, ts| {
            if let Some(waiting) = chat
                .slack_waiting
                .get(root)
                .or(chat.discord_waiting.as_ref())
            {
                if !recent(ts) || *ts > waiting.before {
                    ts.clone_from(&waiting.before);
                }
                return true;
            }
            recent(ts)
        });
        if chat.top.as_ref().is_some_and(|ts| !recent(ts)) {
            chat.top = None;
        }
        chat.newest().is_some()
    });
}

#[derive(Default)]
struct Room {
    pending: BTreeSet<String>,
    dealt: BTreeSet<String>,
}

impl Room {
    fn waiting(&self, kind: &Kind) -> Option<Waiting> {
        Some(Waiting {
            stopped_at: None,
            before: kind.just_before(self.pending.first()?),
            newest: self.pending.last()?.clone(),
            dealt: BTreeSet::new(),
        })
    }
}

// The same ordered pending set holds Slack timestamps and Discord snowflakes.
fn discord_stamp(id: u64) -> String {
    format!("{id:020}")
}

fn discord_before(stamp: &str) -> Option<String> {
    let id = stamp.parse::<u64>().ok()?;
    Some(discord_stamp(id.saturating_sub(1)))
}

#[derive(Default)]
struct State {
    team: Option<String>,
    saved: Saved,
    boot: Saved,
    rooms: BTreeMap<(String, String), Room>,
    looking: BTreeMap<ChatKey, tokio::time::Instant>,
    held: BTreeSet<ChatKey>,
    cut: BTreeSet<Post>,
    dirty: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Post {
    pub(crate) channel: String,
    pub(crate) root: String,
    pub(crate) ts: String,
}

pub(crate) struct Marks {
    store: OnceLock<Arc<DurableStore>>,
    service: Service,
    name: String,
    state: Mutex<State>,
    changed: Notify,
}

impl Marks {
    pub(in crate::transport) fn new(service: Service, name: &str) -> Self {
        Self {
            store: OnceLock::new(),
            service,
            name: format!("{}/{name}", service.storage()),
            state: Mutex::new(service.lock(), State::default()),
            changed: Notify::new(),
        }
    }

    pub(crate) async fn restore(
        self: &Arc<Self>,
        store: Arc<DurableStore>,
    ) -> Result<(), StoreFailed> {
        let marks = Arc::clone(self);
        joined(
            self.service,
            offload(move || {
                let mut saved: SavedMarks = store.read_meta(&marks.name)?.unwrap_or_default();
                expire(&mut saved.chats, SystemTime::now());
                let mut state = marks.state.lock();
                state.cut = saved.discord_taken;
                state.boot = saved.chats.clone();
                state.saved = saved.chats;
                state.team = saved.team;
                state.dirty = true;
                drop(state);
                if marks.store.set(store).is_err() {
                    return Err(StoreFailed);
                }
                marks.flush()
            })
            .await,
        )
    }

    pub(crate) fn restore_follow_stops(
        &self,
        mut covering: impl FnMut(&Conversation, SystemTime) -> Option<SystemTime>,
    ) {
        let mut state = self.state.lock();
        let State { team, boot, .. } = &mut *state;
        let Some(team) = team else { return };
        for (channel, chat) in boot {
            if let Kind::Slack(kind) = chat.kind {
                for (root, waiting) in &mut chat.slack_waiting {
                    let Some(asked) =
                        slack_instant(&waiting.before).and_then(|at| at.checked_add(SLACK_TICK))
                    else {
                        continue;
                    };
                    let conversation = Conversation {
                        kind: kind.conversation_kind(root != &waiting.newest),
                        container: Some(team.to_ascii_lowercase()),
                        id: channel.to_ascii_lowercase(),
                        thread: Some(root.clone()),
                    };
                    waiting.stopped_at = covering(&conversation, asked);
                }
            }
        }
    }

    pub(in crate::transport) fn snapshot_for_look(
        &self,
        identity: &str,
        (now, opened): (SystemTime, tokio::time::Instant),
    ) -> BTreeMap<ChatKey, LookMark> {
        let mut state = self.state.lock();
        if state.team.as_deref().is_some_and(|team| team != identity) {
            state.saved.clear();
            state.boot.clear();
            state.rooms.clear();
            state.held.clear();
        }
        state.team = Some(identity.to_owned());
        expire(&mut state.saved, now);
        expire(&mut state.boot, now);
        let mut chats = BTreeMap::new();
        for (channel, chat) in &state.saved {
            match &chat.kind {
                Kind::Slack(SlackChannelKind::Im | SlackChannelKind::Mpim) | Kind::Discord(_) => {
                    let waiting = state
                        .rooms
                        .range((channel.clone(), String::new())..)
                        .next()
                        .is_some_and(|((id, _), _)| id == channel);
                    chats.insert(
                        ChatKey {
                            channel: channel.clone(),
                            thread: None,
                        },
                        LookMark {
                            marks: chat.clone(),
                            waiting,
                        },
                    );
                }
                Kind::Slack(
                    kind @ (SlackChannelKind::Channel | SlackChannelKind::PrivateChannel),
                ) => {
                    for (root, mark) in &chat.threads {
                        chats.insert(
                            ChatKey::slack(channel, *kind, root),
                            LookMark {
                                marks: ChatMarks {
                                    threads: BTreeMap::from([(root.clone(), mark.clone())]),
                                    ..ChatMarks::new(chat.kind.clone())
                                },
                                waiting: state.rooms.contains_key(&(channel.clone(), root.clone())),
                            },
                        );
                    }
                }
            }
        }
        state.looking = chats.keys().map(|chat| (chat.clone(), opened)).collect();
        state.held.extend(
            chats
                .iter()
                .filter(|(_, look)| look.waiting)
                .map(|(chat, _)| chat.clone()),
        );
        self.changed(&mut state);
        chats
    }

    pub(crate) fn hold_cut(&self, conversation: &Conversation, post: Post) {
        let mut state = self.state.lock();
        if self.service == Service::Discord {
            let chat = state
                .saved
                .entry(post.channel.clone())
                .or_insert_with(|| ChatMarks::new(Kind::Discord(conversation.clone())));
            chat.hold(&post.root, &post.ts);
            state.dirty = true;
        }
        state.cut.insert(post);
    }

    // Older posts of the chat wait in line by now, so moving the mark can't pass one of them.
    fn pass_cut(self: &Arc<Self>, chat: &ChatKey) {
        let passed: Vec<_> = {
            let state = self.state.lock();
            let Some(saved) = state.saved.get(&chat.channel) else {
                return;
            };
            state
                .cut
                .iter()
                .filter(|post| post.channel == chat.channel)
                .filter_map(|post| match &saved.kind {
                    Kind::Slack(kind) => {
                        if ChatKey::slack(&post.channel, *kind, &post.root) != *chat {
                            return None;
                        }
                        self.slack_line(&post.channel, *kind, &post.root, &post.ts)
                    }
                    Kind::Discord(conversation) => {
                        Some(self.discord_line_at(conversation, post.ts.clone()))
                    }
                })
                .collect()
        };
        for line in passed {
            line.arrive(true);
            line.taken();
        }
    }

    pub(crate) fn open_chat(self: &Arc<Self>, chat: &ChatKey, opened: tokio::time::Instant) {
        self.pass_cut(chat);
        let mut state = self.state.lock();
        if state.looking.get(chat).is_none_or(|since| *since == opened) {
            state.looking.remove(chat);
            state.held.remove(chat);
        }
    }

    #[cfg(test)]
    pub(crate) fn pending_chats(&self) -> usize {
        self.state.lock().looking.len()
    }

    pub(crate) fn holds_live(&self) -> bool {
        !self.state.lock().held.is_empty()
    }

    pub(in crate::transport) fn covered(&self, channel: &str, root: &str, ts: &str) -> bool {
        let state = self.state.lock();
        state
            .cut
            .iter()
            .any(|post| post.channel == channel && post.ts == ts)
            || [&state.boot, &state.saved].into_iter().any(|chats| {
                chats
                    .get(channel)
                    .and_then(|chat| chat.slack_waiting.get(root))
                    .is_some_and(|waiting| waiting.dealt.contains(ts))
            })
            || state
                .boot
                .get(channel)
                .and_then(|chat| chat.threads.get(root))
                .is_some_and(|mark| ts <= mark.as_str())
    }

    pub(in crate::transport) fn thread_gone(&self, channel: &str, root: &str) {
        let mut state = self.state.lock();
        if let Some(chat) = state.saved.get_mut(channel)
            && chat.threads.remove(root).is_some()
        {
            chat.slack_waiting.remove(root);
            self.changed(&mut state);
        }
    }

    pub(in crate::transport) fn slack_line(
        self: &Arc<Self>,
        channel: &str,
        kind: SlackChannelKind,
        root: &str,
        ts: &str,
    ) -> Option<Arc<Line>> {
        if !canonical_timestamp(ts) || !canonical_timestamp(root) {
            return None;
        }
        Some(Arc::new(Line {
            marks: Arc::clone(self),
            chat: ChatKey::slack(channel, kind, root),
            kind: Kind::Slack(kind),
            root: root.to_owned(),
            ts: ts.to_owned(),
            status: Mutex::new("catchup.line", Status::New),
        }))
    }

    pub(super) fn discord_cut(&self, channel: &str, id: u64) -> bool {
        let state = self.state.lock();
        let ts = discord_stamp(id);
        state
            .saved
            .get(channel)
            .and_then(|chat| chat.discord_waiting.as_ref())
            .is_some_and(|waiting| waiting.dealt.contains(&ts))
            || (!state.cut.is_empty()
                && state.cut.contains(&Post {
                    channel: channel.to_owned(),
                    root: String::new(),
                    ts,
                }))
    }

    pub(crate) fn discord_line(
        self: &Arc<Self>,
        conversation: &Conversation,
        id: u64,
    ) -> Arc<Line> {
        self.discord_line_at(conversation, discord_stamp(id))
    }

    fn discord_line_at(self: &Arc<Self>, conversation: &Conversation, ts: String) -> Arc<Line> {
        Arc::new(Line {
            marks: Arc::clone(self),
            chat: ChatKey::discord(
                conversation.api_channel(dekopon_broker_protocol::ChatTransportKind::Discord),
            ),
            kind: Kind::Discord(conversation.clone()),
            root: String::new(),
            ts,
            status: Mutex::new("catchup.line", Status::New),
        })
    }

    fn changed(&self, state: &mut State) {
        state.dirty = true;
        if self.store.get().is_some() {
            self.changed.notify_one();
        }
    }

    pub(in crate::transport) async fn flush_on_change(
        self: &Arc<Self>,
        pending: &mut Option<BoxFuture<'static, ()>>,
    ) {
        if pending.is_none() {
            self.changed.notified().await;
            let marks = Arc::clone(self);
            *pending = Some(Box::pin(async move { marks.checkpoint_marks().await }));
        }
        if let Some(flush) = pending {
            flush.await;
            *pending = None;
        }
    }

    pub(crate) async fn checkpoint(self: &Arc<Self>) -> Result<(), StoreFailed> {
        if self.store.get().is_none() {
            return Ok(());
        }
        let marks = Arc::clone(self);
        joined(self.service, offload(move || marks.flush()).await)
    }

    pub(crate) async fn checkpoint_marks(self: &Arc<Self>) {
        match self.checkpoint().await {
            Ok(()) | Err(StoreFailed) => {}
        }
    }

    pub(crate) fn flush(&self) -> Result<(), StoreFailed> {
        if let Some(store) = self.store.get() {
            // The store lock orders snapshots even when the caller of an offload was cancelled.
            store.write_meta(&self.name, || {
                let mut state = self.state.lock();
                std::mem::take(&mut state.dirty).then(|| SavedMarks {
                    team: state.team.clone(),
                    chats: state.saved.clone(),
                    discord_taken: state
                        .cut
                        .iter()
                        .filter(|post| {
                            self.service == Service::Discord
                                && state
                                    .saved
                                    .get(&post.channel)
                                    .and_then(|chat| chat.newest())
                                    .is_some_and(|mark| mark < post.ts.as_str())
                        })
                        .cloned()
                        .collect(),
                })
            })?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Status {
    New,
    Waiting,
    Dealt,
    Deferred,
}

pub(crate) struct Line {
    marks: Arc<Marks>,
    chat: ChatKey,
    kind: Kind,
    root: String,
    ts: String,
    status: Mutex<Status>,
}

impl Line {
    pub(crate) fn arrive(&self, queued: bool) {
        let mut status = self.status.lock();
        match *status {
            Status::New => {}
            Status::Waiting | Status::Dealt | Status::Deferred => return,
        }
        let mut state = self.marks.state.lock();
        if !queued
            && !state
                .saved
                .get(&self.chat.channel)
                .is_some_and(|chat| chat.threads.contains_key(&self.root))
        {
            return;
        }
        let room = state
            .rooms
            .entry((self.chat.channel.clone(), self.root.clone()))
            .or_default();
        room.pending.insert(self.ts.clone());
        let waiting = room.waiting(&self.kind);
        let chat = self.saved_chat(&mut state);
        chat.kind = self.kind.clone();
        if self.ts == self.root
            && matches!(
                self.kind,
                Kind::Slack(SlackChannelKind::Im | SlackChannelKind::Mpim)
            )
            && chat.top.as_ref().is_none_or(|top| *top < self.ts)
        {
            chat.top = Some(self.ts.clone());
        }
        chat.set_waiting(&self.root, waiting);
        chat.threads
            .entry(self.root.clone())
            .or_insert_with(|| self.kind.just_before(&self.ts));
        *status = Status::Waiting;
        self.marks.changed(&mut state);
    }

    // A live line held for read-back needs a mark before shutdown can drop the reader.
    pub(in crate::transport) fn held_for_look(&self) {
        let mut state = self.marks.state.lock();
        state.held.insert(self.chat.clone());
        self.saved_chat(&mut state).hold(&self.root, &self.ts);
        self.marks.changed(&mut state);
    }

    fn saved_chat<'a>(&self, state: &'a mut State) -> &'a mut ChatMarks {
        state
            .saved
            .entry(self.chat.channel.clone())
            .or_insert_with(|| ChatMarks::new(self.kind.clone()))
    }

    pub(in crate::transport) fn chat(&self) -> &ChatKey {
        &self.chat
    }

    pub(crate) fn post(&self) -> Post {
        Post {
            channel: self.chat.channel.clone(),
            root: self.root.clone(),
            ts: self.ts.clone(),
        }
    }

    pub(crate) fn in_chat(&self, chat: &ChatKey) -> bool {
        self.chat == *chat
    }

    pub(crate) fn waits_for_catchup(&self) -> bool {
        self.marks.state.lock().looking.contains_key(self.chat())
    }

    pub(crate) fn sent(&self) -> Option<SystemTime> {
        self.kind.sent(&self.ts)
    }

    pub(crate) fn follow_stopped(&self) -> bool {
        self.marks
            .state
            .lock()
            .boot
            .get(&self.chat.channel)
            .and_then(|chat| chat.slack_waiting.get(&self.root))
            .and_then(|waiting| waiting.stopped_at)
            .is_some_and(|stop| self.sent().is_some_and(|sent| sent <= stop))
    }

    pub(crate) fn is_after(&self, other: &Self) -> bool {
        self.ts > other.ts
    }

    pub(crate) fn time_line(&self, text: String) -> String {
        match self.sent() {
            Some(sent) => format!("[{}]\n{text}", utc(sent, 19)),
            None => text,
        }
    }

    pub(crate) fn leave_for_readback(&self) -> bool {
        if self.marks.store.get().is_none() {
            return false;
        }
        let mut status = self.status.lock();
        match *status {
            Status::New | Status::Waiting => *status = Status::Deferred,
            Status::Dealt | Status::Deferred => {}
        }
        true
    }

    pub(crate) fn taken(&self) {
        self.settle();
    }

    pub(crate) async fn checkpoint(&self) -> Result<(), StoreFailed> {
        self.marks.checkpoint().await
    }

    fn settle(&self) {
        let mut status = self.status.lock();
        match *status {
            Status::Waiting => {}
            Status::New | Status::Dealt | Status::Deferred => return,
        }
        *status = Status::Dealt;
        let mut state = self.marks.state.lock();
        let key = (self.chat.channel.clone(), self.root.clone());
        let State { rooms, saved, .. } = &mut *state;
        let Some(room) = rooms.get_mut(&key) else {
            return;
        };
        room.pending.remove(&self.ts);
        let dealt = saved
            .get_mut(&self.chat.channel)
            .and_then(|chat| chat.waiting_mut(&self.root))
            .map_or(&mut room.dealt, |waiting| &mut waiting.dealt);
        dealt.insert(self.ts.clone());
        let through = match room.pending.first() {
            Some(first) => dealt.range::<String, _>(..first).next_back(),
            None => dealt.last(),
        }
        .cloned();
        match self.kind {
            Kind::Discord(_) => {
                let oldest = dealt
                    .last()
                    .and_then(|ts| self.kind.sent(ts))
                    .and_then(|sent| sent.checked_sub(HORIZON));
                while dealt.len() > super::discord::READBACK_ROWS
                    || dealt.first().is_some_and(|ts| self.kind.sent(ts) < oldest)
                {
                    dealt.pop_first();
                }
            }
            Kind::Slack(_) => {
                if let Some(through) = &through {
                    dealt.retain(|ts| ts > through);
                }
            }
        }
        let waiting = room.waiting(&self.kind);
        if room.pending.is_empty() {
            rooms.remove(&key);
        }
        if let Some(chat) = saved.get_mut(&self.chat.channel) {
            if let Some(through) = through
                && let Some(mark) = chat.threads.get_mut(&self.root)
                && *mark < through
            {
                *mark = through;
            }
            chat.set_waiting(&self.root, waiting);
            self.marks.changed(&mut state);
        }
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        self.settle();
    }
}

fn joined<T>(
    service: Service,
    result: Result<Result<T, StoreFailed>, dekopon_concurrency::OffloadError>,
) -> Result<T, StoreFailed> {
    match result {
        Ok(result) => result,
        Err(error) => {
            let class = dekopon_core::TaskOutcome::from(error).category();
            match service {
                Service::Slack => {
                    dekopon_core::error_event!(event: "gateway_slack_mark_write_failed", class: class)
                }
                Service::Discord => {
                    dekopon_core::error_event!(event: "gateway_discord_mark_write_failed", class: class)
                }
            }
            Err(StoreFailed)
        }
    }
}

fn utc(time: SystemTime, width: usize) -> String {
    let time = humantime::format_rfc3339_seconds(time).to_string();
    format!(
        "{} UTC",
        time.get(..width).unwrap_or(&time).replace('T', " ")
    )
}

#[derive(Clone, Copy)]
pub(crate) struct Missed {
    service: Service,
    opened: SystemTime,
}

impl Missed {
    pub(crate) fn new(service: Service, opened: SystemTime) -> Self {
        Self { service, opened }
    }

    pub(crate) fn note(self) -> String {
        format!(
            "[gateway: {} couldn't reach me until {}. The lines marked with a time were written before that, and you're seeing them only now. Decide what still needs an answer.]",
            self.service.name(),
            utc(self.opened, 16)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::discord::{READBACK_ROWS, snowflake_time};

    #[test]
    fn reconnect_keeps_an_old_slack_thread_behind_its_first_waiter_until_settlement() {
        let marks = Arc::new(Marks::new(Service::Slack, "fixture"));
        let now = slack_instant("1700000000.000000").unwrap();
        let look = |at| marks.snapshot_for_look("T0TEAM", (at, tokio::time::Instant::now()));
        assert!(look(now).is_empty());
        let root = slack_timestamp(now - Duration::from_hours(25));
        let reply = |ts| {
            marks
                .slack_line("C0ROOM", SlackChannelKind::PrivateChannel, &root, ts)
                .unwrap()
        };
        let old = reply(&root);
        old.arrive(true);
        old.taken();
        let first = reply("1699999999.000001");
        let second = reply("1699999999.500000");
        let last = reply("1700000000.000000");
        first.arrive(true);
        second.arrive(true);
        last.arrive(true);
        let snapshot = look(now);
        let active = &snapshot[first.chat()];
        assert!(active.waiting);
        assert_eq!(active.marks.newest(), Some("1699999999.000000"));
        first.taken();
        assert_eq!(
            look(now)[first.chat()].marks.newest(),
            Some(first.ts.as_str())
        );
        let boundary = now + HORIZON;
        assert_eq!(
            look(boundary)[first.chat()].marks.newest(),
            Some("1699999999.999999")
        );
        second.taken();
        last.taken();
        let settled = look(boundary);
        assert!(!settled[first.chat()].waiting);
        assert_eq!(settled[first.chat()].marks.newest(), Some(last.ts.as_str()));
        assert!(look(boundary + Duration::from_micros(1)).is_empty());
    }

    #[test]
    fn taking_a_newer_line_leaves_the_mark_behind_the_older_waiter() {
        const OLDER: &str = "1700000000.000001";
        const NEWER: &str = "1700000000.000002";
        let marks = Arc::new(Marks::new(Service::Slack, "fixture"));
        let opened = (slack_instant(NEWER).unwrap(), tokio::time::Instant::now());
        assert!(marks.snapshot_for_look("T0TEAM", opened).is_empty());
        let older = marks
            .slack_line("C0ROOM", SlackChannelKind::Channel, OLDER, OLDER)
            .unwrap();
        let newer = marks
            .slack_line("C0ROOM", SlackChannelKind::Channel, OLDER, NEWER)
            .unwrap();
        newer.arrive(true);
        older.arrive(true);
        newer.taken();
        assert_eq!(
            marks.snapshot_for_look("T0TEAM", opened)[older.chat()]
                .marks
                .newest(),
            Some("1700000000.000000")
        );
        assert!(marks.covered("C0ROOM", OLDER, NEWER));
        let mut expired = marks.state.lock().saved.clone();
        expire(&mut expired, opened.0 + HORIZON);
        assert!(expired["C0ROOM"].slack_waiting.is_empty());
        assert_eq!(expired["C0ROOM"].newest(), Some(NEWER));
        older.taken();
        assert!(marks.state.lock().saved["C0ROOM"].slack_waiting.is_empty());
        assert_eq!(
            marks.snapshot_for_look("T0TEAM", opened)[older.chat()]
                .marks
                .newest(),
            Some(NEWER)
        );
        assert!(marks.snapshot_for_look("T0OTHER", opened).is_empty());
    }

    fn discord_dm() -> Conversation {
        Conversation {
            kind: dekopon_broker_protocol::ConversationKind::DirectMessage,
            container: None,
            id: "1".to_owned(),
            thread: None,
        }
    }

    #[test]
    fn discord_restores_before_the_oldest_waiter_when_the_newer_arrives_first() {
        let conversation = discord_dm();
        let id = 1_500_000_000_000_000_101;
        for (prior, expected) in [(None, id - 1), (Some(id - 5), id - 5)] {
            let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
            if let Some(prior) = prior {
                let line = marks.discord_line(&conversation, prior);
                line.arrive(true);
                line.taken();
            }
            let older = marks.discord_line(&conversation, id);
            let newer = marks.discord_line(&conversation, id + 1);
            newer.arrive(true);
            older.arrive(true);
            let opened = (newer.sent().unwrap(), tokio::time::Instant::now());
            let snapshot = marks.snapshot_for_look("2", opened);
            let chat = &snapshot[older.chat()];
            assert!(chat.waiting);
            assert_eq!(chat.marks.newest().unwrap(), discord_stamp(expected));
            assert!(!marks.discord_cut(&conversation.id, id));
        }
    }

    #[test]
    fn discord_reconnect_preserves_a_settled_mark_above_a_late_waiter() {
        let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
        let conversation = discord_dm();
        let answered = marks.discord_line(&conversation, 102);
        let older = marks.discord_line(&conversation, 101);
        let opened = (answered.sent().unwrap(), tokio::time::Instant::now());
        answered.arrive(true);
        answered.taken();
        older.arrive(true);
        let look = || marks.snapshot_for_look("2", opened);
        for _ in 0..2 {
            assert_eq!(
                look()[older.chat()].marks.newest().unwrap(),
                discord_stamp(100)
            );
            assert!(marks.discord_cut(&conversation.id, 102));
            marks.open_chat(older.chat(), opened.1);
        }
        older.taken();
        assert_eq!(
            look()[older.chat()].marks.newest(),
            Some(answered.ts.as_str())
        );
    }

    #[test]
    fn discord_keeps_settled_ids_across_mark_advances_up_to_the_page_limit() {
        let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
        let conversation = discord_dm();
        let limit = u64::try_from(READBACK_ROWS).unwrap();
        let pending = marks.discord_line(&conversation, limit + 2);
        for id in 1..=limit + 1 {
            let line = marks.discord_line(&conversation, id);
            line.arrive(true);
            if id == 1 {
                pending.arrive(true);
            }
            line.taken();
        }
        assert!(!marks.discord_cut(&conversation.id, 1));
        assert!(marks.discord_cut(&conversation.id, 2));
        assert!(marks.discord_cut(&conversation.id, limit + 1));
        assert!(!marks.discord_cut(&conversation.id, limit + 2));
        pending.taken();
        assert!(!marks.discord_cut(&conversation.id, 2));
        assert!(marks.discord_cut(&conversation.id, 3));
        assert!(marks.discord_cut(&conversation.id, limit + 2));
    }

    #[test]
    fn discord_expiring_the_last_waiter_keeps_recent_answers() {
        let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
        let conversation = discord_dm();
        let waiting = marks.discord_line(&conversation, 1);
        waiting.arrive(true);
        let first = 1 << 22;
        let last = 2 << 22;
        for id in [first, last] {
            let line = marks.discord_line(&conversation, id);
            line.arrive(true);
            line.taken();
        }
        let now = snowflake_time(first) + HORIZON;
        for at in [now, now + Duration::from_micros(1)] {
            let snapshot = marks.snapshot_for_look("2", (at, tokio::time::Instant::now()));
            assert_eq!(
                snapshot[waiting.chat()].marks.newest().unwrap(),
                discord_stamp(last)
            );
            assert_eq!(marks.discord_cut(&conversation.id, first), at == now);
            assert!(marks.discord_cut(&conversation.id, last));
        }
    }

    #[test]
    fn discord_rewinds_only_to_the_first_eligible_millisecond() {
        let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
        let conversation = discord_dm();
        let first = 1 << 22;
        let next = 2 << 22;
        let expired = marks.discord_line(&conversation, first - 2);
        let boundary = marks.discord_line(&conversation, first);
        let newer = marks.discord_line(&conversation, next);
        newer.arrive(true);
        boundary.arrive(true);
        expired.arrive(true);
        let now = boundary.sent().unwrap() + HORIZON;
        for (at, expected) in [(now, first - 1), (now + Duration::from_micros(1), next - 1)] {
            let snapshot = marks.snapshot_for_look("2", (at, tokio::time::Instant::now()));
            assert_eq!(
                snapshot[boundary.chat()].marks.newest().unwrap(),
                discord_stamp(expected)
            );
        }
    }

    #[test]
    fn discord_marks_order_snowflakes_by_number_and_expire_with_the_chat() {
        let marks = Arc::new(Marks::new(Service::Discord, "fixture"));
        let conversation = discord_dm();
        let older = marks.discord_line(&conversation, 9);
        let newer = marks.discord_line(&conversation, 10);
        let now = newer.sent().unwrap();
        let opened = (now, tokio::time::Instant::now());
        assert!(marks.snapshot_for_look("2", opened).is_empty());
        assert!(newer.is_after(&older));
        older.arrive(true);
        newer.arrive(true);
        newer.taken();
        let through = || {
            marks.snapshot_for_look("2", opened)[newer.chat()]
                .marks
                .newest()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        assert_eq!(through(), 8);
        assert!(marks.discord_cut(&conversation.id, 10));
        let cut = marks.discord_line(&conversation, 11);
        marks.hold_cut(&conversation, cut.post());
        marks.open_chat(older.chat(), opened.1);
        assert_eq!(through(), 8);
        older.taken();
        assert_eq!(through(), 11);
        assert!(
            marks
                .snapshot_for_look("2", (now + HORIZON + Duration::from_secs(1), opened.1))
                .is_empty()
        );
    }
}
