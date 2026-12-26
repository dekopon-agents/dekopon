use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use dekopon_concurrency::{Mutex, offload};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::{SlackChannelKind, canonical_timestamp, slack_timestamp};
use crate::store::{DurableStore, StoreFailed};

pub(super) const HORIZON: Duration = Duration::from_hours(24);

pub(super) fn oldest(now: SystemTime) -> String {
    slack_timestamp(now.checked_sub(HORIZON).unwrap_or(SystemTime::UNIX_EPOCH))
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ChatMarks {
    pub(super) kind: SlackChannelKind,
    pub(super) top: Option<String>,
    pub(super) threads: BTreeMap<String, String>,
}

impl ChatMarks {
    pub(super) fn newest(&self) -> Option<&str> {
        self.top
            .iter()
            .chain(self.threads.values())
            .max()
            .map(String::as_str)
    }

    pub(super) fn for_unmarked_thread(&self) -> Option<&str> {
        self.top.as_deref().or_else(|| self.newest())
    }
}

pub(super) struct LookMark {
    pub(super) marks: ChatMarks,
    pub(super) waiting: bool,
}

type Saved = BTreeMap<String, ChatMarks>;

#[derive(Default, Deserialize, Serialize)]
struct SavedMarks {
    team: Option<String>,
    chats: Saved,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ChatKey {
    pub(crate) channel: String,
    pub(crate) thread: Option<String>,
}

impl ChatKey {
    fn of(channel: &str, kind: SlackChannelKind, thread: &str) -> Self {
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
    let oldest = oldest(now);
    saved.retain(|_, chat| {
        chat.threads.retain(|_, ts| *ts >= oldest);
        if chat.top.as_ref().is_some_and(|ts| *ts < oldest) {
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

pub(super) struct Marks {
    store: OnceLock<Arc<DurableStore>>,
    name: String,
    state: Mutex<State>,
    changed: Notify,
}

impl Marks {
    pub(super) fn new(name: &str) -> Self {
        Self {
            store: OnceLock::new(),
            name: format!("slack-marks/{name}"),
            state: Mutex::new("slack.marks", State::default()),
            changed: Notify::new(),
        }
    }

    pub(super) async fn restore(
        self: &Arc<Self>,
        store: Arc<DurableStore>,
    ) -> Result<(), StoreFailed> {
        let marks = Arc::clone(self);
        joined(
            offload(move || {
                let mut saved: SavedMarks = store.read_meta(&marks.name)?.unwrap_or_default();
                expire(&mut saved.chats, SystemTime::now());
                let mut state = marks.state.lock();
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

    pub(super) fn snapshot_for_look(
        &self,
        team: &str,
        (now, opened): (SystemTime, tokio::time::Instant),
    ) -> BTreeMap<ChatKey, LookMark> {
        let mut state = self.state.lock();
        if state.team.as_deref() != Some(team) {
            state.team = Some(team.to_owned());
            state.saved.clear();
            state.boot.clear();
            state.rooms.clear();
            state.held.clear();
        }
        expire(&mut state.saved, now);
        expire(&mut state.boot, now);
        let mut chats = BTreeMap::new();
        for (channel, chat) in &state.saved {
            match chat.kind {
                SlackChannelKind::Im | SlackChannelKind::Mpim => {
                    let waiting = state
                        .rooms
                        .range((channel.clone(), String::new())..)
                        .next()
                        .is_some_and(|((id, _), _)| id == channel);
                    chats.insert(
                        ChatKey::of(channel, chat.kind, ""),
                        LookMark {
                            marks: chat.clone(),
                            waiting,
                        },
                    );
                }
                SlackChannelKind::Channel | SlackChannelKind::PrivateChannel => {
                    for (root, mark) in &chat.threads {
                        chats.insert(
                            ChatKey::of(channel, chat.kind, root),
                            LookMark {
                                marks: ChatMarks {
                                    kind: chat.kind,
                                    top: None,
                                    threads: BTreeMap::from([(root.clone(), mark.clone())]),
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

    // A cut turn's file already holds these posts, so a look passes over them.
    pub(super) fn hold_cut(&self, posts: impl IntoIterator<Item = Post>) {
        self.state.lock().cut.extend(posts);
    }

    // Older posts of the chat wait in line by now, so moving the mark can't pass one of them.
    fn pass_cut(self: &Arc<Self>, chat: &ChatKey) {
        let passed: Vec<_> = {
            let state = self.state.lock();
            let Some(kind) = state.saved.get(&chat.channel).map(|chat| chat.kind) else {
                return;
            };
            state
                .cut
                .iter()
                .filter(|post| ChatKey::of(&post.channel, kind, &post.root) == *chat)
                .filter_map(|post| self.line(&post.channel, kind, &post.root, &post.ts))
                .collect()
        };
        for line in passed {
            line.arrive(true);
            line.taken();
        }
    }

    pub(super) fn open_chat(self: &Arc<Self>, chat: &ChatKey, opened: tokio::time::Instant) {
        self.pass_cut(chat);
        let mut state = self.state.lock();
        if state.looking.get(chat).is_none_or(|since| *since == opened) {
            state.looking.remove(chat);
            state.held.remove(chat);
        }
    }

    pub(super) fn holds_live(&self) -> bool {
        !self.state.lock().held.is_empty()
    }

    pub(super) fn covered(&self, channel: &str, root: &str, ts: &str) -> bool {
        let state = self.state.lock();
        state
            .cut
            .iter()
            .any(|post| post.channel == channel && post.ts == ts)
            || state
                .boot
                .get(channel)
                .and_then(|chat| chat.threads.get(root))
                .is_some_and(|mark| ts <= mark.as_str())
    }

    pub(super) fn thread_gone(&self, channel: &str, root: &str) {
        let mut state = self.state.lock();
        if state
            .saved
            .get_mut(channel)
            .is_some_and(|chat| chat.threads.remove(root).is_some())
        {
            self.changed(&mut state);
        }
    }

    pub(super) fn line(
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
            chat: ChatKey::of(channel, kind, root),
            kind,
            root: root.to_owned(),
            ts: ts.to_owned(),
            status: Mutex::new("slack.mark.line", Status::New),
        }))
    }

    fn changed(&self, state: &mut State) {
        state.dirty = true;
        if self.store.get().is_some() {
            self.changed.notify_one();
        }
    }

    pub(super) async fn changes(&self) {
        self.changed.notified().await;
    }

    pub(super) async fn checkpoint(self: &Arc<Self>) -> Result<(), StoreFailed> {
        if self.store.get().is_none() {
            return Ok(());
        }
        let marks = Arc::clone(self);
        joined(offload(move || marks.flush()).await)
    }

    fn flush(&self) -> Result<(), StoreFailed> {
        if let Some(store) = self.store.get() {
            // The store lock orders snapshots even when the caller of an offload was cancelled.
            store.write_meta(&self.name, || {
                let mut state = self.state.lock();
                std::mem::take(&mut state.dirty).then(|| SavedMarks {
                    team: state.team.clone(),
                    chats: state.saved.clone(),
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
    kind: SlackChannelKind,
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
        let chat = self.saved_chat(&mut state);
        chat.kind = self.kind;
        if self.ts == self.root
            && matches!(self.kind, SlackChannelKind::Im | SlackChannelKind::Mpim)
            && chat.top.as_ref().is_none_or(|top| *top < self.ts)
        {
            chat.top = Some(self.ts.clone());
        }
        chat.threads
            .entry(self.root.clone())
            .or_insert_with(|| self.just_before());
        state
            .rooms
            .entry((self.chat.channel.clone(), self.root.clone()))
            .or_default()
            .pending
            .insert(self.ts.clone());
        *status = Status::Waiting;
        self.marks.changed(&mut state);
    }

    // Slack won't send an acknowledged line again, so its thread needs a mark before a stop can drop the look.
    pub(super) fn held_for_look(&self) {
        let mut state = self.marks.state.lock();
        state.held.insert(self.chat.clone());
        let before = self.just_before();
        let chat = self.saved_chat(&mut state);
        let mark = match chat.for_unmarked_thread() {
            Some(mark) if mark < before.as_str() => mark.to_owned(),
            Some(_) | None => before,
        };
        chat.threads.entry(self.root.clone()).or_insert(mark);
        self.marks.changed(&mut state);
    }

    fn saved_chat<'a>(&self, state: &'a mut State) -> &'a mut ChatMarks {
        state
            .saved
            .entry(self.chat.channel.clone())
            .or_insert_with(|| ChatMarks {
                kind: self.kind,
                top: None,
                threads: BTreeMap::new(),
            })
    }

    fn just_before(&self) -> String {
        super::slack_instant(&self.ts)
            .and_then(|at| at.checked_sub(Duration::from_micros(1)))
            .map_or_else(|| self.ts.clone(), slack_timestamp)
    }

    pub(super) fn chat(&self) -> &ChatKey {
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
        super::slack_instant(&self.ts)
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
        let Some(room) = state.rooms.get_mut(&key) else {
            return;
        };
        room.pending.remove(&self.ts);
        room.dealt.insert(self.ts.clone());
        let through = match room.pending.first() {
            Some(first) => room.dealt.range::<String, _>(..first).next_back(),
            None => room.dealt.last(),
        }
        .cloned();
        if let Some(through) = &through {
            room.dealt.retain(|ts| ts > through);
        }
        if room.pending.is_empty() {
            state.rooms.remove(&key);
        }
        if let Some(through) = through
            && let Some(mark) = state
                .saved
                .get_mut(&self.chat.channel)
                .and_then(|chat| chat.threads.get_mut(&self.root))
            && *mark < through
        {
            *mark = through;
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
    result: Result<Result<T, StoreFailed>, dekopon_concurrency::OffloadError>,
) -> Result<T, StoreFailed> {
    match result {
        Ok(result) => result,
        Err(error) => {
            dekopon_core::error_event!(event: "gateway_slack_mark_write_failed", class: dekopon_core::TaskOutcome::from(error).category());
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

pub(crate) fn note(opened: SystemTime) -> String {
    format!(
        "[gateway: Slack couldn't reach me until {}. The lines marked with a time were written before that, and you're seeing them only now. Decide what still needs an answer.]",
        utc(opened, 16)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn taking_a_newer_line_leaves_the_mark_behind_the_older_waiter() {
        const OLDER: &str = "1700000000.000001";
        const NEWER: &str = "1700000000.000002";
        let marks = Arc::new(Marks::new("fixture"));
        let opened = (
            super::super::slack_instant(NEWER).unwrap(),
            tokio::time::Instant::now(),
        );
        assert!(marks.snapshot_for_look("T0TEAM", opened).is_empty());
        let older = marks
            .line("C0ROOM", SlackChannelKind::Channel, OLDER, OLDER)
            .unwrap();
        let newer = marks
            .line("C0ROOM", SlackChannelKind::Channel, OLDER, NEWER)
            .unwrap();
        older.arrive(true);
        newer.arrive(true);
        newer.taken();
        assert_eq!(
            marks.snapshot_for_look("T0TEAM", opened)[older.chat()]
                .marks
                .newest(),
            Some("1700000000.000000")
        );
        older.taken();
        assert_eq!(
            marks.snapshot_for_look("T0TEAM", opened)[older.chat()]
                .marks
                .newest(),
            Some(NEWER)
        );
        assert!(marks.snapshot_for_look("T0OTHER", opened).is_empty());
    }
}
