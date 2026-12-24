#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::{
    collections::HashMap,
    sync::{Arc, Weak, atomic::Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_agent::arrival::{Arrival, Lands, Speaker, Words, companion};
use dekopon_broker_protocol::{Conversation, SendDecision, SendGate};
use dekopon_concurrency::{AsyncRwLock, Backpressure, Mutex};
use dekopon_core::asset::AssetKind;
use dekopon_process::{CancelHandle, CancelSignal, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandProposal, JobControl,
    Streams,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::{
    asset::{AssetSourceRef, PendingAsset, UNNAMED_FILE},
    journal::FollowMarker,
    store::{Change, ConversationKey, DurableStore, FollowRow, StoreFailed},
    transport::{InboundMessage, MessageId},
};

const LAPSE: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_TICKETS: usize = 1024;
const QUIET: Duration = Duration::from_secs(30);
const MAX_WAIT: Duration = Duration::from_secs(120);
pub(crate) const LEAVE: &str = "dekopon-provider-follow.leave";

pub(crate) struct Overheard<'a>(pub &'a mut InboundMessage);

impl Arrival for Overheard<'_> {
    fn lands(&self) -> Lands {
        Lands::Rides
    }

    fn words(self) -> Words {
        let post = self.0;
        // The files come first because a long post is cut at its end.
        let mut lines: Vec<_> = post
            .assets
            .iter()
            .map(|file| posted(file, &post.message_id))
            .collect();
        if lines.is_empty() || !post.text.is_empty() {
            lines.push(std::mem::take(&mut post.text));
        }
        Words::Said {
            by: Speaker::Person(post.subject.name().clone()),
            text: lines.join("\n"),
        }
    }
}

fn posted(file: &PendingAsset, message: &MessageId) -> String {
    // A line break in a file's name would let it pass for another person's message.
    let mut name: String = file.name.chars().filter(|c| !c.is_control()).collect();
    if name.is_empty() || name == UNNAMED_FILE {
        name = format!("unnamed ({})", AssetKind::of(&file.mime).label());
    }
    if let Some(AssetSourceRef::Slack { file_id, .. }) = &file.source
        && let Some(ts) = message.native_id()
    {
        return format!("[posted a file: {name}; Slack message {ts}, file {file_id}]");
    }
    format!("[posted a file: {name}]")
}

struct Pending {
    invitation: u64,
    message: InboundMessage,
    first: tokio::time::Instant,
    latest: tokio::time::Instant,
}

impl Pending {
    fn into_message(self) -> InboundMessage {
        let mut message = self.message;
        if let MessageId::Native(id) = message.message_id {
            message.message_id = MessageId::Follow(id, self.invitation);
        }
        message
    }
}

fn carry(from: &mut InboundMessage, to: &mut InboundMessage) -> bool {
    let Some(line) = companion(Overheard(from)) else {
        return false;
    };
    to.earlier = std::mem::take(&mut from.earlier);
    to.earlier.push(line);
    true
}

pub(crate) fn gather(mut older: InboundMessage, newest: &mut InboundMessage, room: KeepsRoom) {
    match room {
        // The turn writes the older lines to the room's history, under their own speakers.
        KeepsRoom::Yes => {}
        KeepsRoom::No => {
            let (text, earlier) = (older.text.clone(), older.earlier.clone());
            carry(&mut older, newest);
            (older.text, older.earlier) = (text, earlier);
        }
    }
    // A follow turn may stay silent, which is no answer to this person's own request.
    if older.subject == newest.subject
        && let (MessageId::Native(_), MessageId::Follow(id, _)) =
            (&older.message_id, &mut newest.message_id)
    {
        newest.message_id = MessageId::Native(std::mem::take(id));
    }
    newest.assets.splice(0..0, older.assets.iter().cloned());
    if let Some(waiting) = &older.waiting {
        older.tracking.absorb(waiting.tracking.clone());
    }
    newest.waiting = Some(Box::new(older));
}

#[derive(Clone, Copy)]
pub(crate) enum KeepsRoom {
    Yes,
    No,
}

#[derive(Default)]
pub(crate) struct Debounce {
    pending: HashMap<String, Pending>,
}

impl Debounce {
    pub(crate) fn offer(
        &mut self,
        key: String,
        invitation: u64,
        mut message: InboundMessage,
        now: tokio::time::Instant,
    ) -> bool {
        if self
            .pending
            .get(&key)
            .is_some_and(|pending| pending.invitation != invitation)
        {
            self.pending.remove(&key);
        }
        if let Some(pending) = self.pending.get_mut(&key) {
            if pending.message.earlier.len() >= crate::session::MAILBOX_CAPACITY - 1 {
                return false;
            }
            if !carry(&mut pending.message, &mut message) {
                return false;
            }
            message
                .tracking
                .absorb(std::mem::take(&mut pending.message.tracking));
            pending.message = message;
            pending.latest = now;
            return true;
        }
        if self.pending.len() == MAX_TICKETS {
            return false;
        }
        self.pending.insert(
            key,
            Pending {
                invitation,
                message,
                first: now,
                latest: now,
            },
        );
        true
    }

    pub(crate) fn hand_over(
        &mut self,
        key: &str,
        ticket: FollowTicket,
        mention: &mut InboundMessage,
    ) {
        let Some(pending) = self.pending.remove(key) else {
            return;
        };
        // An agent that leaves by its own command suspends the ticket without clearing this entry.
        if ticket.invitation() != Some(pending.invitation) {
            return;
        }
        let waiting = pending.into_message();
        let mut copy = waiting.clone();
        if copy.earlier.len() >= crate::session::MAILBOX_CAPACITY - 1 {
            copy.earlier.remove(0);
        }
        carry(&mut copy, mention);
        mention.waiting = Some(Box::new(waiting));
    }

    pub(crate) fn remove(&mut self, key: &str) {
        self.pending.remove(key);
    }

    pub(crate) fn deadline(&self) -> Option<tokio::time::Instant> {
        self.pending
            .values()
            .map(|pending| (pending.latest + QUIET).min(pending.first + MAX_WAIT))
            .min()
    }

    pub(crate) fn due(&mut self, now: tokio::time::Instant) -> Vec<InboundMessage> {
        let keys: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, pending)| (pending.latest + QUIET).min(pending.first + MAX_WAIT) <= now)
            .map(|(key, _)| key.clone())
            .collect();
        keys.into_iter()
            .filter_map(|key| self.pending.remove(&key))
            .map(Pending::into_message)
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowTicket {
    Active { until_ms: u64, invitation: u64 },
    Lapsed,
    Absent,
}

impl FollowTicket {
    pub(crate) fn invitation(self) -> Option<u64> {
        match self {
            Self::Active { invitation, .. } => Some(invitation),
            Self::Absent | Self::Lapsed => None,
        }
    }

    pub(crate) fn admits(self, message: &MessageId) -> bool {
        matches!((self, message), (Self::Active { invitation, .. }, MessageId::Follow(_, accepted)) if invitation == *accepted)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct MarkerSeq(u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum FollowHome {
    Conversation(ConversationKey),
    Retained,
    Memory,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Place {
    pub(crate) transport: String,
    pub(crate) conversation: Conversation,
}

impl Place {
    pub(crate) fn of(message: &InboundMessage) -> Self {
        Self {
            transport: message.transport.clone(),
            conversation: message.conversation.clone(),
        }
    }
}

pub(crate) struct Followed {
    pub(crate) places: Vec<Conversation>,
    pub(crate) unplaced: usize,
}

#[derive(Clone)]
struct Marked {
    place: Option<Place>,
    invitation: MarkerSeq,
    marker: FollowMarker,
    seq: MarkerSeq,
    home: FollowHome,
    writes: Arc<AsyncRwLock<(), Backpressure>>,
    stopping: Weak<watch::Sender<()>>,
    cancel: CancelHandle,
    signal: CancelSignal,
}

#[derive(Clone)]
pub(crate) struct RunningInvitation {
    pub(crate) key: String,
    pub(crate) id: u64,
    pub(crate) signal: CancelSignal,
    pub(crate) gate: SendGate,
}

pub(crate) struct GroupStop {
    writes: Arc<AsyncRwLock<(), Backpressure>>,
    pub(crate) invitation: u64,
    _pending: Arc<watch::Sender<()>>,
}

impl GroupStop {
    pub(crate) async fn drain_writes(&self) {
        drop(self.writes.write().await);
    }

    pub(crate) async fn suspend<'a>(
        &'a self,
        table: &FollowTable,
        key: &str,
    ) -> Option<dekopon_concurrency::AsyncRwLockWriteGuard<'a, ()>> {
        let exclusive = self.writes.write().await;
        table
            .suspend_invitation(key, self.invitation)
            .then_some(exclusive)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowError {
    Store,
    Full,
    Leaving,
    Absent,
    Clock,
}

impl FollowError {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::Full => "over-capacity",
            Self::Leaving => "leaving",
            Self::Absent => "absent",
            Self::Clock => "clock",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum LeaveCause {
    Reaction,
    Mute,
    StopWord,
    Lapse,
}

impl LeaveCause {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Reaction => "reaction",
            Self::Mute => "mute",
            Self::StopWord => "stop-word",
            Self::Lapse => "lapse",
        }
    }
}

pub(crate) struct FollowTable {
    store: Option<Arc<DurableStore>>,
    resident: Mutex<HashMap<String, Marked>>,
    written: Mutex<HashMap<String, MarkerSeq>>,
    leaving: Mutex<HashMap<String, Marked>>,
    disk: Mutex<()>,
    next_seq: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    sweeping: AtomicBool,
}

#[must_use]
pub(crate) struct PendingFollow {
    table: Arc<FollowTable>,
    key: String,
    marked: Marked,
    lapsed: Vec<(String, FollowHome)>,
    route: usize,
}

impl PendingFollow {
    pub(crate) fn write(self) {
        let table = &self.table;
        let _disk = table.disk.lock();
        for (old, home) in &self.lapsed {
            if table.resident.lock().contains_key(old) {
                continue;
            }
            #[cfg(test)]
            table.sweeping.store(true, Ordering::Release);
            let removed = table.persist(old, home, Persist::Unfollow);
            #[cfg(test)]
            table.sweeping.store(false, Ordering::Release);
            if removed.is_ok() {
                table.written.lock().remove(old);
            }
        }
        let current = table
            .resident
            .lock()
            .get(&self.key)
            .is_some_and(|marked| marked.seq == self.marked.seq);
        if !current || table.leaving.lock().contains_key(&self.key) {
            return;
        }
        match table.persist(
            &self.key,
            &self.marked.home,
            Persist::Follow(self.marked.marker),
        ) {
            Ok(()) => {
                table
                    .written
                    .lock()
                    .insert(self.key.clone(), self.marked.seq);
            }
            Err(error) => {
                let mut resident = table.resident.lock();
                if resident
                    .get(&self.key)
                    .is_some_and(|marked| marked.seq == self.marked.seq)
                {
                    resident.remove(&self.key);
                }
                dekopon_core::warn_event!(
                    audit.event = "gateway.follow",
                    operation = "refused",
                    route = self.route,
                    reason = error.label(),
                    "gateway.follow"
                );
            }
        }
    }
}

enum Persist {
    Follow(FollowMarker),
    Unfollow,
}

impl FollowTable {
    pub(crate) fn active_invitations(&self, now: SystemTime) -> Arc<[u64]> {
        self.resident
            .lock()
            .values()
            .filter(|entry| millis(now) < entry.marker.until_ms)
            .map(|entry| entry.invitation.0)
            .collect::<Vec<_>>()
            .into()
    }
    pub(crate) fn restored(
        store: Option<Arc<DurableStore>>,
        follows: Vec<(FollowHome, FollowRow)>,
        now: SystemTime,
    ) -> Self {
        let mut resident = HashMap::new();
        let mut written = HashMap::new();
        let mut live: Vec<_> = follows
            .into_iter()
            .filter(|(_, row)| row.marker.until_ms > millis(now))
            .collect();
        live.sort_by_key(|(_, row)| std::cmp::Reverse(row.marker.until_ms));
        for (home, row) in live {
            if resident.len() == MAX_TICKETS {
                break;
            }
            if resident.contains_key(&row.key) {
                continue;
            }
            let seq = MarkerSeq(resident.len() as u64);
            let (cancel, signal) = CancelSignal::pair();
            resident.insert(
                row.key.clone(),
                Marked {
                    place: match &home {
                        FollowHome::Conversation(key) => key.thread(),
                        FollowHome::Retained | FollowHome::Memory => None,
                    },
                    invitation: seq,
                    marker: row.marker,
                    seq,
                    home,
                    writes: Arc::new(AsyncRwLock::backpressure("room.writes", ())),
                    stopping: Weak::new(),
                    cancel,
                    signal,
                },
            );
            written.insert(row.key, seq);
        }
        Self {
            next_seq: std::sync::atomic::AtomicU64::new(resident.len() as u64),
            resident: Mutex::new("follow.resident", resident),
            written: Mutex::new("follow.written", written),
            leaving: Mutex::new("follow.leaving", HashMap::new()),
            disk: Mutex::new("follow.disk", ()),
            #[cfg(test)]
            sweeping: AtomicBool::new(false),
            store,
        }
    }

    fn persist(&self, key: &str, home: &FollowHome, persist: Persist) -> Result<(), FollowError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let result = match (home, persist) {
            (FollowHome::Memory, _) => Ok(()),
            (FollowHome::Conversation(conversation), Persist::Follow(marker)) => {
                store.commit(vec![(
                    conversation.clone(),
                    Change::Follow(FollowRow {
                        key: key.to_owned(),
                        marker,
                    }),
                )])
            }
            (FollowHome::Conversation(conversation), Persist::Unfollow) => store.commit(vec![(
                conversation.clone(),
                Change::Unfollow {
                    follow: key.to_owned(),
                },
            )]),
            (FollowHome::Retained, Persist::Unfollow) => store.forget_retained_follow(key),
            (FollowHome::Retained, Persist::Follow(marker)) => {
                let place = self
                    .resident
                    .lock()
                    .get(key)
                    .and_then(|marked| marked.place.clone());
                store.retain_follow(key, marker, place.as_ref())
            }
        };
        result.map_err(|StoreFailed| FollowError::Store)
    }

    fn mark(&self, now: SystemTime, home: FollowHome) -> Result<Marked, FollowError> {
        let at_ms = millis(now);
        let until_ms = at_ms
            .checked_add(LAPSE.as_millis() as u64)
            .ok_or(FollowError::Clock)?;
        let seq = MarkerSeq(self.next_seq.fetch_add(1, Ordering::Relaxed));
        let (cancel, signal) = CancelSignal::pair();
        Ok(Marked {
            place: None,
            invitation: seq,
            marker: FollowMarker { at_ms, until_ms },
            seq,
            home,
            writes: Arc::new(AsyncRwLock::backpressure("room.writes", ())),
            stopping: Weak::new(),
            cancel,
            signal,
        })
    }

    pub(crate) fn ticket(&self, key: &str, now: SystemTime) -> FollowTicket {
        match self.resident.lock().get(key) {
            Some(marked) if millis(now) < marked.marker.until_ms => FollowTicket::Active {
                until_ms: marked.marker.until_ms,
                invitation: marked.invitation.0,
            },
            Some(_) => FollowTicket::Lapsed,
            None => FollowTicket::Absent,
        }
    }

    pub(crate) fn locate(&self, key: &str, place: Place) {
        if let Some(marked) = self.resident.lock().get_mut(key) {
            marked.place = Some(place);
        }
    }

    pub(crate) fn followed(&self, transport: &str, now: SystemTime) -> Followed {
        let resident = self.resident.lock();
        let mut followed = Followed {
            places: Vec::new(),
            unplaced: 0,
        };
        for marked in resident
            .values()
            .filter(|marked| millis(now) < marked.marker.until_ms)
        {
            match &marked.place {
                Some(place) if place.transport == transport => {
                    followed.places.push(place.conversation.clone());
                }
                Some(_) => {}
                None => followed.unplaced += 1,
            }
        }
        followed
    }

    pub(crate) fn running_invitation(
        self: &Arc<Self>,
        key: String,
        id: u64,
    ) -> Option<RunningInvitation> {
        let resident = self.resident.lock();
        let marked = resident.get(&key).filter(|entry| {
            entry.invitation.0 == id && millis(SystemTime::now()) < entry.marker.until_ms
        })?;
        let table = Arc::clone(self);
        let room = key.clone();
        let gate = SendGate::new(Arc::clone(&marked.writes), move || {
            let resident = table.resident.lock();
            let Some(entry) = resident.get(&room).filter(|entry| {
                entry.invitation.0 == id && millis(SystemTime::now()) < entry.marker.until_ms
            }) else {
                return SendDecision::Ended;
            };
            match entry.stopping.upgrade() {
                Some(stop) => SendDecision::Pending(stop.subscribe()),
                None => SendDecision::Admit,
            }
        });
        Some(RunningInvitation {
            key,
            id,
            signal: marked.signal.clone(),
            gate,
        })
    }

    pub(crate) fn begin_group_stop(
        &self,
        key: &str,
        expected: u64,
        now: SystemTime,
    ) -> Option<GroupStop> {
        let mut resident = self.resident.lock();
        let marked = resident.get_mut(key)?;
        let invitation = marked.invitation.0;
        if marked.marker.until_ms <= millis(now) || expected != invitation {
            return None;
        }
        let pending = marked.stopping.upgrade().unwrap_or_else(|| {
            let pending = Arc::new(watch::Sender::new(()));
            marked.stopping = Arc::downgrade(&pending);
            pending
        });
        Some(GroupStop {
            invitation,
            writes: Arc::clone(&marked.writes),
            _pending: pending,
        })
    }

    pub(crate) async fn wait_for_group_stop(&self, key: &str) {
        loop {
            let mut waiting = {
                let leaving = self.leaving.lock();
                let resident = self.resident.lock();
                let Some(pending) = leaving
                    .get(key)
                    .or_else(|| resident.get(key))
                    .and_then(|marked| marked.stopping.upgrade())
                else {
                    return;
                };
                pending.subscribe()
            };
            let _decision = dekopon_concurrency::wait("follow.group_stop", waiting.changed()).await;
        }
    }

    pub(crate) fn stay(
        self: &Arc<Self>,
        key: &str,
        home: FollowHome,
        now: SystemTime,
        route: usize,
        expected: Option<u64>,
    ) -> Result<PendingFollow, FollowError> {
        let mut marked = self.mark(now, home)?;
        let leaving = self.leaving.lock();
        if leaving.contains_key(key) {
            return Err(FollowError::Leaving);
        }
        let mut resident = self.resident.lock();
        if let Some(expected) = expected
            && !resident.get(key).is_some_and(|entry| {
                entry.invitation.0 == expected && millis(now) < entry.marker.until_ms
            })
        {
            return Err(FollowError::Absent);
        }
        let lapsed: Vec<(String, FollowHome)> = resident
            .iter()
            .filter(|(_, marked)| marked.marker.until_ms <= millis(now))
            .map(|(key, marked)| (key.clone(), marked.home.clone()))
            .collect();
        for (old, _) in &lapsed {
            if let Some(removed) = resident.remove(old) {
                if let Some(pending) = removed.stopping.upgrade() {
                    pending.send_replace(());
                }
                tracing::info!(
                    audit.event = "gateway.follow",
                    operation = "banished",
                    cause = "lapse",
                    "gateway.follow"
                );
            }
        }
        if !resident.contains_key(key) && resident.len() + leaving.len() >= MAX_TICKETS {
            return Err(FollowError::Full);
        }
        if let Some(active) = resident.get(key) {
            marked.place.clone_from(&active.place);
            marked.invitation = active.invitation;
            marked.writes.clone_from(&active.writes);
            marked.stopping.clone_from(&active.stopping);
            marked.cancel.clone_from(&active.cancel);
            marked.signal.clone_from(&active.signal);
        }
        resident.insert(key.to_owned(), marked.clone());
        Ok(PendingFollow {
            table: Arc::clone(self),
            key: key.to_owned(),
            marked,
            lapsed,
            route,
        })
    }

    pub(crate) fn refresh(
        &self,
        key: &str,
        now: SystemTime,
        expected: Option<u64>,
    ) -> Result<(), FollowError> {
        let _disk = self.disk.lock();
        let current = self.resident.lock().get(key).cloned();
        let Some(current) = current.filter(|current| {
            expected.is_none_or(|id| current.invitation.0 == id)
                && !self.leaving.lock().contains_key(key)
                && millis(now) < current.marker.until_ms
        }) else {
            return Err(FollowError::Absent);
        };
        let mut marked = self.mark(now, current.home)?;
        marked.place = current.place;
        marked.invitation = current.invitation;
        marked.writes.clone_from(&current.writes);
        marked.cancel.clone_from(&current.cancel);
        marked.signal.clone_from(&current.signal);
        match self.persist(key, &marked.home, Persist::Follow(marked.marker)) {
            Ok(()) => {
                if self.leaving.lock().contains_key(key) {
                    return Err(FollowError::Leaving);
                }
                self.written.lock().insert(key.to_owned(), marked.seq);
                let mut resident = self.resident.lock();
                if let Some(entry) = resident.get_mut(key)
                    && entry.seq == current.seq
                {
                    marked.stopping.clone_from(&entry.stopping);
                    *entry = marked;
                }
                Ok(())
            }
            Err(error) => {
                let last = self.written.lock().get(key).copied();
                let mut resident = self.resident.lock();
                if last
                    .is_some_and(|last| resident.get(key).is_some_and(|marked| marked.seq == last))
                {
                    resident.remove(key);
                }
                Err(error)
            }
        }
    }

    pub(crate) fn leave(&self, key: &str) -> Result<(), FollowError> {
        self.suspend(key);
        let _disk = self.disk.lock();
        self.persist_leave(key, None)
    }

    pub(crate) fn finish_group_stop(&self, key: &str, invitation: u64) -> Result<(), FollowError> {
        let _disk = self.disk.lock();
        self.persist_leave(key, Some(invitation))
    }

    fn persist_leave(&self, key: &str, expected: Option<u64>) -> Result<(), FollowError> {
        let home = self.leaving.lock().get(key).and_then(|marked| {
            expected
                .is_none_or(|id| id == marked.invitation.0)
                .then(|| marked.home.clone())
        });
        let Some(home) = home else {
            return Ok(());
        };
        if let Some(store) = &self.store {
            let owner = match &home {
                FollowHome::Conversation(owner) => Some(owner),
                FollowHome::Retained | FollowHome::Memory => None,
            };
            store
                .leave_follow(key, owner)
                .map_err(|StoreFailed| FollowError::Store)?;
        }
        self.written.lock().remove(key);
        if let Some(removed) = self.leaving.lock().remove(key)
            && let Some(stopping) = removed.stopping.upgrade()
        {
            stopping.send_replace(());
        }
        Ok(())
    }

    pub(crate) fn suspend(&self, key: &str) -> bool {
        self.suspend_if(key, |_| true)
    }

    pub(crate) fn suspend_invitation(&self, key: &str, invitation: u64) -> bool {
        self.suspend_if(key, |entry| {
            if entry.invitation.0 == invitation {
                entry.cancel.cancel();
                true
            } else {
                false
            }
        })
    }

    pub(crate) fn suspend_lapsed(&self, key: &str, now: SystemTime) -> bool {
        self.suspend_if(key, |entry| entry.marker.until_ms <= millis(now))
    }

    fn suspend_if(&self, key: &str, eligible: impl FnOnce(&Marked) -> bool) -> bool {
        let mut leaving = self.leaving.lock();
        let mut resident = self.resident.lock();
        if !resident.get(key).is_some_and(eligible) {
            return false;
        }
        if let Some(marked) = resident.remove(key) {
            if let Some(pending) = marked.stopping.upgrade() {
                pending.send_replace(());
            }
            leaving.insert(key.to_owned(), marked);
            return true;
        }
        false
    }
}

fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

fn append_field(digest: &mut Sha256, field: &str) {
    digest.update((field.len() as u64).to_be_bytes());
    digest.update(field.as_bytes());
}

pub(crate) fn follow_key(
    transport: &str,
    agent: &str,
    container: Option<&str>,
    conversation: &str,
) -> String {
    let mut digest = Sha256::new();
    for field in [
        transport,
        agent,
        container.unwrap_or_default(),
        conversation,
    ] {
        append_field(&mut digest, field);
    }
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) type PendingFollows = Arc<Mutex<Vec<PendingFollow>>>;

#[derive(Clone, Copy)]
pub(crate) enum LeaveTarget {
    Route,
    Invitation(Option<u64>),
}

impl LeaveTarget {
    fn invitation(self) -> Option<u64> {
        match self {
            Self::Route => None,
            Self::Invitation(id) => id,
        }
    }
}

pub(crate) struct FollowInvoker<I> {
    wakes: Option<crate::wake::SessionWakes>,
    questions: Option<dekopon_shell::Questions>,
    inner: I,
    ticket: Option<(Arc<FollowTable>, String, FollowHome, usize)>,
    admission: Option<u64>,
    place: Option<Place>,
    leave: Arc<Mutex<Option<LeaveTarget>>>,
    pending: PendingFollows,
    subscriptions: Option<crate::wake::ReviewSubscriptions>,
}

impl<I> FollowInvoker<I> {
    pub(crate) fn new(
        inner: I,
        ticket: Option<(Arc<FollowTable>, String, FollowHome, usize)>,
    ) -> Self {
        Self {
            inner,
            ticket,
            admission: None,
            place: None,
            leave: Arc::new(Mutex::new("follow.leave", None)),
            pending: Arc::new(Mutex::new("follow.pending", Vec::new())),
            wakes: None,
            questions: None,
            subscriptions: None,
        }
    }

    pub(crate) fn with_chat_actions(
        mut self,
        wakes: Option<crate::wake::SessionWakes>,
        questions: Option<dekopon_shell::Questions>,
    ) -> Self {
        self.wakes = wakes;
        self.questions = questions;
        self
    }

    pub(crate) fn with_subscriptions(
        mut self,
        subscriptions: Option<crate::wake::ReviewSubscriptions>,
    ) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    pub(crate) fn with_admission(mut self, invitation: Option<u64>) -> Self {
        self.admission = invitation;
        self
    }

    pub(crate) fn with_place(mut self, place: Place) -> Self {
        self.place = Some(place);
        self
    }

    fn leave_target(&self) -> LeaveTarget {
        if let Some((table, key, FollowHome::Retained, _)) = &self.ticket {
            LeaveTarget::Invitation(
                self.admission
                    .or_else(|| table.ticket(key, SystemTime::now()).invitation()),
            )
        } else {
            LeaveTarget::Route
        }
    }

    pub(crate) fn leave_request(&self) -> Arc<Mutex<Option<LeaveTarget>>> {
        Arc::clone(&self.leave)
    }

    pub(crate) fn pending_follows(&self) -> PendingFollows {
        Arc::clone(&self.pending)
    }
}

impl<I: CapabilityInvoker> CapabilityInvoker for FollowInvoker<I> {
    fn participant_handle(&self) -> Option<&str> {
        self.inner.participant_handle()
    }

    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        self.inner.cancel_signals()
    }
    fn granted(&self) -> Vec<String> {
        self.inner.granted()
    }
    fn is_granted(&self, capability: &str) -> bool {
        self.inner.is_granted(capability)
    }
    fn command_words(&self) -> Vec<String> {
        self.inner.command_words()
    }
    fn command_word_help(&self) -> std::collections::BTreeMap<String, String> {
        self.inner.command_word_help()
    }
    fn has_command_word(&self, word: &str) -> bool {
        self.inner.has_command_word(word)
    }
    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: Streams,
        tree: &TreeContext,
    ) -> dekopon_shell::RunResult {
        use dekopon_shell::RunResult;
        if call.word == "follow" && self.ticket.is_none() && self.inner.has_command_word(&call.word)
        {
            return RunResult::Returned(CapabilityCallResult::Failed {
                error: "follow is not enabled on this route".to_owned(),
                detail: None,
            });
        }
        let target = self.leave_target();
        match self.inner.run(call, streams, tree) {
            RunResult::Invoked {
                capability,
                input,
                secret_use,
                result,
            } => {
                let result = self.mark(target, &capability, &input, secret_use.as_ref(), result);
                RunResult::Invoked {
                    capability,
                    input,
                    secret_use,
                    result,
                }
            }
            RunResult::Returned(result) => RunResult::Returned(result),
            RunResult::Uncertain(result) => RunResult::Uncertain(result),
        }
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        self.inner.describe(capability)
    }
    fn has_local_progress(&self) -> bool {
        self.inner.has_local_progress()
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.inner.note(text, eta);
    }
    fn script_started(&self, tree: &mut TreeContext) {
        self.inner.script_started(tree);
    }
    fn script_finished(&self) {
        self.inner.script_finished();
    }
    fn spool_output(
        &self,
        whole: &dekopon_shell::WholeOutput,
        name: String,
    ) -> dekopon_shell::Kept {
        self.inner.spool_output(whole, name)
    }

    fn questions(&self) -> Option<&dekopon_shell::Questions> {
        self.questions.as_ref()
    }

    fn wakes(&self) -> Option<&dyn dekopon_shell::wake::WakeRegistrar> {
        self.wakes
            .as_ref()
            .map(|wakes| wakes as &dyn dekopon_shell::wake::WakeRegistrar)
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        self.inner.job_control()
    }
    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        tree: &TreeContext,
    ) -> CapabilityCallResult {
        let follow_capability = proposal.capability.starts_with("dekopon-provider-follow.");
        if follow_capability && self.ticket.is_none() {
            return CapabilityCallResult::Failed {
                error: "follow is not enabled on this route".to_owned(),
                detail: None,
            };
        }
        let capability = proposal.capability.clone();
        let input = proposal.input.clone();
        let secret_use = proposal.secret_use.clone();
        let target = self.leave_target();
        let result = self.inner.invoke(proposal, streams, tree);
        self.mark(target, &capability, &input, secret_use.as_ref(), result)
    }
}

impl<I: CapabilityInvoker> FollowInvoker<I> {
    fn mark(
        &self,
        target: LeaveTarget,
        capability: &str,
        input: &serde_json::Value,
        secret_use: Option<&dekopon_core::SecretUseProposal>,
        result: CapabilityCallResult,
    ) -> CapabilityCallResult {
        let result = match &self.subscriptions {
            Some(subscriptions) => subscriptions.reviewed(capability, input, result),
            None => result,
        };
        let stay = capability == "dekopon-provider-follow.stay"
            && secret_use.is_none()
            && input.as_object().is_some_and(serde_json::Map::is_empty);
        let leave = capability == LEAVE
            && secret_use.is_none()
            && input.as_object().is_some_and(serde_json::Map::is_empty);
        if leave
            && matches!(
                result,
                CapabilityCallResult::Succeeded | CapabilityCallResult::SucceededWithStderr(_)
            )
            && self.ticket.is_some()
        {
            *self.leave.lock() = Some(target);
        }
        if stay
            && matches!(
                result,
                CapabilityCallResult::Succeeded | CapabilityCallResult::SucceededWithStderr(_)
            )
            && let Some((table, key, home, route)) = &self.ticket
        {
            match table.stay(
                key,
                home.clone(),
                SystemTime::now(),
                *route,
                target.invitation().or(self.admission),
            ) {
                Ok(pending) => {
                    if let Some(place) = &self.place {
                        table.locate(key, place.clone());
                    }
                    self.pending.lock().push(pending);
                    tracing::info!(
                        audit.event = "gateway.follow",
                        operation = "invited",
                        route,
                        "gateway.follow"
                    )
                }
                Err(error) => {
                    dekopon_core::warn_event!(
                        audit.event = "gateway.follow",
                        operation = "refused",
                        route,
                        reason = error.label(),
                        "gateway.follow"
                    );
                    return CapabilityCallResult::Failed {
                        error: "follow marker was not persisted".to_owned(),
                        detail: None,
                    };
                }
            }
        }
        result
    }
}

#[cfg(test)]
impl FollowTable {
    pub(crate) fn sweeping_for_test(&self) -> bool {
        self.sweeping.load(Ordering::Acquire)
    }

    pub(crate) fn stay_and_write(
        self: &Arc<Self>,
        key: &str,
        home: FollowHome,
        now: SystemTime,
    ) -> Result<(), FollowError> {
        self.stay(key, home, now, 0, None)?.write();
        Ok(())
    }

    pub(crate) fn writing_for_test(&self) -> bool {
        self.disk.try_lock().is_none()
    }

    pub(crate) fn waiting_for_group_stop_for_test(&self, key: &str) -> bool {
        self.resident.lock().get(key).is_some_and(|marked| {
            marked
                .stopping
                .upgrade()
                .is_some_and(|pending| pending.receiver_count() > 0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_broker_protocol::ConversationKind;
    use serde_json::json;
    use std::os::fd::OwnedFd;

    mod provider_fixture {
        use dekopon_provider_sdk::{
            EffectKind, RiskLevel,
            clap::{self, Parser, Subcommand},
            provider::{self, Capability, Code, Failure, Proposal, Provider, Stdout, Usage},
        };
        use schemars::JsonSchema;
        use serde::{Deserialize, Serialize};

        pub(super) struct Follow;
        #[derive(Parser)]
        #[command(name = "follow")]
        pub(super) struct Args {
            #[command(subcommand)]
            verb: Verb,
        }
        #[derive(Subcommand)]
        enum Verb {
            Stay,
            Leave,
        }
        #[derive(Deserialize, Serialize, JsonSchema)]
        #[serde(deny_unknown_fields)]
        pub(super) struct Empty {}
        #[derive(Debug)]
        pub(super) struct Never;
        impl std::fmt::Display for Never {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("unreachable")
            }
        }
        impl Failure for Never {
            fn code(&self) -> Code {
                Code::USAGE
            }
        }
        pub(super) struct Stay;
        pub(super) struct Leave;
        macro_rules! capability {
            ($name:ident, $verb:literal) => {
                impl Capability for $name {
                    type Provider = Follow;
                    const NAME: &'static str = $verb;
                    const DESCRIPTION: &'static str = "Request a follow lifecycle transition";
                    const EFFECT: EffectKind = EffectKind::LocalWrite;
                    const RISK: RiskLevel = RiskLevel::Low;
                    type Input = Empty;
                    type Needs = ();
                    type Error = Never;
                    fn run(_: Empty, (): (), _: &mut Stdout) -> Result<(), Self::Error> {
                        Ok(())
                    }
                }
            };
        }
        capability!(Stay, "stay");
        capability!(Leave, "leave");
        impl Provider for Follow {
            const ID: &'static str = "dekopon-provider-follow";
            const COMMAND_WORDS: &'static [&'static str] = &["follow"];
            const DESCRIPTION: &'static str = "Test-only follow provider";
            type Args = Args;
            type Capabilities = (Stay, Leave);
            fn propose(args: Args, _: bool) -> Result<Proposal<Self>, Usage> {
                Ok(match args.verb {
                    Verb::Stay => Proposal::to::<Stay>(Empty {}),
                    Verb::Leave => Proposal::to::<Leave>(Empty {}),
                })
            }
        }
        #[test]
        fn sdk_declares_closed_no_argument_stay_and_leave() {
            let manifest = provider::manifest::<Follow>().unwrap();
            let capabilities = manifest.capabilities;
            assert_eq!(
                capabilities
                    .iter()
                    .map(|cap| cap.id.to_string())
                    .collect::<Vec<_>>(),
                [
                    "dekopon-provider-follow.stay",
                    "dekopon-provider-follow.leave"
                ]
            );
            for capability in capabilities {
                assert_eq!(capability.input_schema["type"], "object");
                assert_eq!(capability.input_schema["additionalProperties"], false);
                assert_eq!(
                    capability.input_schema["properties"]
                        .as_object()
                        .map(serde_json::Map::len)
                        .unwrap_or(0),
                    0
                );
            }
        }
    }

    struct RunLeg {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        input: serde_json::Value,
        secret_use: Option<dekopon_core::SecretUseProposal>,
        result: CapabilityCallResult,
    }

    impl CapabilityInvoker for RunLeg {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }
        fn command_words(&self) -> Vec<String> {
            vec!["follow".to_owned()]
        }
        fn run(
            &self,
            _: dekopon_shell::RunCall,
            _: Streams,
            _: &TreeContext,
        ) -> dekopon_shell::RunResult {
            self.calls.fetch_add(1, Ordering::Relaxed);
            dekopon_shell::RunResult::Invoked {
                capability: "dekopon-provider-follow.stay".to_owned(),
                input: self.input.clone(),
                secret_use: self.secret_use.clone(),
                result: self.result.clone(),
            }
        }
        fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
            panic!("Run owns dispatch")
        }
    }

    fn run_word<I: CapabilityInvoker>(invoker: &I, word: &str) -> dekopon_shell::RunResult {
        let (output, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
        invoker.run(
            dekopon_shell::RunCall {
                word: word.to_owned(),
                argv: Vec::new(),
            },
            Streams {
                stdin: None,
                stdout: OwnedFd::from(output),
            },
            &TreeContext::new(
                dekopon_process::Limits::default(),
                dekopon_process::CallBudget::new(1),
                dekopon_test_support::shell_threads(),
            ),
        )
    }

    #[test]
    fn follow_without_a_ticket_refuses_before_any_frame() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoker = FollowInvoker::new(
            RunLeg {
                calls: Arc::clone(&calls),
                input: json!({}),
                secret_use: None,
                result: CapabilityCallResult::Succeeded,
            },
            None,
        );
        assert!(matches!(
            run_word(&invoker, "follow"),
            dekopon_shell::RunResult::Returned(CapabilityCallResult::Failed { .. })
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    async fn assert_unresolved_follow_refusal(
        outcome: dekopon_broker_protocol::RunOutcome,
        expected: &str,
    ) {
        use dekopon_broker_protocol::{
            Arg, BrokerClient, BrokerRequest, BrokerResponse, FrameLimits, ProtocolVersion,
            ResponseEnvelope,
        };

        let directory = crate::tests::temporary();
        let response = ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Ran { outcome },
        };
        let mut broker = dekopon_test_support::BrokerFixture::answering(
            directory.path(),
            [
                ResponseEnvelope::capabilities(Vec::new(), Vec::new(), Default::default()),
                response.clone(),
                response,
            ],
        );
        let client = BrokerClient::new(
            broker.socket(),
            crate::current_uid(),
            FrameLimits::default(),
        )
        .unwrap();
        let inner = dekopon_agent::BrokerLeg::connect(client, None)
            .await
            .unwrap();
        let invoker = Arc::new(FollowInvoker::new(inner, None));
        drop(broker.request().await);
        for (script, arguments) in [
            ("follow", Vec::new()),
            ("follow --help", vec![Arg::Text("--help".to_owned())]),
        ] {
            let invoker = Arc::clone(&invoker);
            let result = tokio::task::spawn_blocking(move || {
                dekopon_shell::Interpreter::new(
                    dekopon_process::Limits::default(),
                    dekopon_test_support::shell_threads(),
                )
                .run(script, invoker.as_ref())
            })
            .await
            .unwrap();
            assert_eq!(result.exit_code, dekopon_process::ExitCode::NOT_FOUND);
            assert_eq!(result.output, expected);
            let BrokerRequest::Run { word, argv, .. } = broker.request().await.request else {
                panic!("the unresolved follow word reaches the existing run request");
            };
            assert_eq!(word, "follow");
            assert_eq!(argv, arguments);
        }
        assert!(broker.recorded().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_absent_follow_word_and_its_help_keep_command_not_found_without_a_ticket() {
        assert_unresolved_follow_refusal(
            dekopon_broker_protocol::RunOutcome::NotFound,
            "dekopon-shell: follow: command not found",
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_ungranted_follow_word_and_its_help_keep_the_broker_refusal_without_a_ticket() {
        assert_unresolved_follow_refusal(
            dekopon_broker_protocol::RunOutcome::Rendered {
                stdout: String::new(),
                stderr: "dekopon-shell: follow: nothing in follow is granted in this chat. `cap --list` shows what is.\n".to_owned(),
                status: 127,
            },
            "dekopon-shell: follow: nothing in follow is granted in this chat. `cap --list` shows what is.",
        )
        .await;
    }

    fn follow_table() -> (tempfile::TempDir, Arc<DurableStore>, Arc<FollowTable>) {
        let dir = tempfile::tempdir().unwrap();
        let store = acquire(dir.path());
        let table = Arc::new(FollowTable::restored(
            Some(Arc::clone(&store)),
            Vec::new(),
            SystemTime::now(),
        ));
        (dir, store, table)
    }

    fn acquire(dir: &std::path::Path) -> Arc<DurableStore> {
        DurableStore::acquire(
            &crate::store::DurableSettings {
                path: dir.join("state.sqlite"),
                sync: crate::store::SyncMode::Normal,
            },
            &crate::store::LegacyInputs::default(),
        )
        .expect("the store opens")
        .store
    }

    fn home() -> FollowHome {
        FollowHome::Conversation(ConversationKey::of(
            &"dev".parse().unwrap(),
            &dekopon_broker_protocol::Conversation {
                kind: ConversationKind::DirectMessage,
                container: None,
                id: "follow".to_owned(),
                thread: None,
            },
        ))
    }

    fn ticket(
        table: &Arc<FollowTable>,
        key: &str,
    ) -> Option<(Arc<FollowTable>, String, FollowHome, usize)> {
        Some((Arc::clone(table), key.to_owned(), home(), 0))
    }

    fn reloaded(
        dir: &std::path::Path,
        store: Arc<DurableStore>,
        table: Arc<FollowTable>,
        key: &str,
        now: SystemTime,
    ) -> FollowTicket {
        drop(table);
        drop(store);
        let store = acquire(dir);
        let follows = store
            .restore(now)
            .unwrap()
            .follows
            .into_iter()
            .map(|(key, row)| {
                (
                    key.map_or(FollowHome::Retained, FollowHome::Conversation),
                    row,
                )
            })
            .collect();
        FollowTable::restored(Some(store), follows, now).ticket(key, now)
    }

    fn lapse(table: &FollowTable, key: &str, now: SystemTime) {
        let marker = FollowMarker {
            at_ms: millis(now) - 2,
            until_ms: millis(now) - 1,
        };
        table
            .persist(key, &home(), Persist::Follow(marker))
            .unwrap();
        let seq = MarkerSeq(table.next_seq.fetch_add(1, Ordering::Relaxed));
        let (cancel, signal) = CancelSignal::pair();
        table.resident.lock().insert(
            key.to_owned(),
            Marked {
                marker,
                invitation: seq,
                seq,
                home: home(),
                place: None,
                writes: Arc::new(AsyncRwLock::backpressure("room.writes", ())),
                stopping: Weak::new(),
                cancel,
                signal,
            },
        );
        table.written.lock().insert(key.to_owned(), seq);
    }

    fn stored_keys(store: &DurableStore) -> Vec<String> {
        let FollowHome::Conversation(key) = home() else {
            return Vec::new();
        };
        store
            .snapshot_for_test(&key)
            .map(|snapshot| snapshot.follows.into_iter().map(|row| row.key).collect())
            .unwrap_or_default()
    }

    #[test]
    fn follow_marks_stay_from_the_reported_proposal() {
        let (_dir, _store, table) = follow_table();
        let secret = dekopon_core::SecretUseProposal::HttpBasic {
            secret: "drn:secret:api/token".parse().unwrap(),
            username: "deploy".to_owned(),
        };
        for (index, (input, secret_use, result, expected)) in [
            (
                json!({"forged":true}),
                None,
                CapabilityCallResult::Succeeded,
                false,
            ),
            (
                json!({}),
                Some(secret),
                CapabilityCallResult::Succeeded,
                false,
            ),
            (
                json!({}),
                None,
                CapabilityCallResult::Denied {
                    reason: "policy".to_owned(),
                },
                false,
            ),
            (json!({}), None, CapabilityCallResult::Succeeded, true),
        ]
        .into_iter()
        .enumerate()
        {
            let key = format!("{index:064x}");
            let invoker = FollowInvoker::new(
                RunLeg {
                    calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                    input,
                    secret_use,
                    result,
                },
                ticket(&table, &key),
            );
            assert!(matches!(
                run_word(&invoker, "another-word"),
                dekopon_shell::RunResult::Invoked { .. }
            ));
            assert_eq!(
                matches!(
                    table.ticket(&key, SystemTime::now()),
                    FollowTicket::Active { .. }
                ),
                expected
            );
        }
    }

    struct ResultLeg(CapabilityCallResult);

    impl CapabilityInvoker for ResultLeg {
        fn granted(&self) -> Vec<String> {
            vec!["dekopon-provider-follow.stay".into()]
        }
        fn invoke(
            &self,
            _proposal: CommandProposal,
            _streams: Streams,
            _tree: &TreeContext,
        ) -> CapabilityCallResult {
            self.0.clone()
        }
    }

    fn call(
        invoker: &FollowInvoker<ResultLeg>,
        capability: &str,
        input: serde_json::Value,
    ) -> CapabilityCallResult {
        let (output, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let tree = TreeContext::new(
            dekopon_process::Limits::default(),
            dekopon_process::CallBudget::new(2),
            dekopon_test_support::shell_threads(),
        );
        invoker.invoke(
            CommandProposal {
                capability: capability.into(),
                input,
                secret_use: None,
                report: None,
            },
            Streams {
                stdin: None,
                stdout: OwnedFd::from(output),
            },
            &tree,
        )
    }

    #[test]
    fn only_a_successful_same_leg_no_argument_stay_invites_and_persists() {
        let (dir, store, table) = follow_table();
        let key = "c".repeat(64);
        let denied = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Denied {
                reason: "policy".into(),
            }),
            ticket(&table, &key),
        );
        assert!(matches!(
            call(&denied, "dekopon-provider-follow.stay", json!({})),
            CapabilityCallResult::Denied { .. }
        ));
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        let success = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Succeeded),
            ticket(&table, &key),
        );
        assert!(matches!(
            call(&success, "dekopon-provider-follow.leave", json!({})),
            CapabilityCallResult::Succeeded
        ));
        assert!(matches!(
            call(
                &success,
                "dekopon-provider-follow.stay",
                json!({"coordinate": "forged"})
            ),
            CapabilityCallResult::Succeeded
        ));
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        let (capture, _guard) = crate::tests::capture_spans();
        assert!(matches!(
            call(&success, "dekopon-provider-follow.stay", json!({})),
            CapabilityCallResult::Succeeded
        ));
        let events = capture.events_where("dekopon_gatewayd", &[("audit.event", "gateway.follow")]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].field("operation"), Some("invited"));
        assert_eq!(events[0].field("route"), Some("0"));
        assert!(events[0].field("subject").is_none());
        assert!(events[0].field("conversation").is_none());
        for pending in std::mem::take(&mut *success.pending_follows().lock()) {
            pending.write();
        }
        drop((denied, success));
        assert!(matches!(
            reloaded(dir.path(), store, table, &key, SystemTime::now()),
            FollowTicket::Active { .. }
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_racing_a_banish_cannot_reinsert_its_ticket() {
        let (_dir, store, table) = follow_table();
        let key = "c".repeat(64);
        table
            .stay_and_write(&key, home(), SystemTime::now())
            .unwrap();
        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, unblock) = std::sync::mpsc::sync_channel::<()>(1);
        let held = Arc::clone(&store);
        let blocker = tokio::task::spawn_blocking(move || {
            let _lock = held.hold_for_test();
            locked.send(()).unwrap();
            unblock
                .recv_timeout(Duration::from_secs(8))
                .expect("release");
        });
        tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .unwrap()
            .unwrap();
        let writing = Arc::clone(&table);
        let writing_key = key.clone();
        let refresh = tokio::task::spawn_blocking(move || {
            writing.refresh(&writing_key, SystemTime::now(), None)
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !table.writing_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("refresh entered disk stage");
        table.suspend(&key);
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), blocker)
            .await
            .unwrap()
            .unwrap();
        // The disk lock is taken one statement before the writer check, so the banish can land
        // on either side of it: absent before, leaving after the marker write.
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(3), refresh)
                .await
                .unwrap()
                .unwrap(),
            Err(FollowError::Leaving | FollowError::Absent)
        ));
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        table.leave(&key).unwrap();
        assert!(stored_keys(&store).is_empty());
    }

    #[test]
    fn a_banished_ticket_cannot_be_reinvited_before_marker_removal() {
        let (_dir, _store, table) = follow_table();
        let now = SystemTime::now();
        let key = "c".repeat(64);
        table.stay_and_write(&key, home(), now).unwrap();
        table.suspend(&key);
        assert_eq!(table.ticket(&key, now), FollowTicket::Absent);
        assert!(matches!(
            table.stay_and_write(&key, home(), now),
            Err(FollowError::Leaving)
        ));
        table.leave(&key).unwrap();
        assert!(table.stay_and_write(&key, home(), now).is_ok());
    }

    #[test]
    fn a_stale_lapse_cannot_suspend_a_new_invitation() {
        let (_dir, _store, table) = follow_table();
        let key = "d".repeat(64);
        let now = SystemTime::now();
        lapse(&table, &key, now);
        assert_eq!(table.ticket(&key, now), FollowTicket::Lapsed);
        table.stay_and_write(&key, home(), now).unwrap();
        let renewed = table.ticket(&key, now);
        assert!(!table.suspend_lapsed(&key, now));
        assert_eq!(table.ticket(&key, now), renewed);
        assert!(matches!(renewed, FollowTicket::Active { .. }));
    }

    #[test]
    fn duplicate_restored_homes_keep_the_latest_ticket_and_reinvitation_has_a_fresh_id() {
        let now = SystemTime::now();
        let key = "a".repeat(64);
        let row = |duration| FollowRow {
            key: key.clone(),
            marker: FollowMarker {
                at_ms: millis(now),
                until_ms: millis(now) + duration,
            },
        };
        let (_dir, store, seed) = follow_table();
        let rows = vec![(home(), row(10_000)), (FollowHome::Retained, row(20_000))];
        for (home, row) in &rows {
            seed.persist(&key, home, Persist::Follow(row.marker))
                .unwrap();
        }
        let table = Arc::new(FollowTable::restored(Some(Arc::clone(&store)), rows, now));
        let FollowTicket::Active {
            invitation,
            until_ms,
        } = table.ticket(&key, now)
        else {
            panic!("latest ticket restored");
        };
        assert_eq!(until_ms, millis(now) + 20_000);
        table.leave(&key).unwrap();
        assert!(store.restore(now).unwrap().follows.is_empty());
        table.stay_and_write(&key, home(), now).unwrap();
        assert!(
            !table
                .ticket(&key, now)
                .admits(&MessageId::Follow("old".into(), invitation))
        );
    }

    #[test]
    fn leaving_a_reinvited_overflow_key_erases_both_durable_markers() {
        let (_dir, store, seed) = follow_table();
        let now = SystemTime::now();
        let key = "f".repeat(64);
        let marker = FollowMarker {
            at_ms: millis(now),
            until_ms: millis(now) + 60_000,
        };
        for home in [home(), FollowHome::Retained] {
            seed.persist(&key, &home, Persist::Follow(marker)).unwrap();
        }
        let mut rows: Vec<_> = (0..MAX_TICKETS)
            .map(|i| {
                (
                    FollowHome::Memory,
                    FollowRow {
                        key: format!("{i:064x}"),
                        marker: FollowMarker {
                            until_ms: marker.until_ms + 1,
                            ..marker
                        },
                    },
                )
            })
            .collect();
        for home in [home(), FollowHome::Retained] {
            rows.push((
                home,
                FollowRow {
                    key: key.clone(),
                    marker,
                },
            ));
        }
        let table = Arc::new(FollowTable::restored(Some(Arc::clone(&store)), rows, now));
        assert_eq!(table.ticket(&key, now), FollowTicket::Absent);
        table.leave(&format!("{:064x}", 0)).unwrap();
        table.stay_and_write(&key, home(), now).unwrap();
        table.leave(&key).unwrap();
        assert!(store.restore(now).unwrap().follows.is_empty());
    }

    #[test]
    fn a_failed_refresh_removes_the_resident_ticket() {
        let (_dir, store, table) = follow_table();
        let key = "d".repeat(64);
        let now = SystemTime::now();
        table.stay_and_write(&key, home(), now).unwrap();
        store.deny_writes_for_test(true);
        assert!(matches!(
            table.refresh(&key, now, None),
            Err(FollowError::Store)
        ));
        assert_eq!(table.ticket(&key, now), FollowTicket::Absent);
    }

    #[test]
    fn a_successful_leave_waits_for_delivery_before_expiring_its_ticket() {
        let (_dir, _store, table) = follow_table();
        let key = "a".repeat(64);
        let other = "b".repeat(64);
        table
            .stay_and_write(&key, home(), SystemTime::now())
            .unwrap();
        table
            .stay_and_write(&other, home(), SystemTime::now())
            .unwrap();
        let success = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Succeeded),
            ticket(&table, &key),
        );
        assert!(matches!(
            call(&success, "dekopon-provider-follow.leave", json!({})),
            CapabilityCallResult::Succeeded
        ));
        assert!(success.leave_request().lock().is_some());
        assert!(matches!(
            table.ticket(&key, SystemTime::now()),
            FollowTicket::Active { .. }
        ));
        table.leave(&key).unwrap();
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        assert!(matches!(
            table.ticket(&other, SystemTime::now()),
            FollowTicket::Active { .. }
        ));
        let failed = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Denied {
                reason: "policy".into(),
            }),
            ticket(&table, &other),
        );
        assert!(matches!(
            call(&failed, "dekopon-provider-follow.leave", json!({})),
            CapabilityCallResult::Denied { .. }
        ));
        assert!(!failed.leave_request().lock().is_some());
        let invalid = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Succeeded),
            ticket(&table, &other),
        );
        assert!(matches!(
            call(
                &invalid,
                "dekopon-provider-follow.leave",
                json!({"claim": "forged"})
            ),
            CapabilityCallResult::Succeeded
        ));
        assert!(!invalid.leave_request().lock().is_some());
        let unavailable = FollowInvoker::new(ResultLeg(CapabilityCallResult::Succeeded), None);
        assert!(matches!(
            call(&unavailable, "dekopon-provider-follow.stay", json!({})),
            CapabilityCallResult::Failed { .. }
        ));
    }

    #[test]
    fn a_failed_follow_write_leaves_the_ticket_absent() {
        let (_dir, store, table) = follow_table();
        let key = "d".repeat(64);
        store.deny_writes_for_test(true);
        let success = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Succeeded),
            ticket(&table, &key),
        );
        let (capture, _guard) = crate::tests::capture_spans();
        assert!(matches!(
            call(&success, "dekopon-provider-follow.stay", json!({})),
            CapabilityCallResult::Succeeded
        ));
        for pending in std::mem::take(&mut *success.pending_follows().lock()) {
            pending.write();
        }
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        let refused = capture.events_where(
            "dekopon_gatewayd",
            &[("audit.event", "gateway.follow"), ("operation", "refused")],
        );
        assert_eq!(refused.len(), 1);
    }

    #[test]
    fn an_invitation_survives_renewal_and_excludes_pending_work_after_stop_or_expiry() {
        let (_dir, _store, table) = follow_table();
        let key = "e".repeat(64);
        let now = SystemTime::now();
        let invite = |at| {
            table.stay_and_write(&key, home(), at).unwrap();
            let FollowTicket::Active { invitation, .. } = table.ticket(&key, at) else {
                panic!("invite should be active")
            };
            MessageId::Follow("message".into(), invitation)
        };
        let original = invite(now);
        table.refresh(&key, now, None).unwrap();
        assert!(table.ticket(&key, now).admits(&original));
        assert_eq!(invite(now), original);
        table.leave(&key).unwrap();
        let second = invite(now);
        assert!(!table.ticket(&key, now).admits(&original));
        let after_lapse = now + LAPSE;
        assert!(!table.ticket(&key, after_lapse).admits(&second));
        let fresh = invite(after_lapse);
        assert!(!table.ticket(&key, after_lapse).admits(&second));
        assert!(table.ticket(&key, after_lapse).admits(&fresh));
    }

    #[test]
    fn delayed_room_follow_results_cannot_change_the_replacement_invitation() {
        let (_dir, _store, table) = follow_table();
        let key = "c".repeat(64);
        let now = SystemTime::now();
        table
            .stay_and_write(&key, FollowHome::Retained, now)
            .unwrap();
        let old = table.ticket(&key, now).invitation().unwrap();
        let invoker = FollowInvoker::new(
            ResultLeg(CapabilityCallResult::Succeeded),
            Some((Arc::clone(&table), key.clone(), FollowHome::Retained, 0)),
        );
        // A reply from the provider for this explicit request is still in flight.
        let target = invoker.leave_target();
        table.leave(&key).unwrap();
        assert!(matches!(
            invoker.mark(
                target,
                "dekopon-provider-follow.stay",
                &json!({}),
                None,
                CapabilityCallResult::Succeeded
            ),
            CapabilityCallResult::Failed { .. }
        ));
        assert_eq!(table.ticket(&key, now), FollowTicket::Absent);
        table
            .stay_and_write(&key, FollowHome::Retained, now)
            .unwrap();
        let replacement = table.ticket(&key, now);
        assert_ne!(replacement.invitation(), Some(old));
        invoker.mark(
            target,
            LEAVE,
            &json!({}),
            None,
            CapabilityCallResult::Succeeded,
        );
        let Some(LeaveTarget::Invitation(Some(id))) = *invoker.leave_request().lock() else {
            panic!("leave should carry the invitation seen before the request was sent");
        };
        assert_eq!(id, old);
        assert!(table.begin_group_stop(&key, id, now).is_none());
        assert_eq!(
            table.refresh(&key, now, Some(old)),
            Err(FollowError::Absent)
        );
        let admitted = invoker.with_admission(Some(old));
        assert!(matches!(
            call(&admitted, "dekopon-provider-follow.stay", json!({})),
            CapabilityCallResult::Failed { .. }
        ));
        assert_eq!(table.ticket(&key, now), replacement);
    }

    #[test]
    fn stop_signal_survives_renewal_but_not_reinvitation() {
        let (_dir, _store, table) = follow_table();
        let key = "c".repeat(64);
        let now = SystemTime::now();
        table.stay_and_write(&key, home(), now).unwrap();
        let old = table.ticket(&key, now).invitation().unwrap();
        let signal = table.running_invitation(key.clone(), old).unwrap().signal;
        table.refresh(&key, now, None).unwrap();
        assert!(!signal.is_cancelled());
        assert!(table.suspend_invitation(&key, old));
        assert!(signal.is_cancelled());
        table.finish_group_stop(&key, old).unwrap();
        table.stay_and_write(&key, home(), now).unwrap();
        let new = table.ticket(&key, now).invitation().unwrap();
        assert_ne!(old, new);
        assert!(
            !table
                .running_invitation(key.clone(), new)
                .unwrap()
                .signal
                .is_cancelled()
        );
    }

    #[test]
    fn follow_key_is_shared_by_speakers_and_keyed_on_agent_and_conversation() {
        let key = follow_key("discord", "agent", None, "channel");
        assert_eq!(key, follow_key("discord", "agent", None, "channel"));
        assert_ne!(key, follow_key("discord", "other", None, "channel"));
        assert_ne!(key, follow_key("discord", "agent", None, "another"));
        assert_ne!(key, follow_key("discord", "agent", Some("team"), "channel"));
        assert_ne!(
            follow_key("discord", "agentteam", None, "channel"),
            follow_key("discord", "agent", Some("team"), "channel")
        );
    }

    #[test]
    fn lapsed_tickets_never_block_a_new_invite() {
        let (dir, store, table) = follow_table();
        let now = SystemTime::now();
        let lapsed: Vec<String> = (0..MAX_TICKETS)
            .map(|index| format!("{index:064x}"))
            .collect();
        for key in &lapsed {
            lapse(&table, key, now);
        }
        let fresh = "f".repeat(64);
        let pending = table.stay(&fresh, home(), now, 0, None).unwrap();
        assert!(matches!(
            table.ticket(&fresh, now),
            FollowTicket::Active { .. }
        ));
        assert!(stored_keys(&store).contains(&lapsed[0]));
        assert!(!stored_keys(&store).contains(&fresh));
        pending.write();
        assert_eq!(stored_keys(&store), vec![fresh.clone()]);
        assert!(matches!(
            reloaded(dir.path(), store, table, &fresh, now),
            FollowTicket::Active { .. }
        ));
    }

    #[test]
    fn a_lapsed_unlink_never_drops_a_rewritten_marker() {
        let (dir, store, table) = follow_table();
        let now = SystemTime::now();
        let key = "a".repeat(64);
        lapse(&table, &key, now);
        let first = table.stay(&"b".repeat(64), home(), now, 0, None).unwrap();
        let second = table.stay(&key, home(), now, 1, None).unwrap();
        second.write();
        first.write();
        assert!(matches!(
            reloaded(dir.path(), store, table, &key, now),
            FollowTicket::Active { .. }
        ));
    }

    #[test]
    fn stay_never_waits_on_disk() {
        let (dir, store, table) = follow_table();
        let now = SystemTime::now();
        let other = "d".repeat(64);
        let key = "e".repeat(64);
        table.stay_and_write(&other, home(), now).unwrap();
        let pending = std::thread::scope(|scope| {
            let (locked, ready) = std::sync::mpsc::sync_channel(1);
            let (release, unblock) = std::sync::mpsc::sync_channel::<()>(1);
            let held = &store;
            let holder = scope.spawn(move || {
                let _lock = held.hold_for_test();
                locked.send(()).unwrap();
                unblock.recv_timeout(Duration::from_secs(8)).unwrap();
            });
            ready.recv_timeout(Duration::from_secs(2)).unwrap();
            let refresh = scope.spawn(|| table.refresh(&other, now, None));
            while !table.writing_for_test() {
                std::thread::yield_now();
            }
            let (sent, stayed) = std::sync::mpsc::sync_channel(1);
            let (staying, staying_key) = (&table, &key);
            let staying = scope.spawn(move || {
                sent.send(staying.stay(staying_key, home(), now, 0, None))
                    .unwrap()
            });
            let pending = stayed.recv_timeout(Duration::from_secs(2));
            assert!(table.writing_for_test());
            release.send(()).unwrap();
            holder.join().unwrap();
            staying.join().unwrap();
            refresh.join().unwrap().unwrap();
            pending.expect("stay never waits on disk").unwrap()
        });
        assert!(!stored_keys(&store).contains(&key));
        pending.write();
        assert!(stored_keys(&store).contains(&key));
        assert!(matches!(
            reloaded(dir.path(), store, table, &key, now),
            FollowTicket::Active { .. }
        ));
    }

    #[test]
    fn a_restore_keeps_the_latest_deadlines_up_to_capacity_and_an_invite_past_it_is_refused() {
        let now = SystemTime::now();
        let follows = (0..=MAX_TICKETS)
            .map(|index| {
                (
                    home(),
                    FollowRow {
                        key: format!("{index:064x}"),
                        marker: FollowMarker {
                            at_ms: millis(now),
                            until_ms: millis(now) + 500_000 + index as u64,
                        },
                    },
                )
            })
            .collect();
        let table = Arc::new(FollowTable::restored(None, follows, now));
        assert_eq!(table.resident.lock().len(), MAX_TICKETS);
        assert_eq!(
            table.ticket(&format!("{:064x}", 0), now),
            FollowTicket::Absent
        );
        assert!(matches!(
            table.ticket(&format!("{MAX_TICKETS:064x}"), now),
            FollowTicket::Active { .. }
        ));
        assert!(matches!(
            table.stay_and_write(&"e".repeat(64), FollowHome::Memory, now),
            Err(FollowError::Full)
        ));
    }

    #[test]
    fn persisted_ticket_lapses_on_injected_clock_and_leaves_without_history() {
        let (dir, store, table) = follow_table();
        let at = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        assert_eq!(table.ticket("test", at), FollowTicket::Absent);
        let key = "a".repeat(64);
        table.stay_and_write(&key, home(), at).unwrap();
        drop(table);
        drop(store);
        let store = acquire(dir.path());
        let follows = store
            .restore(at)
            .unwrap()
            .follows
            .into_iter()
            .map(|(key, row)| {
                (
                    key.map_or(FollowHome::Retained, FollowHome::Conversation),
                    row,
                )
            })
            .collect();
        let restarted = FollowTable::restored(Some(Arc::clone(&store)), follows, at);
        assert!(matches!(
            restarted.ticket(&key, at),
            FollowTicket::Active { .. }
        ));
        assert_eq!(restarted.ticket(&key, at + LAPSE), FollowTicket::Lapsed);
        restarted.leave(&key).unwrap();
        assert_eq!(restarted.ticket(&key, at), FollowTicket::Absent);
        assert!(stored_keys(&store).is_empty());
    }
}
