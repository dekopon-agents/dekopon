use dekopon_concurrency::Mutex;
use std::{
    borrow::Cow,
    collections::HashMap,
    fmt,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use dekopon_agent::prompt::{ConversationTurn, History};
use dekopon_broker_protocol::{ContinuityPolicy, RetiredWorkspace};
use dekopon_core::{AgentId, PrincipalId, Subject};
use sha2::{Digest, Sha256, digest::Update};

use crate::{
    asset::{AssetAccess, AssetFence},
    cache_key::{self, CacheKeySecret},
    config::MemoryWindow,
    memory::{
        journal::{millis, records::Snapshot},
        project::PriorRecord,
        record::{GrantDigest, RetirementTold},
    },
    routes::BoundRoute,
};

// Older gateways remove unrecognized records from files named with a bare digest at startup.
pub(crate) const ROOM_JOURNAL_PREFIX: &str = "room-";

#[derive(
    Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize,
)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum StateOwner {
    Subject(String),
    Comment {
        subject: String,
        principal: PrincipalId,
    },
}

impl StateOwner {
    pub(crate) fn new(subject: &Subject, principal: Option<&PrincipalId>) -> Self {
        let subject = subject.canonical();
        match principal {
            Some(principal) => Self::Comment {
                subject,
                principal: principal.clone(),
            },
            None => Self::Subject(subject),
        }
    }

    pub(crate) fn drn(&self) -> &str {
        match self {
            Self::Subject(subject) | Self::Comment { subject, .. } => subject,
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Subject(subject) => subject.len(),
            Self::Comment { subject, principal } => subject.len() + principal.as_str().len(),
        }
    }

    fn absorb(&self, digest: &mut impl Update) {
        cache_key::absorb(digest, self.drn().as_bytes());
        if let Self::Comment { principal, .. } = self {
            cache_key::absorb(digest, principal.as_str().as_bytes());
        }
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
enum ConversationAudience {
    Private(StateOwner),
    Shared,
    SlackRoom,
    SlackRoomParticipant(StateOwner),
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct ConversationKey {
    space: dekopon_core::SpaceKey,
    thread: Option<String>,
    audience: ConversationAudience,
}

impl ConversationKey {
    pub(crate) fn of(
        agent: &AgentId,
        transport: &str,
        conversation: &dekopon_broker_protocol::Conversation,
        owner: Option<StateOwner>,
    ) -> Self {
        Self {
            space: dekopon_core::SpaceKey {
                agent: agent.clone(),
                transport: transport.to_owned().into(),
                workspace: conversation.container.clone().map(Into::into),
                channel: conversation.id.clone().into(),
            },
            thread: conversation.thread.clone(),
            audience: match owner {
                Some(owner) => ConversationAudience::Private(owner),
                None => ConversationAudience::Shared,
            },
        }
    }

    #[cfg(test)]
    pub fn private(agent: &AgentId, transport: &str, channel: &str, subject: &Subject) -> Self {
        Self {
            space: dekopon_core::SpaceKey {
                agent: agent.clone(),
                transport: transport.to_owned().into(),
                workspace: None,
                channel: channel.to_owned().into(),
            },
            thread: None,
            audience: ConversationAudience::Private(StateOwner::new(subject, None)),
        }
    }

    #[cfg(test)]
    pub fn shared(agent: &AgentId, transport: &str, channel: &str) -> Self {
        Self::for_space(
            dekopon_core::SpaceKey {
                agent: agent.clone(),
                transport: transport.to_owned().into(),
                workspace: None,
                channel: channel.to_owned().into(),
            },
            None,
        )
    }

    pub(crate) fn for_space(space: dekopon_core::SpaceKey, thread: Option<String>) -> Self {
        Self {
            space,
            thread,
            audience: ConversationAudience::Shared,
        }
    }

    pub(crate) fn slack_room(&self, thread: Option<&str>) -> Self {
        Self {
            space: self.space.clone(),
            thread: thread.map(str::to_owned),
            audience: ConversationAudience::SlackRoom,
        }
    }

    pub(crate) fn slack_room_participant(mut self, owner: StateOwner) -> Self {
        self.audience = ConversationAudience::SlackRoomParticipant(owner);
        self
    }

    pub(crate) fn of_speaker(&self, owner: StateOwner) -> Self {
        let audience = match &self.audience {
            ConversationAudience::Shared => ConversationAudience::Shared,
            ConversationAudience::SlackRoom => ConversationAudience::SlackRoom,
            ConversationAudience::Private(_) => ConversationAudience::Private(owner),
            ConversationAudience::SlackRoomParticipant(_) => {
                ConversationAudience::SlackRoomParticipant(owner)
            }
        };
        Self {
            space: self.space.clone(),
            thread: self.thread.clone(),
            audience,
        }
    }

    fn cache_projection(&self) -> Cow<'_, Self> {
        match &self.audience {
            ConversationAudience::SlackRoomParticipant(_) => Cow::Owned(Self {
                space: self.space.clone(),
                thread: self.thread.clone(),
                audience: ConversationAudience::SlackRoom,
            }),
            ConversationAudience::Shared
            | ConversationAudience::Private(_)
            | ConversationAudience::SlackRoom => Cow::Borrowed(self),
        }
    }

    pub(crate) fn absorb(&self, digest: &mut impl Update) {
        cache_key::absorb(digest, self.space.agent.as_str().as_bytes());
        cache_key::absorb(digest, self.space.transport.0.as_bytes());
        match &self.space.workspace {
            Some(workspace) => {
                digest.update(&[1]);
                cache_key::absorb(digest, workspace.0.as_bytes());
            }
            None => digest.update(&[0]),
        }
        cache_key::absorb(digest, self.space.channel.0.as_bytes());
        match &self.thread {
            Some(thread) => {
                digest.update(&[1]);
                cache_key::absorb(digest, thread.as_bytes());
            }
            None => digest.update(&[0]),
        }
        match &self.audience {
            ConversationAudience::Private(subject) => {
                digest.update(&[1]);
                subject.absorb(digest);
            }
            ConversationAudience::Shared => digest.update(&[0]),
            ConversationAudience::SlackRoom => digest.update(&[2]),
            ConversationAudience::SlackRoomParticipant(subject) => {
                digest.update(&[3]);
                subject.absorb(digest);
            }
        }
    }

    pub fn journal_stem(&self) -> String {
        let mut digest = Sha256::new();
        self.absorb(&mut digest);
        let stem: String = digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let prefix = match self.audience {
            ConversationAudience::SlackRoom => ROOM_JOURNAL_PREFIX,
            ConversationAudience::Private(_)
            | ConversationAudience::Shared
            | ConversationAudience::SlackRoomParticipant(_) => "",
        };
        format!("{}/{prefix}{stem}", self.space.agent.as_str())
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Window {
    Journal { prior: Vec<PriorRecord> },
    Owned(History),
}

impl Window {
    pub(crate) fn turns(&self) -> usize {
        match self {
            Self::Journal { prior } => prior.len(),
            Self::Owned(history) => history.len(),
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Journal { .. } => 0,
            Self::Owned(history) => history.bytes(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Past {
    pub since_ms: u64,
    pub told: Vec<RetirementTold>,
}

impl Past {
    pub(crate) fn recalled(snapshot: &Snapshot) -> Option<Self> {
        Some(Self {
            since_ms: snapshot
                .records
                .iter()
                .map(|head| head.header.at_ms)
                .min()?,
            told: snapshot
                .records
                .iter()
                .flat_map(|head| head.header.retirements_told.iter().cloned())
                .collect(),
        })
    }

    // A thread that began after the workspace was emptied has no history to correct.
    pub(crate) fn untold<'a>(
        &self,
        retired: &'a [RetiredWorkspace],
        grant: &GrantDigest,
    ) -> impl Iterator<Item = &'a RetiredWorkspace> {
        retired.iter().filter(move |workspace| {
            self.since_ms <= workspace.at_ms
                && !self
                    .told
                    .iter()
                    .any(|told| told.grant == *grant && told.generation == workspace.generation)
        })
    }

    fn tell(&mut self, told: Vec<RetirementTold>) {
        for told in told {
            self.told
                .retain(|old| old.grant != told.grant || old.provider != told.provider);
            self.told.push(told);
        }
    }
}

pub(crate) enum Seed {
    Journal,
    Owned,
}

pub(crate) enum Commit {
    Journal { prior: Vec<PriorRecord> },
    Owned(ConversationTurn),
}

struct Conversation {
    past: Past,
    window: Window,
    cache_key: String,
    touched: Instant,
}

struct Slot {
    generation: u64,
    asset_fence: Arc<AssetFence>,
    room: Option<ConversationKey>,
    granted: Vec<String>,
    pending: usize,
    live: Option<Conversation>,
}

struct Room {
    generation: u64,
    asset_fence: Arc<AssetFence>,
    slots: usize,
}

struct StoreState {
    next_generation: u64,
    slots: HashMap<ConversationKey, Slot>,
    rooms: HashMap<ConversationKey, Room>,
}

impl StoreState {
    fn remove_slot(&mut self, key: &ConversationKey) -> Option<Slot> {
        let slot = self.slots.remove(key)?;
        slot.asset_fence.deactivate();
        if let Some(room_key) = &slot.room
            && let Some(room) = self.rooms.get_mut(room_key)
        {
            room.slots -= 1;
            if room.slots == 0 {
                room.asset_fence.deactivate();
                self.rooms.remove(room_key);
            }
        }
        Some(slot)
    }
}

pub(crate) struct ConversationSeed<'a> {
    pub past: Option<Past>,
    pub window: Window,
    pub cache_key: String,
    pub assets: AssetAccess,
    pub lease: ConversationLease<'a>,
    pub created: bool,
}

#[cfg(test)]
impl ConversationSeed<'_> {
    pub(crate) fn history(&self) -> &History {
        match &self.window {
            Window::Owned(history) => history,
            Window::Journal { .. } => panic!("a journal-recall slot keeps no owned window"),
        }
    }
}

pub(crate) struct ConversationLease<'a> {
    store: &'a ConversationStore,
    key: ConversationKey,
    generation: u64,
    granted: Vec<String>,
    told: Vec<RetirementTold>,
    active: bool,
}

impl ConversationLease<'_> {
    pub(crate) fn telling(mut self, told: Vec<RetirementTold>) -> Self {
        self.told = told;
        self
    }

    pub fn commit(
        mut self,
        window: MemoryWindow,
        commit: Commit,
        declared_cache_key: &str,
        now: Instant,
    ) -> bool {
        let mut state = self.store.state.lock();
        self.active = false;
        if let Some(slot) = state.slots.get_mut(&self.key)
            && slot.generation == self.generation
            && slot.granted == self.granted
        {
            decrement_pending(slot);
            let conversation = slot.live.get_or_insert_with(|| Conversation {
                past: Past {
                    since_ms: millis(SystemTime::now()),
                    told: Vec::new(),
                },
                window: match commit {
                    Commit::Journal { .. } => Window::Journal { prior: Vec::new() },
                    Commit::Owned(_) => Window::Owned(History::new(window.limits)),
                },
                cache_key: declared_cache_key.to_owned(),
                touched: now,
            });
            match (commit, &mut conversation.window) {
                (Commit::Journal { prior }, Window::Journal { prior: kept }) => *kept = prior,
                (Commit::Owned(turn), Window::Owned(history)) => {
                    history.record(turn);
                }
                (Commit::Journal { prior }, kept @ Window::Owned(_)) => {
                    *kept = Window::Journal { prior };
                }
                (Commit::Owned(turn), kept @ Window::Journal { .. }) => {
                    let mut history = History::new(window.limits);
                    history.record(turn);
                    *kept = Window::Owned(history);
                }
            }
            conversation.touched = now;
            conversation.past.tell(std::mem::take(&mut self.told));
            self.store.enforce_ceiling(&mut state);
            true
        } else {
            false
        }
    }
}

impl Drop for ConversationLease<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.store.state.lock();
        let remove = state.slots.get_mut(&self.key).is_some_and(|slot| {
            if slot.generation != self.generation || slot.granted != self.granted {
                return false;
            }
            decrement_pending(slot);
            slot.pending == 0 && slot.live.is_none()
        });
        if remove {
            state.remove_slot(&self.key);
        }
        self.active = false;
    }
}

fn decrement_pending(slot: &mut Slot) {
    debug_assert!(
        slot.pending > 0,
        "every lease increments pending exactly once"
    );
    if slot.pending > 0 {
        slot.pending -= 1;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EvictionReason {
    Idle,
    Capacity,
    GrantChanged,
    RoomChanged,
    ContinuityChanged,
}

impl EvictionReason {
    const fn label(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Capacity => "capacity",
            Self::GrantChanged => "grant-changed",
            Self::RoomChanged => "room-changed",
            Self::ContinuityChanged => "continuity-changed",
        }
    }
}

pub(crate) struct ConversationStore {
    capacity: usize,
    cache_keys: CacheKeySecret,
    state: Mutex<StoreState>,
}

impl ConversationStore {
    #[cfg(test)]
    pub fn new(capacity: usize) -> Self {
        Self::with_cache_keys(capacity, CacheKeySecret::from_bytes([7; 32]))
    }

    pub fn with_cache_keys(capacity: usize, cache_keys: CacheKeySecret) -> Self {
        Self {
            capacity,
            cache_keys,
            state: Mutex::new(
                "conversation.state",
                StoreState {
                    next_generation: 1,
                    slots: HashMap::new(),
                    rooms: HashMap::new(),
                },
            ),
        }
    }

    pub(crate) fn route_cache_key(&self, route: &BoundRoute) -> String {
        self.cache_keys
            .for_route(&route.agent, &route.transport, route.route_index)
    }

    #[cfg(test)]
    pub fn begin(
        &self,
        key: &ConversationKey,
        granted: &[String],
        window: MemoryWindow,
        seed: Seed,
        now: Instant,
    ) -> ConversationSeed<'_> {
        self.begin_in(
            key,
            None,
            granted,
            ContinuityPolicy::Paranoid,
            window,
            seed,
            now,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a room participant names its own slot and its room beside the window inputs"
    )]
    pub fn begin_in(
        &self,
        key: &ConversationKey,
        room: Option<&ConversationKey>,
        granted: &[String],
        continuity: ContinuityPolicy,
        window: MemoryWindow,
        seed: Seed,
        now: Instant,
    ) -> ConversationSeed<'_> {
        let mut state = self.state.lock();
        let stale = state.slots.get(key).and_then(|slot| {
            if slot
                .live
                .as_ref()
                .is_some_and(|conversation| expired(conversation, window.idle_timeout, now))
            {
                Some(EvictionReason::Idle)
            } else if slot.granted != granted {
                Some(EvictionReason::GrantChanged)
            } else if slot.room.as_ref() != room {
                Some(EvictionReason::RoomChanged)
            } else if room.is_none() && slot.asset_fence.continuity() != continuity {
                Some(EvictionReason::ContinuityChanged)
            } else {
                None
            }
        });

        if let Some(reason) = stale
            && let Some(slot) = state.remove_slot(key)
            && slot.live.is_some()
        {
            evicted(reason);
        }

        let empty = match seed {
            Seed::Journal => Window::Journal { prior: Vec::new() },
            Seed::Owned => Window::Owned(History::new(window.limits)),
        };
        let created = !state.slots.contains_key(key);
        let StoreState {
            next_generation,
            slots,
            rooms,
        } = &mut *state;
        let shared = room.map(|key| {
            let room = rooms.entry(key.clone()).or_insert_with(|| Room {
                generation: allocate_generation(next_generation),
                asset_fence: Arc::new(AssetFence::room()),
                slots: 0,
            });
            if created {
                room.slots += 1;
            }
            (key, room)
        });
        let slot = slots.entry(key.clone()).or_insert_with(|| Slot {
            generation: allocate_generation(next_generation),
            asset_fence: Arc::new(
                AssetFence::new()
                    .with_grant(GrantDigest::of(granted).hex())
                    .with_continuity(continuity),
            ),
            room: room.cloned(),
            granted: granted.to_vec(),
            pending: 0,
            live: None,
        });
        let cache_key = self.cache_keys.for_conversation(&key.cache_projection());
        slot.pending += 1;
        let (window_seed, cache_key) = slot.live.as_ref().map_or_else(
            || (empty, cache_key.clone()),
            |conversation| (conversation.window.clone(), conversation.cache_key.clone()),
        );
        let assets = match shared {
            Some((room_key, room)) => AssetAccess::room(
                room_key.clone(),
                room.generation,
                Arc::clone(&room.asset_fence),
                Arc::clone(&slot.asset_fence),
            ),
            None => {
                AssetAccess::persistent(key.clone(), slot.generation, Arc::clone(&slot.asset_fence))
            }
        };
        ConversationSeed {
            past: slot
                .live
                .as_ref()
                .map(|conversation| conversation.past.clone()),
            created,
            window: window_seed,
            cache_key,
            assets,
            lease: ConversationLease {
                store: self,
                key: key.clone(),
                generation: slot.generation,
                granted: granted.to_vec(),
                told: Vec::new(),
                active: true,
            },
        }
    }

    pub fn remove(&self, key: &ConversationKey, reason: EvictionReason) -> bool {
        let mut state = self.state.lock();
        let had_history = state
            .remove_slot(key)
            .is_some_and(|slot| slot.live.is_some());
        drop(state);
        if had_history {
            evicted(reason);
        }
        had_history
    }

    #[cfg(test)]
    pub fn tracked(&self) -> usize {
        self.state
            .lock()
            .slots
            .values()
            .filter(|slot| slot.live.is_some())
            .count()
    }

    fn enforce_ceiling(&self, state: &mut StoreState) {
        while state
            .slots
            .values()
            .filter(|slot| slot.live.is_some())
            .count()
            > self.capacity
        {
            let Some(oldest) = state
                .slots
                .iter()
                .filter_map(|(key, slot)| {
                    slot.live
                        .as_ref()
                        .map(|conversation| (key, conversation.touched))
                })
                .min_by_key(|(_, touched)| *touched)
                .map(|(key, _)| key.clone())
            else {
                return;
            };
            state.remove_slot(&oldest);
            evicted(EvictionReason::Capacity);
        }
    }
}

#[expect(
    clippy::expect_used,
    reason = "this process-local counter would take 584 years even at a billion new slots per second"
)]
fn allocate_generation(next_generation: &mut u64) -> u64 {
    let generation = *next_generation;
    *next_generation = next_generation
        .checked_add(1)
        .expect("conversation generation space exhausted");
    generation
}

impl fmt::Debug for ConversationStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        let conversations = state
            .slots
            .values()
            .filter_map(|slot| slot.live.as_ref())
            .collect::<Vec<_>>();
        let turns = conversations
            .iter()
            .map(|conversation| conversation.window.turns())
            .sum::<usize>();
        let bytes = conversations
            .iter()
            .map(|conversation| conversation.window.bytes())
            .sum::<usize>();
        formatter
            .debug_struct("ConversationStore")
            .field("capacity", &self.capacity)
            .field("conversations", &conversations.len())
            .field("turns", &turns)
            .field("bytes", &bytes)
            .finish()
    }
}

fn expired(entry: &Conversation, idle_timeout: Duration, now: Instant) -> bool {
    now.saturating_duration_since(entry.touched) >= idle_timeout
}

fn evicted(reason: EvictionReason) {
    tracing::info!(
        event = "gateway_conversation_evicted",
        reason = reason.label(),
        "gateway.conversation.evicted"
    );
}

#[cfg(test)]
mod space_tests {
    use super::*;

    #[test]
    fn colliding_joined_coordinates_have_distinct_memory_and_cache_keys() {
        use dekopon_broker_protocol::{Conversation, ConversationKind};
        let agent = "reviewer".parse().unwrap();
        let secret = CacheKeySecret::from_bytes([7; 32]);
        let coordinates =
            |workspace: Option<&str>, channel: &str, thread: Option<&str>| Conversation {
                kind: ConversationKind::Thread,
                container: workspace.map(str::to_owned),
                id: channel.to_owned(),
                thread: thread.map(str::to_owned),
            };
        let first = coordinates(Some("workspace"), "a:b", Some("c"));
        let second = coordinates(Some("workspace"), "a", Some("b:c"));
        assert_eq!(first.key(), second.key());
        let keys = [
            ConversationKey::of(&agent, "slack", &first, None),
            ConversationKey::of(&agent, "slack", &second, None),
            ConversationKey::of(&agent, "slack", &coordinates(None, "a:b", Some("c")), None),
            ConversationKey::of(
                &agent,
                "slack",
                &coordinates(Some(""), "a:b", Some("c")),
                None,
            ),
            ConversationKey::of(
                &agent,
                "slack",
                &coordinates(Some("workspace"), "a:b", None),
                None,
            ),
        ];
        for (index, key) in keys.iter().enumerate() {
            for other in &keys[index + 1..] {
                assert_ne!(key.journal_stem(), other.journal_stem());
                assert_ne!(secret.for_conversation(key), secret.for_conversation(other));
            }
        }
    }

    #[test]
    fn every_room_participant_in_a_thread_sends_the_rooms_cache_key() {
        use crate::config::{MemoryLevel, MemoryWindow};
        use dekopon_core::Subject;
        let agent: dekopon_core::AgentId = "reviewer".parse().unwrap();
        let secret = CacheKeySecret::from_bytes([7; 32]);
        let store = ConversationStore::with_cache_keys(8, secret.clone());
        let window = MemoryWindow {
            level: MemoryLevel::Thread,
            idle_timeout: Duration::from_secs(900),
            limits: dekopon_agent::prompt::HistoryLimits {
                max_turns: 12,
                max_bytes: 64 * 1024,
            },
            forget_after: Duration::from_secs(3600),
        };
        let now = Instant::now();
        let space = dekopon_core::SpaceKey {
            agent: agent.clone(),
            transport: "slack".to_owned().into(),
            workspace: Some("t1".to_owned().into()),
            channel: "g1".to_owned().into(),
        };
        let thread = |name: &str| ConversationKey::for_space(space.clone(), Some(name.to_owned()));
        let user = |id: &str| Subject::slack_user("t1", id).unwrap();
        let begin = |key: &ConversationKey| store.begin(key, &[], window, Seed::Journal, now);
        let room = |name: &str| secret.for_conversation(&thread(name).slack_room(Some(name)));
        let first = thread("one");
        let participant = |base: &ConversationKey, name: &str, id: &str| {
            base.slack_room(Some(name))
                .slack_room_participant(StateOwner::new(&user(id), None))
        };
        let u1 = begin(&participant(&first, "one", "u1"));
        let u2 = begin(&participant(&first, "one", "u2"));
        assert_eq!(u1.cache_key, room("one"));
        assert_eq!(u2.cache_key, room("one"));
        assert_ne!(u1.lease.generation, u2.lease.generation);
        let u1_again = begin(&participant(&first, "one", "u1"));
        assert_eq!(u1_again.lease.generation, u1.lease.generation);
        let other = begin(&participant(&thread("two"), "two", "u1"));
        assert_eq!(other.cache_key, room("two"));
        assert_ne!(other.cache_key, u1.cache_key);
        let shared = begin(&first);
        assert_eq!(shared.cache_key, secret.for_conversation(&first));
        assert_ne!(shared.cache_key, u1.cache_key);
        let private = ConversationKey {
            audience: ConversationAudience::Private(StateOwner::new(&user("u1"), None)),
            ..first.clone()
        };
        let private_seed = begin(&private);
        assert_eq!(private_seed.cache_key, secret.for_conversation(&private));
        assert_ne!(private_seed.cache_key, u1.cache_key);
    }

    #[test]
    fn space_replay_stem_is_frozen_and_threads_remain_separate() {
        let space = dekopon_core::SpaceKey {
            agent: "reviewer".parse().expect("agent"),
            transport: "team-slack".to_owned().into(),
            workspace: Some("t1".to_owned().into()),
            channel: "c1".to_owned().into(),
        };
        let first = ConversationKey::for_space(space.clone(), Some("thread-1".to_owned()));
        assert_eq!(
            first.journal_stem(),
            "reviewer/5f6ae83559748e2d54cdf794bd028ae8e3338f30f3f0f6623ff9bd193105a2fe"
        );
        assert_ne!(
            first.journal_stem(),
            ConversationKey::for_space(space.clone(), Some("thread-2".to_owned())).journal_stem()
        );
        assert_ne!(
            first.journal_stem(),
            ConversationKey::for_space(space, None).journal_stem()
        );
    }
}
