mod storage;
pub(crate) use storage::{ChatFile, Publication, Retention, TurnInventory};
use storage::{RefetchOutcome, StoreFailure};

use dekopon_concurrency::{AsyncMutex, Backpressure, Deadline, Mutex, Semaphore};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fmt,
    io::Read,
    os::{fd::OwnedFd, unix::fs::FileExt},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use tracing::{Instrument, instrument::WithSubscriber};

use dekopon_agent::arrival::UndeliveredFiles;
pub(crate) use dekopon_agent::attachment::TextReader;
use dekopon_agent::attachment::{AssetLines, GeneratedImage};
use dekopon_agent::{
    attachment::{ChatAssetRefusal, ChatAssetSource, ResolveFuture, ResolvedInput},
    prompt::{
        ASSET_TOOL_NAME, AssetSource, AudioAsset, FetchedAsset, LISTEN_TOOL_NAME,
        model_asset_limit_note,
    },
};
use dekopon_broker_protocol::{
    AssetEncoding, AssetRow, ContinuityPolicy, Derivation, DerivedAsset, NewAsset,
};
use dekopon_concurrency::{OffloadTrace, offload};
use dekopon_core::asset::AssetKind;
use dekopon_model::asset::{BlobError, BlobReference, BlobSource, DiskBlob};
use dekopon_model::model::AudioFormat;
use dekopon_process::CancelSignal;
use serde::{Deserialize, Serialize};
use tokio::{
    runtime::Handle,
    sync::watch,
    task::{AbortHandle, JoinSet},
};

use crate::{
    conversation::ConversationKey,
    transport::{AssetFetcher, MediaRefusal, deadline::within, limits::shared::byte_limit},
};

pub(crate) const VOICE_NOTE_NAME: &str = "voice note";
pub(crate) const UNNAMED_FILE: &str = "attachment";

const GIF_MIME: &str = "image/gif";

pub(crate) fn platform_mime(mime: &str) -> String {
    mime.split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct AssetRef {
    pub id: u64,
    pub name: String,
    pub mime: String,
    pub size: Option<u64>,
    pub source: Option<AssetSourceRef>,
    pub arrived: SystemTime,
    encoding: AssetEncoding,
    decoded_size: Option<u64>,
    sent: bool,
}

impl fmt::Debug for AssetRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AssetRef")
            .field("id", &self.id)
            .field("mime", &self.mime)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum AssetSourceRef {
    Fauxlack {
        server: String,
        file: String,
    },
    Generated {
        capability: String,
        invocation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        derivation: Option<Derived>,
    },
    Slack {
        file_id: String,
        url: String,
    },
    Discord {
        attachment_id: String,
        channel_id: String,
        message_id: String,
        url: String,
    },
    WhatsApp {
        media_id: String,
        mime: String,
    },
    Telegram {
        file_id: String,
    },
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Derived {
    #[serde(deserialize_with = "StoredDerivation::deserialize")]
    derivation: Derivation,
    source_sha256: String,
}

#[derive(Deserialize)]
#[serde(remote = "Derivation", rename_all = "camelCase")]
struct StoredDerivation {
    source: u64,
    key: String,
    stdout: String,
}

impl AssetSourceRef {
    fn refill(&self) -> storage::Refill {
        storage::Refill::of(self)
    }
}

impl fmt::Debug for AssetSourceRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fauxlack { server, file } => formatter
                .debug_struct("Fauxlack")
                .field("server", server)
                .field("file", file)
                .finish(),
            Self::Generated { .. } => formatter.write_str("Generated"),
            Self::Slack { file_id, .. } => formatter
                .debug_struct("Slack")
                .field("file_id", file_id)
                .finish_non_exhaustive(),
            Self::Discord { attachment_id, .. } => formatter
                .debug_struct("Discord")
                .field("attachment_id", attachment_id)
                .finish_non_exhaustive(),
            Self::WhatsApp { media_id, .. } => formatter
                .debug_struct("WhatsApp")
                .field("media_id", media_id)
                .finish_non_exhaustive(),
            Self::Telegram { file_id } => formatter
                .debug_struct("Telegram")
                .field("file_id", file_id)
                .finish(),
        }
    }
}

pub(crate) struct AssetFence {
    gate: Mutex<()>,
    active: AtomicBool,
    next_asset_id: AtomicU64,
    grant: Arc<String>,
    continuity: ContinuityPolicy,
}

pub(crate) const FIRST_ROOM_ASSET_ID: u64 = 1001;

impl AssetFence {
    pub fn new() -> Self {
        Self {
            gate: Mutex::new("asset.gate", ()),
            active: AtomicBool::new(true),
            next_asset_id: AtomicU64::new(1),
            grant: Arc::new(String::new()),
            continuity: ContinuityPolicy::Paranoid,
        }
    }

    pub(crate) fn room() -> Self {
        Self {
            next_asset_id: AtomicU64::new(FIRST_ROOM_ASSET_ID),
            ..Self::new()
        }
    }

    pub(crate) fn with_grant(mut self, grant: String) -> Self {
        self.grant = Arc::new(grant);
        self
    }

    pub(crate) fn with_continuity(mut self, continuity: ContinuityPolicy) -> Self {
        self.continuity = continuity;
        self
    }

    pub(crate) const fn continuity(&self) -> ContinuityPolicy {
        self.continuity
    }

    pub fn deactivate(&self) {
        let _gate = self.gate.lock();
        self.active.store(false, Ordering::Release);
    }

    fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct AssetStateKey {
    conversation: ConversationKey,
    generation: Option<u64>,
    grant: Arc<String>,
    continuity: ContinuityPolicy,
}

#[derive(Clone)]
pub(crate) struct AssetAccess {
    key: AssetStateKey,
    fence: Option<Arc<AssetFence>>,
    participant: Option<Arc<AssetFence>>,
}

impl AssetAccess {
    pub fn one_shot(conversation: ConversationKey, grant: String) -> Self {
        Self {
            key: AssetStateKey {
                conversation,
                generation: None,
                grant: Arc::new(grant),
                continuity: ContinuityPolicy::Paranoid,
            },
            fence: None,
            participant: None,
        }
    }

    pub fn persistent(
        conversation: ConversationKey,
        generation: u64,
        fence: Arc<AssetFence>,
    ) -> Self {
        Self {
            key: AssetStateKey {
                conversation,
                generation: Some(generation),
                grant: Arc::clone(&fence.grant),
                continuity: fence.continuity,
            },
            fence: Some(fence),
            participant: None,
        }
    }

    pub fn room(
        room: ConversationKey,
        generation: u64,
        fence: Arc<AssetFence>,
        participant: Arc<AssetFence>,
    ) -> Self {
        Self {
            participant: Some(participant),
            ..Self::persistent(room, generation, fence)
        }
    }

    pub(crate) fn shares_history_with(&self, other: &Self) -> bool {
        let fences = |access: &Self| {
            [&access.fence, &access.participant].map(|fence| fence.as_ref().map(Arc::as_ptr))
        };
        self.fence.is_some() && fences(self) == fences(other)
    }

    pub fn next_asset_id(&self) -> u64 {
        self.fence
            .as_ref()
            .map_or(1, |fence| fence.next_asset_id.load(Ordering::Acquire))
    }

    pub(crate) fn advance_asset_id(&self, next_id: u64) {
        if let Some(fence) = &self.fence {
            fence.next_asset_id.fetch_max(next_id, Ordering::AcqRel);
        }
    }

    fn with_active<T>(&self, operation: impl FnOnce(&AssetStateKey) -> T) -> Option<T> {
        let Some(participant) = self.participant.as_ref() else {
            return self.with_entry(operation);
        };
        let _gate = participant.gate.lock();
        participant
            .is_active()
            .then(|| self.with_entry(operation))
            .flatten()
    }

    fn with_entry<T>(&self, operation: impl FnOnce(&AssetStateKey) -> T) -> Option<T> {
        let Some(fence) = self.fence.as_ref() else {
            return Some(operation(&self.key));
        };
        let _gate = fence.gate.lock();
        fence.is_active().then(|| operation(&self.key))
    }

    fn is_active(&self) -> bool {
        self.with_active(|_| ()).is_some()
    }

    fn weak_fence(&self) -> Option<Weak<AssetFence>> {
        self.fence.as_ref().map(Arc::downgrade)
    }

    fn allocate_id(&self, next_one_shot_id: &AtomicU64) -> Result<u64, BlobError> {
        let next = self
            .fence
            .as_ref()
            .map_or(next_one_shot_id, |fence| &fence.next_asset_id);
        next.try_update(Ordering::AcqRel, Ordering::Acquire, |id| id.checked_add(1))
            .map_err(|id| {
                dekopon_core::error_event!(event: "gateway_asset_id_exhausted", class: "capacity", asset.id = id);
                BlobError::Capacity
            })
    }
}

pub(crate) struct AssetStore {
    one_shot_idle: Duration,
    entries: Mutex<HashMap<AssetStateKey, ConversationAssets>>,
    retention: Arc<Mutex<Retention>>,
    downloads: Downloads,
    next_one_shot_id: AtomicU64,
}

struct ConversationAssets {
    assets: Vec<Row>,
    derivation_locks: HashMap<String, Weak<AsyncMutex<(), Deadline>>>,
    touched: Instant,
    fence: Option<Weak<AssetFence>>,
    undelivered: UndeliveredFiles,
}

impl ConversationAssets {
    fn new(fence: Option<Weak<AssetFence>>, now: Instant) -> Self {
        Self {
            assets: Vec::new(),
            derivation_locks: HashMap::new(),
            touched: now,
            fence,
            undelivered: UndeliveredFiles::default(),
        }
    }
}

struct Row {
    asset: AssetRef,
    state: Attachment,
}

impl Row {
    fn unavailable_media(&self) -> bool {
        match self.state {
            Attachment::Resident(_) => false,
            Attachment::Registered
            | Attachment::Downloading(_)
            | Attachment::NotStored(_)
            | Attachment::Evicted
            | Attachment::PlatformGone => {
                self.asset.source.as_ref().map(AssetSourceRef::refill)
                    == Some(storage::Refill::None)
                    && self.asset.mime.split_once('/').is_some_and(|(kind, _)| {
                        kind.eq_ignore_ascii_case("image") || kind.eq_ignore_ascii_case("audio")
                    })
            }
        }
    }
}

enum Attachment {
    Registered,
    Downloading(Downloading),
    Resident(String),
    NotStored(StoreFailure),
    Evicted,
    PlatformGone,
}

struct Downloading {
    retry: Retry,
    attempt: u64,
    task: AbortHandle,
    interests: usize,
    progress: watch::Receiver<Progress>,
}

type Fetched = Result<DiskBlob, AssetFailure>;
type Completion = Result<(), AssetFailure>;

#[derive(Clone, Copy, Default)]
struct Progress {
    started: Option<tokio::time::Instant>,
    completion: Option<Completion>,
}

const MAX_CONCURRENT_DOWNLOADS: usize = 2;

struct Downloads {
    permits: Arc<Semaphore<Backpressure>>,
    tasks: Mutex<JoinSet<()>>,
    attempts: AtomicU64,
}

impl Downloads {
    fn spawn(
        &self,
        task: impl Future<Output = ()> + Send + 'static,
        runtime: &Handle,
    ) -> AbortHandle {
        let mut tasks = self.tasks.lock();
        while let Some(finished) = tasks.try_join_next() {
            if let Err(error) = finished
                && error.is_panic()
            {
                dekopon_core::error_event!(
                    event: "gateway_asset_download_failed",
                    class: dekopon_core::TaskOutcome::from_join_error(error).category()
                );
            }
        }
        tasks.spawn_on(
            task.instrument(tracing::Span::current())
                .with_current_subscriber(),
            runtime,
        )
    }
}

fn row_mut<'a>(
    entries: &'a mut HashMap<AssetStateKey, ConversationAssets>,
    key: &AssetStateKey,
    id: u64,
) -> Option<&'a mut Row> {
    entries
        .get_mut(key)?
        .assets
        .iter_mut()
        .find(|row| row.asset.id == id)
}

impl AssetStore {
    #[cfg(test)]
    pub fn new(conversations: usize, one_shot_idle: Duration) -> Self {
        Self::with_retention(
            conversations,
            one_shot_idle,
            crate::config::DEFAULT_ASSET_RETENTION_BYTES,
        )
    }

    pub fn with_retention(_conversations: usize, one_shot_idle: Duration, budget: usize) -> Self {
        Self {
            one_shot_idle,
            entries: Mutex::new("asset.entries", HashMap::new()),
            retention: Arc::new(Mutex::new("asset.retention", Retention::new(budget))),
            downloads: Downloads {
                permits: Arc::new(Semaphore::backpressure(
                    "asset.downloads",
                    MAX_CONCURRENT_DOWNLOADS,
                )),
                tasks: Mutex::new("asset.downloads", JoinSet::new()),
                attempts: AtomicU64::new(1),
            },
            next_one_shot_id: AtomicU64::new(1),
        }
    }

    pub(crate) fn with_storage(mut self, path: &std::path::Path) -> Result<Self, BlobError> {
        let budget = self.retention.lock().budget;
        self.retention = Arc::new(Mutex::new(
            "asset.retention",
            Retention::open(path, budget)?,
        ));
        Ok(self)
    }

    pub(crate) fn attach_journal(
        &self,
        journal: &crate::memory::journal::Journal,
    ) -> Result<(), crate::memory::journal::JournalError> {
        journal.attach_assets(&self.retention)
    }

    pub(crate) fn publication(&self, access: &AssetAccess) -> Option<Publication> {
        Publication::new(&self.retention, access)
    }

    pub(crate) async fn finish_publications(&self) {
        if !self.retention.lock().has_finished_publications() {
            return;
        }
        let retention = Arc::clone(&self.retention);
        match offload(move || retention.lock().finish_publications()).await {
            Ok(Ok(())) => (),
            Ok(Err(error)) => dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.category(),
                error: &error
            ),
            Err(error) => dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            ),
        }
    }

    pub(crate) fn report_startup(&self) -> Result<(), BlobError> {
        self.retention.lock().report_startup()
    }

    pub async fn shutdown(&self) {
        let mut tasks = std::mem::take(&mut *self.downloads.tasks.lock());
        tasks.shutdown().await;
        self.finish_publications().await;
    }

    #[cfg(test)]
    pub fn assets_for(
        &self,
        conversation: &ConversationKey,
        arriving: Vec<PendingAsset>,
        now: Instant,
    ) -> Registered {
        self.assets_for_access(
            &AssetAccess::one_shot(conversation.clone(), String::new()),
            arriving,
            now,
        )
    }

    fn refresh_states(
        entries: &mut HashMap<AssetStateKey, ConversationAssets>,
        retention: &mut Retention,
    ) {
        for (key, entry) in entries.iter_mut() {
            for row in &mut entry.assets {
                match &row.state {
                    Attachment::Resident(digest) => {
                        if !retention.is_bound(key, &row.asset, digest) {
                            row.state = Attachment::Evicted;
                            retention.tombstone((key.clone(), row.asset.id));
                        }
                    }
                    Attachment::Evicted => match retention.lookup(key, &mut row.asset) {
                        state @ Attachment::Resident(_) => row.state = state,
                        Attachment::Registered
                        | Attachment::Downloading(_)
                        | Attachment::Evicted
                        | Attachment::NotStored(_)
                        | Attachment::PlatformGone => (),
                    },
                    Attachment::Registered
                    | Attachment::Downloading(_)
                    | Attachment::NotStored(_)
                    | Attachment::PlatformGone => (),
                }
            }
        }
    }

    pub fn assets_for_access(
        &self,
        access: &AssetAccess,
        arriving: Vec<PendingAsset>,
        now: Instant,
    ) -> Registered {
        self.register_assets(access, arriving, now, Listing::Conversation)
    }

    pub(crate) fn register_assets(
        &self,
        access: &AssetAccess,
        arriving: Vec<PendingAsset>,
        now: Instant,
        listing: Listing,
    ) -> Registered {
        access
            .with_active(|state_key| {
                let mut entries = self.entries.lock();
                let mut retention = self.retention.lock();
                Self::expire(&mut entries, &mut retention, self.one_shot_idle, now);
                Self::refresh_states(&mut entries, &mut retention);
                let mut arrived = Vec::with_capacity(arriving.len());
                if !arriving.is_empty() {
                    let entry = entries
                        .entry(state_key.clone())
                        .or_insert_with(|| ConversationAssets::new(access.weak_fence(), now));
                    entry.touched = now;
                    for pending in arriving {
                        let Ok(id) = access.allocate_id(&self.next_one_shot_id) else {
                            break;
                        };
                        let asset = pending.registered(id, SystemTime::now());
                        arrived.push(asset.id);
                        let state = Attachment::Registered;
                        entry.assets.push(Row { asset, state });
                    }
                }

                let mut unavailable = HashSet::new();
                let inventory = entries.get_mut(state_key).map_or_else(Vec::new, |entry| {
                    entry.touched = now;
                    let start = match listing {
                        Listing::Arrivals => entry.assets.len() - arrived.len(),
                        Listing::Conversation => 0,
                    };
                    entry.assets[start..]
                        .iter()
                        .map(|row| {
                            if row.unavailable_media() {
                                unavailable.insert(row.asset.id);
                            }
                            row.asset.clone()
                        })
                        .collect()
                });
                Registered {
                    inventory,
                    arrived,
                    unavailable,
                }
            })
            .unwrap_or_else(Registered::empty)
    }

    pub fn restore(
        &self,
        access: &AssetAccess,
        mut recalled: Vec<AssetRef>,
        next_id: u64,
        now: Instant,
    ) {
        access.with_active(|state_key| {
            let mut entries = self.entries.lock();
            let mut retention = self.retention.lock();
            access.advance_asset_id(retention.recover_inventory(
                &state_key.conversation.journal_stem(),
                &mut recalled,
                next_id,
            ));
            if recalled.is_empty() {
                return;
            }
            Self::expire(&mut entries, &mut retention, self.one_shot_idle, now);
            Self::refresh_states(&mut entries, &mut retention);
            // A new participant can join a room whose live inventory supersedes the journal.
            let std::collections::hash_map::Entry::Vacant(slot) = entries.entry(state_key.clone())
            else {
                return;
            };
            let entry = slot.insert(ConversationAssets::new(access.weak_fence(), now));
            entry.assets.extend(recalled.into_iter().map(|mut asset| {
                let state = retention.lookup(state_key, &mut asset);
                Row { asset, state }
            }));
            entry.assets.sort_by_key(|row| row.asset.id);
        });
    }

    pub(crate) fn recover_inventory(
        &self,
        stem: &str,
        inventory: &mut Vec<AssetRef>,
        next_id: u64,
    ) -> u64 {
        self.retention
            .lock()
            .recover_inventory(stem, inventory, next_id)
    }

    pub fn inventory(&self, access: &AssetAccess) -> Vec<AssetRef> {
        self.get_inventory(access)
    }

    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retention.lock().bytes
    }

    #[cfg(test)]
    pub fn get(&self, conversation: &ConversationKey, id: u64, now: Instant) -> Option<AssetRef> {
        self.get_access(
            &AssetAccess::one_shot(conversation.clone(), String::new()),
            id,
            now,
        )
    }

    pub fn get_access(&self, access: &AssetAccess, id: u64, now: Instant) -> Option<AssetRef> {
        access
            .with_active(|state_key| {
                let mut entries = self.entries.lock();
                Self::expire(
                    &mut entries,
                    &mut self.retention.lock(),
                    self.one_shot_idle,
                    now,
                );
                let entry = entries.get_mut(state_key)?;
                entry.touched = now;
                entry
                    .assets
                    .iter()
                    .find(|row| row.asset.id == id)
                    .map(|row| row.asset.clone())
            })
            .flatten()
    }

    fn expire(
        entries: &mut HashMap<AssetStateKey, ConversationAssets>,
        retention: &mut Retention,
        one_shot_idle: Duration,
        now: Instant,
    ) {
        let expired = entries.extract_if(|_, entry| match &entry.fence {
            Some(fence) => !fence.upgrade().is_some_and(|fence| fence.is_active()),
            None => now.saturating_duration_since(entry.touched) >= one_shot_idle,
        });
        for (key, entry) in expired {
            retention.release_all(&key, entry.assets);
        }
    }
}

impl fmt::Debug for AssetStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let entries = self.entries.lock();
        formatter
            .debug_struct("AssetStore")
            .field("conversations", &entries.len())
            .field(
                "assets",
                &entries
                    .values()
                    .map(|entry| entry.assets.len())
                    .sum::<usize>(),
            )
            .finish()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PendingAsset {
    pub name: String,
    pub mime: String,
    pub size: Option<u64>,
    pub source: Option<AssetSourceRef>,
}

impl PendingAsset {
    pub(crate) fn registered(self, id: u64, arrived: SystemTime) -> AssetRef {
        AssetRef {
            id,
            name: self.name,
            mime: self.mime,
            size: self.size,
            source: self.source,
            arrived,
            encoding: AssetEncoding::Identity,
            decoded_size: None,
            sent: false,
        }
    }
}

// Mirrors operations::cat and media_type in the dekopon-provider-asset release that adds SVG
// source reads; the gateway sees only the grant, so an older provider still refuses SVG.
fn cat_reads(content_type: &str) -> bool {
    if content_type.len() > 255
        || !content_type.is_ascii()
        || content_type.bytes().any(|byte| byte.is_ascii_control())
        || content_type.contains('*')
    {
        return false;
    }
    let Ok(parsed) = content_type.parse::<mime::Mime>() else {
        return false;
    };
    parsed.type_() == mime::TEXT
        || (parsed.type_() == mime::APPLICATION
            && (matches!(
                parsed.subtype().as_str(),
                "json" | "xml" | "javascript" | "x-www-form-urlencoded"
            ) || parsed
                .suffix()
                .is_some_and(|suffix| matches!(suffix.as_str(), "json" | "xml"))))
        || (parsed.type_() == mime::IMAGE
            && parsed.subtype() == mime::SVG
            && parsed.suffix() == Some(mime::XML))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AudioFormats(u8);

impl AudioFormats {
    pub(crate) const NONE: Self = Self(0);
    pub(crate) const ALL: Self = Self(u8::MAX);

    const fn bit(format: AudioFormat) -> u8 {
        1 << format as u8
    }

    pub(crate) const fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    fn contains(self, format: AudioFormat) -> bool {
        self.0 & Self::bit(format) != 0
    }

    fn iter(self) -> impl Iterator<Item = AudioFormat> {
        AudioFormat::ALL
            .into_iter()
            .filter(move |format| self.contains(*format))
    }
}

impl FromIterator<AudioFormat> for AudioFormats {
    fn from_iter<I: IntoIterator<Item = AudioFormat>>(formats: I) -> Self {
        Self(
            formats
                .into_iter()
                .fold(0, |bits, format| bits | Self::bit(format)),
        )
    }
}

impl std::fmt::Display for AudioFormats {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, format) in self.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "{format}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct NativeInputs {
    pub images: bool,
    pub documents: bool,
    pub audio: AudioFormats,
    pub listener: AudioFormats,
}

impl NativeInputs {
    pub(crate) const ALL: Self = Self {
        images: true,
        documents: true,
        audio: AudioFormats::NONE,
        listener: AudioFormats::NONE,
    };

    pub(crate) fn accepts(self, kind: AssetKind) -> bool {
        self.check(kind).is_ok()
    }

    fn check(self, kind: AssetKind) -> Result<(), Unreadable> {
        match kind {
            AssetKind::Image if !self.images => Err(Unreadable::ImagesOff),
            AssetKind::BinaryDocument if !self.documents => Err(Unreadable::DocumentsOff),
            AssetKind::Image | AssetKind::BinaryDocument => Ok(()),
            AssetKind::TextDocument | AssetKind::Audio | AssetKind::Video | AssetKind::Other => {
                Err(Unreadable::Unsupported)
            }
        }
    }

    fn hear(self, mime: &str) -> Result<(), Unreadable> {
        let sent = AudioFormat::of(mime);
        match sent {
            Some(format) if self.audio.contains(format) => Ok(()),
            Some(format) if self.listener.contains(format) => Err(Unreadable::Listen),
            Some(_) | None if self.audio == AudioFormats::NONE => Err(Unreadable::Unsupported),
            Some(_) | None => Err(Unreadable::AudioFormat {
                sent,
                accepted: self.audio,
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
enum Unreadable {
    #[error("the gateway cannot see this file at all")]
    Invisible,
    #[error("not a type the gateway can show you")]
    Unsupported,
    #[error("this agent's model cannot be shown images")]
    ImagesOff,
    #[error(
        "a picture over {} is too large to look at. Have a command make a smaller copy or a crop, then open that",
        kibibytes(MAX_MODEL_MEDIA_BYTES)
    )]
    LargeImage,
    #[error(
        "a GIF can't be looked at while it moves. Have a command make a still of its frames, then open that"
    )]
    Gif,
    #[error("this agent's model cannot be shown documents")]
    DocumentsOff,
    #[error("this agent's model hears {accepted} audio, not {}", sent.map_or("this format", AudioFormat::wire))]
    AudioFormat {
        sent: Option<AudioFormat>,
        accepted: AudioFormats,
    },
    #[error("hear it with {}", LISTEN_TOOL_NAME)]
    Listen,
    #[error("the listening model hears {accepted} audio, not {}", sent.map_or("this format", AudioFormat::wire))]
    ListenerFormat {
        sent: Option<AudioFormat>,
        accepted: AudioFormats,
    },
    #[error("it is not audio; open it with {}", ASSET_TOOL_NAME)]
    NotAudio,
}

pub(crate) fn attached_marker(id: u64, name: &str) -> String {
    format!("\n[gateway: attached chat-asset:{id} — {name}]")
}

pub(crate) fn arrival_markers(registered: &Registered) -> String {
    registered
        .inventory
        .iter()
        .filter(|asset| registered.arrived.contains(&asset.id))
        .map(|asset| attached_marker(asset.id, &asset.name))
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NoteLine {
    Unavailable,
    Shown,
    Cat,
    Untyped,
    LargeAudio,
    OverLimit { size: u64, limit: u64 },
    Refused(Unreadable),
}

pub(crate) struct InventoryNote {
    pub text: String,
    pub listed: usize,
    pub omitted: usize,
    pub bytes: usize,
}

impl NoteLine {
    fn for_asset(asset: &AssetRef, native_inputs: NativeInputs, reader: TextReader) -> Self {
        if asset.is_inbound()
            && let Some(size) = asset.size
        {
            let limit = byte_limit(&asset.mime, asset.source.as_ref());
            if size > limit {
                return Self::OverLimit { size, limit };
            }
        }
        match asset.check_fetch(native_inputs) {
            Ok(()) | Err(Unreadable::Listen)
                if AssetKind::of(&asset.mime) == AssetKind::Audio
                    && asset
                        .file_size()
                        .is_some_and(|size| size > MAX_MODEL_MEDIA_BYTES) =>
            {
                Self::LargeAudio
            }
            Ok(()) => Self::Shown,
            Err(Unreadable::Unsupported) if asset.is_untyped() => Self::Untyped,
            Err(Unreadable::Unsupported) if cat_reads(&asset.mime) => match reader {
                TextReader::AssetCat => Self::Cat,
                TextReader::Absent => Self::Refused(Unreadable::Unsupported),
            },
            Err(reason) => Self::Refused(reason),
        }
    }

    fn is_shown(self) -> bool {
        match self {
            Self::Shown => true,
            Self::Unavailable
            | Self::Cat
            | Self::Untyped
            | Self::LargeAudio
            | Self::OverLimit { .. }
            | Self::Refused(_) => false,
        }
    }

    fn render(self, asset: &AssetRef, arrived: bool) -> String {
        let AssetRef { id, name, mime, .. } = asset;
        let size = asset
            .file_size()
            .map_or_else(|| "size unknown".to_owned(), kibibytes);
        let arrived = if arrived {
            " — attached to this message"
        } else {
            ""
        };
        let mut line = match self {
            Self::Unavailable => return format!("\n  chat-asset:{id} — {name} — unavailable"),
            Self::Shown => format!("\n  chat-asset:{id} — {name} ({mime}, {size}){arrived}"),
            Self::OverLimit { size, limit } => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size} bytes){arrived} — exceeds the {limit}-byte transfer limit. Ask for a smaller upload or an extract."
            ),
            Self::Cat => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — read with `asset cat chat-asset:{id}`{arrived}"
            ),
            Self::Untyped => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — the chat did not say what type this is; {ASSET_TOOL_NAME} opens it if it is text, an image or a document, and a command can take it as chat-asset:{id}{arrived}"
            ),
            Self::Refused(
                reason @ (Unreadable::ImagesOff
                | Unreadable::DocumentsOff
                | Unreadable::AudioFormat { .. }
                | Unreadable::Listen
                | Unreadable::ListenerFormat { .. }
                | Unreadable::NotAudio),
            ) => {
                format!("\n  chat-asset:{id} — {name} ({mime}, {size}) — {reason}{arrived}")
            }
            Self::Refused(Unreadable::LargeImage) => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — too large to look at (over {}); a command can take it as chat-asset:{id}{arrived}",
                kibibytes(MAX_MODEL_MEDIA_BYTES)
            ),
            Self::LargeAudio => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — too large to hear (over {}); a command can take it as chat-asset:{id}{arrived}",
                kibibytes(MAX_MODEL_MEDIA_BYTES)
            ),
            Self::Refused(Unreadable::Gif) => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — a GIF can't be looked at while it moves; a command can take it as chat-asset:{id}{arrived}"
            ),
            Self::Refused(Unreadable::Unsupported) => format!(
                "\n  chat-asset:{id} — {name} ({mime}, {size}) — not readable here; a command can take it as chat-asset:{id}{arrived}"
            ),
            Self::Refused(reason @ Unreadable::Invisible) => {
                format!("\n  {name} ({mime}, {size}) — {reason}{arrived}")
            }
        };
        if let Some(AssetSourceRef::Generated {
            derivation: Some(derived),
            ..
        }) = &asset.source
        {
            line.push_str(&format!(
                " — derived from chat-asset:{}",
                derived.derivation.source
            ));
        }
        line
    }
}

const NOTE_HEADER: &str = "[gateway: files in this conversation";
const NOTE_FOOTER: &str =
    "\n  Call fetch_chat_asset with the number to look at an image or document.";
const NOTE_FOOTER_AUDIO: &str =
    "\n  Call fetch_chat_asset with the number to look at an image or document, or to hear audio.";

pub(crate) fn reference_note(
    registered: &Registered,
    native_inputs: NativeInputs,
    reader: TextReader,
    budget: usize,
) -> InventoryNote {
    let footer = if native_inputs.audio == AudioFormats::NONE {
        NOTE_FOOTER
    } else {
        NOTE_FOOTER_AUDIO
    };
    let line_for = |asset: &AssetRef| {
        if registered.unavailable.contains(&asset.id) {
            NoteLine::Unavailable
        } else {
            NoteLine::for_asset(asset, native_inputs, reader)
        }
    };
    let mut inventory = registered.inventory.iter().collect::<Vec<_>>();
    inventory.sort_unstable_by_key(|asset| std::cmp::Reverse(asset.id));
    let omission = |listed: usize| match (inventory.last(), inventory.get(listed)) {
        (Some(first), Some(last)) => format!(
            "\n  {} older files, chat-asset:{} to chat-asset:{}, are not listed for space.",
            inventory.len() - listed,
            first.id,
            last.id
        ),
        _ => String::new(),
    };
    let mut full = if inventory.is_empty() {
        String::new()
    } else {
        NOTE_HEADER.to_owned()
    };
    let mut full_shown = false;
    let mut complete = true;
    for asset in &inventory {
        let kind = line_for(asset);
        let line = kind.render(asset, registered.arrived.contains(&asset.id));
        full_shown |= kind.is_shown();
        if full.len() + line.len() + 1 + if full_shown { footer.len() } else { 0 } > budget {
            complete = false;
            break;
        }
        full.insert_str(NOTE_HEADER.len(), &line);
    }
    if complete {
        if !inventory.is_empty() {
            if full_shown {
                full.push_str(footer);
            }
            full.push(']');
        }
        return InventoryNote {
            bytes: full.len(),
            text: full,
            listed: inventory.len(),
            omitted: 0,
        };
    }
    let framed = NOTE_HEADER.len() + 1 + omission(0).len() <= budget;
    let fit = |framed: bool| {
        let mut text = if framed && !inventory.is_empty() {
            NOTE_HEADER.to_owned()
        } else {
            String::new()
        };
        let first_line = text.len();
        let mut listed = 0;
        let mut shown = false;
        for asset in &inventory {
            let arrived = registered.arrived.contains(&asset.id);
            if !framed && !arrived {
                break;
            }
            let kind = line_for(asset);
            let line = kind.render(asset, arrived);
            let next_shown = shown || kind.is_shown();
            let footer_len = if framed && next_shown {
                footer.len()
            } else {
                0
            };
            let close = usize::from(framed);
            if text.len() + line.len() + omission(listed + 1).len() + footer_len + close > budget {
                break;
            }
            text.insert_str(first_line, &line);
            listed += 1;
            shown = next_shown;
        }
        let omitted = inventory.len() - listed;
        let omitted_line = omission(listed);
        if text.len()
            + omitted_line.len()
            + usize::from(framed)
            + if framed && shown { footer.len() } else { 0 }
            > budget
        {
            text.clear();
            listed = 0;
        } else if !inventory.is_empty() {
            text.insert_str(first_line, &omitted_line);
            if framed {
                if shown {
                    text.push_str(footer);
                }
                text.push(']');
            }
        }
        let omitted = if text.is_empty() {
            inventory.len()
        } else {
            omitted
        };
        InventoryNote {
            bytes: text.len(),
            text,
            listed,
            omitted,
        }
    };
    let note = fit(framed);
    if framed && note.listed == 0 {
        let arrivals = fit(false);
        if arrivals.listed > 0 {
            return arrivals;
        }
    }
    note
}

impl AssetRef {
    fn encoded_media(&self) -> bool {
        match AssetKind::of(&self.mime) {
            AssetKind::Image | AssetKind::Audio => self.encoding == AssetEncoding::Base64,
            AssetKind::TextDocument
            | AssetKind::BinaryDocument
            | AssetKind::Video
            | AssetKind::Other => false,
        }
    }

    fn file_size(&self) -> Option<u64> {
        if self.encoded_media() {
            self.decoded_size
        } else {
            self.size
        }
    }

    pub(crate) fn is_inbound(&self) -> bool {
        match &self.source {
            Some(
                AssetSourceRef::Fauxlack { .. }
                | AssetSourceRef::Slack { .. }
                | AssetSourceRef::Discord { .. }
                | AssetSourceRef::WhatsApp { .. }
                | AssetSourceRef::Telegram { .. },
            ) => true,
            Some(AssetSourceRef::Generated { .. }) | None => false,
        }
    }

    fn is_untyped(&self) -> bool {
        self.is_inbound()
            && matches!(
                platform_mime(&self.mime).as_str(),
                "" | "application/octet-stream"
            )
    }

    pub(crate) fn is_fetchable(&self, inputs: NativeInputs) -> bool {
        self.check_fetch(inputs).is_ok()
    }

    fn check_fetch(&self, inputs: NativeInputs) -> Result<(), Unreadable> {
        if self.source.is_none() {
            return Err(Unreadable::Invisible);
        }
        let kind = AssetKind::of(&self.mime);
        match kind {
            AssetKind::TextDocument => Ok(()),
            AssetKind::Audio => inputs.hear(&self.mime),
            AssetKind::Image => {
                inputs.check(kind)?;
                let limit = byte_limit(&self.mime, self.source.as_ref());
                match self.file_size() {
                    // Over `limit` a command refuses it too, so only a smaller upload can help.
                    Some(size) if size > limit => Ok(()),
                    _ if self.mime == GIF_MIME => Err(Unreadable::Gif),
                    Some(size) if size > MAX_MODEL_MEDIA_BYTES => Err(Unreadable::LargeImage),
                    _ => Ok(()),
                }
            }
            AssetKind::BinaryDocument | AssetKind::Video | AssetKind::Other => inputs.check(kind),
        }
    }

    fn check_listen(&self, accepted: AudioFormats) -> Result<AudioFormat, Unreadable> {
        if self.source.is_none() {
            return Err(Unreadable::Invisible);
        }
        match AssetKind::of(&self.mime) {
            AssetKind::Audio => match AudioFormat::of(&self.mime) {
                Some(format) if accepted.contains(format) => Ok(format),
                sent => Err(Unreadable::ListenerFormat { sent, accepted }),
            },
            AssetKind::Image
            | AssetKind::TextDocument
            | AssetKind::BinaryDocument
            | AssetKind::Video
            | AssetKind::Other => Err(Unreadable::NotAudio),
        }
    }

    fn row(&self, bytes: Option<u64>) -> AssetRow {
        AssetRow {
            id: self.id,
            content_type: self.mime.clone(),
            encoding: self.encoding,
            bytes,
            origin: match &self.source {
                Some(AssetSourceRef::Generated { capability, .. }) => {
                    format!("provider:{capability}")
                }
                Some(
                    AssetSourceRef::Fauxlack { .. }
                    | AssetSourceRef::Slack { .. }
                    | AssetSourceRef::Discord { .. }
                    | AssetSourceRef::WhatsApp { .. }
                    | AssetSourceRef::Telegram { .. },
                )
                | None => "chat".to_owned(),
            },
            sent: self.sent,
            derived: None,
        }
    }
}

fn kibibytes(size: u64) -> String {
    if size < 1024 {
        return format!("{size} B");
    }
    let kib = size / 1024;
    if kib < 1024 {
        format!("{kib} KB")
    } else {
        format!("{}.{} MB", kib / 1024, (kib % 1024) * 10 / 1024)
    }
}

pub(crate) struct Registered {
    pub inventory: Vec<AssetRef>,
    pub arrived: Vec<u64>,
    unavailable: HashSet<u64>,
}

#[derive(Clone, Copy)]
pub(crate) enum Listing {
    Arrivals,
    Conversation,
}

impl Registered {
    fn empty() -> Self {
        Self {
            inventory: Vec::new(),
            arrived: Vec::new(),
            unavailable: HashSet::new(),
        }
    }
}

const MAX_MODEL_MEDIA_BYTES: u64 = dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64;

const ASSET_FETCH_TIMEOUT: Duration = Duration::from_secs(60);
const ASSET_PLACE_TIMEOUT: Duration = Duration::from_secs(60);

struct Allowance {
    place: Duration,
    download: Duration,
}

pub(crate) type SharedFiles = BTreeMap<u64, ChatFile>;

#[derive(Default)]
pub(crate) struct Selection {
    pub(crate) files: SharedFiles,
    sources: HashMap<u64, ScopedBlob>,
}

impl Selection {
    pub(crate) fn note(&self) -> String {
        self.files
            .keys()
            .map(|id| format!("chat-asset:{id}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

enum InventoryScope {
    Chat,
    Selected,
}

pub(crate) struct SessionAssets {
    scope: InventoryScope,
    store: Arc<AssetStore>,
    access: AssetAccess,
    fetcher: Option<Arc<dyn AssetFetcher>>,
    runtime: Handle,
    native_inputs: NativeInputs,
    requester: Option<dekopon_core::PrincipalId>,
    stop: CancelSignal,
    pub(crate) inventory: Arc<Mutex<InventoryUsage>>,
    pub(crate) turn: Option<Arc<crate::session::TurnFile>>,
}

#[derive(Default)]
pub(crate) struct InventoryUsage {
    notes: Vec<InventoryListing>,
    job_assets: HashMap<u64, ScopedBlob>,
    used: HashSet<u64>,
}

struct InventoryListing {
    ids: HashSet<u64>,
    count: usize,
    bytes: usize,
    omitted: usize,
}

impl InventoryUsage {
    pub(crate) fn note(&mut self, note: &InventoryNote, registered: &Registered) {
        let mut ids: Vec<_> = registered.inventory.iter().map(|asset| asset.id).collect();
        ids.sort_unstable_by_key(|id| std::cmp::Reverse(*id));
        ids.truncate(note.listed);
        self.notes.push(InventoryListing {
            ids: ids.into_iter().collect(),
            count: note.listed,
            bytes: note.bytes,
            omitted: note.omitted,
        });
    }

    fn snapshot(&self) -> dekopon_agent::prompt::AssetInventory {
        let listed: HashSet<_> = self
            .notes
            .iter()
            .flat_map(|note| note.ids.iter().copied())
            .collect();
        dekopon_agent::prompt::AssetInventory {
            count: self.notes.iter().map(|note| note.count).sum(),
            bytes: self.notes.iter().map(|note| note.bytes).sum(),
            omitted: self.notes.iter().map(|note| note.omitted).sum(),
            referenced: listed.intersection(&self.used).count(),
        }
    }
}

impl SessionAssets {
    pub fn new(
        store: Arc<AssetStore>,
        access: AssetAccess,
        fetcher: Option<Arc<dyn AssetFetcher>>,
        runtime: Handle,
        native_inputs: NativeInputs,
    ) -> Self {
        Self {
            scope: InventoryScope::Chat,
            store,
            access,
            fetcher,
            runtime,
            native_inputs,
            requester: None,
            stop: CancelSignal::never(),
            inventory: Arc::new(Mutex::new("asset.inventory", InventoryUsage::default())),
            turn: None,
        }
    }

    pub(crate) fn requested_by(mut self, requester: Option<dekopon_core::PrincipalId>) -> Self {
        self.requester = requester;
        self
    }

    pub(crate) fn stopped_by(mut self, stop: CancelSignal) -> Self {
        self.stop = stop;
        self
    }
}

impl SessionAssets {
    pub(crate) fn access(&self) -> &AssetAccess {
        &self.access
    }

    pub(crate) fn helper(&self, model: &crate::config::ModelConfig, stop: CancelSignal) -> Self {
        let inputs = NativeInputs {
            images: model.accepts_images(),
            documents: model.accepts_binary_documents(),
            audio: model.audio_formats(),
            listener: AudioFormats::NONE,
        };
        Self {
            scope: InventoryScope::Selected,
            turn: self.turn.clone(),
            ..Self::new(
                Arc::clone(&self.store),
                self.access.clone(),
                self.fetcher.clone(),
                self.runtime.clone(),
                inputs,
            )
            .requested_by(self.requester.clone())
            .stopped_by(stop)
        }
    }

    fn file(&self, id: u64) -> Result<(ChatFile, ScopedBlob), AssetFailure> {
        let mut asset = self.asset(id)?;
        let source = self.scoped(id);
        asset.id = source.id;
        Ok((
            storage::Sought::of(&source.access.key, &asset).file(),
            source,
        ))
    }

    pub(crate) async fn select(
        self: &Arc<Self>,
        args: &[dekopon_shell::Arg],
    ) -> Result<Selection, dekopon_agent::attachment::RunRefusal> {
        use dekopon_agent::attachment::{ChatAssetInputs, RunRefusal};
        let run = ChatAssetInputs::new(Arc::<Self>::clone(self))
            .prepare_run_offering(args, 0, dekopon_broker_protocol::Reuse::Never)
            .await?;
        let mut selection = Selection::default();
        for row in run.assets.rows {
            let id = row.id;
            let (file, source) = self.file(id).map_err(|error| RunRefusal::File {
                id,
                reason: error.for_capability(id),
            })?;
            selection.files.insert(id, file);
            selection.sources.insert(id, source);
        }
        Ok(selection)
    }

    pub(crate) fn restore_files(&self, parent: &Self, files: &SharedFiles) {
        let mut inventory = self.inventory.lock();
        for (&id, expected) in files {
            match parent.file(id) {
                Ok((file, source)) if &file == expected => {
                    inventory.job_assets.insert(id, source);
                }
                Ok(_) => tracing::debug!(name: "helper.asset.changed", id, "helper.asset.changed"),
                Err(error) => {
                    tracing::debug!(name: "helper.asset.unavailable", id, ?error, "helper.asset.unavailable")
                }
            }
        }
    }

    pub(crate) fn accept(&self, selection: Selection, files: &mut SharedFiles) {
        files.extend(selection.files);
        self.inventory.lock().job_assets.extend(selection.sources);
    }

    pub(crate) fn job_asset(&self, source: &AssetAccess, id: u64) -> Result<u64, BlobError> {
        self.store
            .pin(source, id, Recency::Keep)?
            .ok_or(BlobError::Reclaimed)?;
        if source.key == self.access.key {
            return Ok(id);
        }
        if !self.access.is_active() {
            return Err(BlobError::Unauthorized);
        }
        let mut inventory = self.inventory.lock();
        if let Some((&alias, _)) = inventory
            .job_assets
            .iter()
            .find(|(_, blob)| blob.access.key == source.key && blob.id == id)
        {
            return Ok(alias);
        }
        let alias = self.access.allocate_id(&self.store.next_one_shot_id)?;
        inventory.job_assets.insert(
            alias,
            ScopedBlob {
                store: Arc::downgrade(&self.store),
                access: source.clone(),
                id,
            },
        );
        Ok(alias)
    }

    fn can_use(&self, row: &Row, retention: &Retention) -> bool {
        let asset = &row.asset;
        if retention.budget == 0 || asset.source.is_none() {
            return false;
        }
        match row.state {
            Attachment::Resident(_) => true,
            Attachment::NotStored(_) | Attachment::PlatformGone => false,
            Attachment::Registered | Attachment::Downloading(_) | Attachment::Evicted => {
                self.fetcher.is_some()
                    && asset.is_inbound()
                    && asset.size.is_none_or(|size| {
                        size <= byte_limit(&asset.mime, asset.source.as_ref())
                            && size <= retention.size_limit() as u64
                    })
            }
        }
    }

    fn command_inventory(&self) -> Vec<AssetRef> {
        let Some(mut assets) = self.access.with_active(|key| {
            match self.scope {
                InventoryScope::Selected => return Vec::new(),
                InventoryScope::Chat => {}
            }
            let mut entries = self.store.entries.lock();
            let mut retention = self.store.retention.lock();
            let now = Instant::now();
            AssetStore::expire(&mut entries, &mut retention, self.store.one_shot_idle, now);
            AssetStore::refresh_states(&mut entries, &mut retention);
            let Some(entry) = entries.get_mut(key) else {
                return Vec::new();
            };
            entry.touched = now;
            entry
                .assets
                .iter()
                .filter(|row| self.can_use(row, &retention))
                .map(|row| row.asset.clone())
                .collect()
        }) else {
            return Vec::new();
        };
        let aliases = self.inventory.lock().job_assets.clone();
        let local_ids: HashMap<_, _> = aliases
            .iter()
            .map(|(&alias, source)| ((&source.access.key, source.id), alias))
            .collect();
        for (&alias, source) in &aliases {
            source.access.with_active(|key| {
                let mut entries = self.store.entries.lock();
                if let Some(row) = row_mut(&mut entries, key, source.id)
                    && match (&self.scope, &row.state) {
                        (_, Attachment::Resident(digest)) => self
                            .store
                            .retention
                            .lock()
                            .is_bound(key, &row.asset, digest),
                        (InventoryScope::Selected, _) => {
                            self.can_use(row, &self.store.retention.lock())
                        }
                        (InventoryScope::Chat, _) => false,
                    }
                {
                    let mut asset = row.asset.clone();
                    asset.id = alias;
                    if let Some(AssetSourceRef::Generated { derivation, .. }) = &mut asset.source
                        && let Some(derived) = derivation
                    {
                        match local_ids.get(&(key, derived.derivation.source)) {
                            Some(&local) => derived.derivation.source = local,
                            None => *derivation = None,
                        }
                    }
                    assets.push(asset);
                }
            });
        }
        assets
    }

    fn scoped(&self, id: u64) -> ScopedBlob {
        self.inventory
            .lock()
            .job_assets
            .get(&id)
            .cloned()
            .unwrap_or_else(|| ScopedBlob {
                store: Arc::downgrade(&self.store),
                access: self.access.clone(),
                id,
            })
    }

    pub(crate) fn memory_assets(&self) -> MemoryAssets {
        MemoryAssets {
            store: Arc::clone(&self.store),
            access: self.access.clone(),
            native_inputs: self.native_inputs,
        }
    }

    pub(crate) fn register_thread_attachment(&self, asset: PendingAsset) -> Option<u64> {
        self.store
            .assets_for_access(&self.access, vec![asset], Instant::now())
            .arrived
            .into_iter()
            .next()
    }
}

impl AssetSource for SessionAssets {
    fn prepare_request(
        &self,
        messages: &mut [dekopon_model::model::ModelMessage],
        text_bytes: usize,
    ) -> dekopon_agent::prompt::AssetRequest {
        use dekopon_model::model::ContentPart;
        let mut request = dekopon_agent::prompt::AssetRequest::default();
        let mut remaining =
            dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES.saturating_sub(text_bytes);
        let mut residents = HashMap::new();
        for data in messages
            .iter()
            .filter_map(dekopon_model::model::ModelMessage::parts)
            .flatten()
            .filter_map(|part| match part {
                ContentPart::Image { data, .. }
                | ContentPart::File { data, .. }
                | ContentPart::Audio { data, .. } => Some(data),
                ContentPart::Text(_) => None,
            })
        {
            if let std::collections::hash_map::Entry::Vacant(entry) = residents.entry(data.id())
                && let source = self.scoped(data.id())
                && let Ok(Some(pin)) = self.store.pin(&source.access, source.id, Recency::Keep)
            {
                entry.insert(pin);
            }
        }
        let mut allowance = Allowance {
            place: ASSET_PLACE_TIMEOUT,
            download: ASSET_FETCH_TIMEOUT,
        };
        let mut seen = HashMap::new();
        for message in messages {
            let parts = match message {
                dekopon_model::model::ModelMessage::User {
                    content: dekopon_model::model::MessageContent::Parts(parts),
                } => parts,
                dekopon_model::model::ModelMessage::User {
                    content: dekopon_model::model::MessageContent::Text(_),
                }
                | dekopon_model::model::ModelMessage::System { .. }
                | dekopon_model::model::ModelMessage::Assistant { .. }
                | dekopon_model::model::ModelMessage::ToolResults { .. }
                | dekopon_model::model::ModelMessage::Journal { .. } => continue,
            };
            for part in parts {
                let data = match part {
                    ContentPart::Image { data, .. }
                    | ContentPart::File { data, .. }
                    | ContentPart::Audio { data, .. } => data,
                    ContentPart::Text(_) => continue,
                };
                if data.len() > remaining {
                    *part =
                        ContentPart::Text(model_asset_limit_note(data.id(), data.len(), remaining));
                    continue;
                }
                let id = data.id();
                if let Some(decoded) = seen.get(&id).copied() {
                    if let Some(decoded) = decoded {
                        if decoded > remaining {
                            *part =
                                ContentPart::Text(model_asset_limit_note(id, decoded, remaining));
                        } else {
                            remaining -= decoded;
                            *data = self.reference(id, decoded);
                        }
                    }
                    continue;
                }
                seen.insert(id, None);
                let resolved = self.asset(id).and_then(|mut asset| {
                    let pin = match residents.remove(&id) {
                        Some(pin) => {
                            self.inventory.lock().used.insert(id);
                            pin
                        }
                        None => {
                            self.block_on_resolve(&mut asset, Recency::Touch, Some(&mut allowance))?
                        }
                    };
                    let decoded = GeneratedImage::new(pin.clone(), asset.mime, asset.encoding)
                        .decoded_len()
                        .map_err(AssetFailure::Storage)?;
                    Ok((pin, decoded))
                });
                match resolved {
                    Ok((pin, decoded)) => {
                        seen.insert(id, Some(decoded));
                        if decoded > remaining {
                            *part =
                                ContentPart::Text(model_asset_limit_note(id, decoded, remaining));
                            continue;
                        }
                        remaining -= decoded;
                        *data = self.reference(id, decoded);
                        request.pins.push(pin);
                    }
                    Err(failure) => {
                        let reason = failure.for_model(id);
                        match failure {
                            AssetFailure::Refused(ChatAssetRefusal::Queued) => {
                                *part = ContentPart::Text(reason.clone());
                            }
                            AssetFailure::Refused(_) => {
                                *part = ContentPart::Text(format!(
                                    "{}\n{reason}",
                                    data.release_notice()
                                ));
                            }
                            AssetFailure::Storage(_)
                            | AssetFailure::Unknown
                            | AssetFailure::Unreadable { .. }
                            | AssetFailure::TooLarge { .. }
                            | AssetFailure::Media(_)
                            | AssetFailure::Unavailable
                            | AssetFailure::TimedOut
                            | AssetFailure::Stopped
                            | AssetFailure::Transport { .. } => (),
                        }
                        tracing::info!(name: "agent.asset.refused", target: "dekopon_agent::audit", { audit.event = "agent.asset.refused", asset.id = id, reason = reason.as_str() }, "agent.asset.refused");
                    }
                }
            }
        }
        request.inventory = self.inventory.lock().snapshot();
        request
    }

    fn offers_fetch(&self) -> bool {
        self.access.is_active() && self.store.retains()
    }

    fn fetch(&self, id: u64) -> Result<FetchedAsset, String> {
        let mut asset = self.typed(id).map_err(|failure| failure.for_model(id))?;
        if let Err(reason) = asset.check_fetch(self.native_inputs) {
            let mut refusal = AssetFailure::Unreadable { reason }.for_model(id);
            if platform_mime(&asset.mime) == "image/svg+xml" {
                refusal.push_str(
                    " You can report the file type from the attachment inventory. If its line \
                     there says `read with asset cat`, read the SVG source that way; if you \
                     cannot read it, say its contents are unverified. Titles, revisions and any \
                     other contents come only from a read of that file that succeeded: a \
                     filename, a type, a replay receipt or an earlier answer is not a read. Fetch \
                     any earlier image again before describing it and attribute those details to \
                     that image. Call it a rendering of the SVG only if you have evidence linking \
                     the two files.",
                );
            }
            return Err(refusal);
        }
        let data = self
            .open(&mut asset)
            .map_err(|failure| failure.for_model(id))?;
        Ok(FetchedAsset {
            encoding: asset.encoding,
            name: asset.name,
            mime: asset.mime,
            data,
        })
    }

    fn listen(&self, id: u64) -> Result<AudioAsset, String> {
        self.typed(id)
            .and_then(|mut asset| {
                let format = asset
                    .check_listen(self.native_inputs.listener)
                    .map_err(|reason| AssetFailure::Unreadable { reason })?;
                let data = self.open(&mut asset)?;
                Ok(AudioAsset { format, data })
            })
            .map_err(|failure| failure.for_model(id))
    }
}

impl ChatAssetSource for SessionAssets {
    fn list(&self, reader: TextReader) -> AssetLines {
        let mut assets = self.command_inventory();
        assets.sort_unstable_by_key(|asset| std::cmp::Reverse(asset.id));
        let inputs = self.native_inputs;
        Box::new(assets.into_iter().map(move |asset| {
            NoteLine::for_asset(&asset, inputs, reader)
                .render(&asset, false)
                .trim_start()
                .replace(['\r', '\n'], " ")
        }))
    }

    fn derivation_lock(&self, source: u64) -> Option<Arc<AsyncMutex<(), Deadline>>> {
        match self.scope {
            InventoryScope::Selected => return None,
            InventoryScope::Chat => {}
        }
        self.access
            .with_active(|key| {
                let mut entries = self.store.entries.lock();
                let entry = entries.get_mut(key)?;
                let digest = resident_source_digest(entry, source)?.to_owned();
                entry
                    .derivation_locks
                    .retain(|_, lock| lock.strong_count() != 0);
                let slot = entry.derivation_locks.entry(digest).or_default();
                Some(slot.upgrade().unwrap_or_else(|| {
                    let lock = Arc::new(AsyncMutex::deadline(
                        "asset.derivations",
                        Duration::ZERO,
                        (),
                    ));
                    *slot = Arc::downgrade(&lock);
                    lock
                }))
            })
            .flatten()
    }

    fn derived_assets(&self, source: u64) -> Vec<DerivedAsset> {
        self.access
            .with_active(|key| {
                let entries = self.store.entries.lock();
                let retention = self.store.retention.lock();
                let Some(entry) = entries.get(key) else {
                    return Vec::new();
                };
                let Some(source_sha256) = resident_source_digest(entry, source) else {
                    return Vec::new();
                };
                let mut keys = HashSet::new();
                entry
                    .assets
                    .iter()
                    .rev()
                    .filter_map(|row| {
                        // A sent asset cannot be sent again, so a repeat must produce a fresh one.
                        if row.asset.sent {
                            return None;
                        }
                        let AssetSourceRef::Generated {
                            derivation: Some(derived),
                            ..
                        } = row.asset.source.as_ref()?
                        else {
                            return None;
                        };
                        let Attachment::Resident(digest) = &row.state else {
                            return None;
                        };
                        if derived.source_sha256 != source_sha256
                            || !retention.is_bound(key, &row.asset, digest)
                            || !keys.insert(derived.derivation.key.as_str())
                        {
                            return None;
                        }
                        Some(DerivedAsset {
                            id: row.asset.id,
                            derivation: derived.derivation.clone(),
                        })
                    })
                    .take(4)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn resolve_input(&self, id: u64) -> ResolveFuture<'_> {
        Box::pin(async move {
            let mut asset = self
                .asset(id)
                .map_err(|failure| failure.for_capability(id))?;
            let blob = self
                .resolve(&mut asset, Recency::Touch, None)
                .await
                .map_err(|failure| failure.for_capability(id))?;
            Ok(ResolvedInput {
                row: asset.row(Some(blob.len() as u64)),
                blob,
            })
        })
    }
}

fn resident_source_digest(entry: &ConversationAssets, id: u64) -> Option<&str> {
    let row = entry.assets.iter().find(|row| row.asset.id == id)?;
    let Attachment::Resident(digest) = &row.state else {
        return None;
    };
    (row.asset.encoding == AssetEncoding::Identity).then_some(digest.as_str())
}

enum Located {
    Resident(DiskBlob),
    Remote {
        source: AssetSourceRef,
        fetcher: Arc<dyn AssetFetcher>,
    },
}

#[derive(Clone, Copy)]
enum Recency {
    Keep,
    Touch,
}

impl SessionAssets {
    fn typed(&self, id: u64) -> Result<AssetRef, AssetFailure> {
        let mut asset = self.asset(id)?;
        if asset.is_untyped() {
            self.block_on_resolve(&mut asset, Recency::Keep, None)?;
        }
        Ok(asset)
    }

    fn open(&self, asset: &mut AssetRef) -> Result<BlobReference, AssetFailure> {
        let data = self.block_on_resolve(asset, Recency::Keep, None)?;
        let decoded = GeneratedImage::new(data, asset.mime.clone(), asset.encoding)
            .decoded_len()
            .map_err(AssetFailure::Storage)?;
        if decoded as u64 > MAX_MODEL_MEDIA_BYTES {
            match AssetKind::of(&asset.mime) {
                AssetKind::Audio => {
                    return Err(AssetFailure::TooLarge {
                        size: decoded as u64,
                        limit: MAX_MODEL_MEDIA_BYTES,
                    });
                }
                AssetKind::Image => {
                    return Err(AssetFailure::Unreadable {
                        reason: Unreadable::LargeImage,
                    });
                }
                AssetKind::TextDocument
                | AssetKind::BinaryDocument
                | AssetKind::Video
                | AssetKind::Other => (),
            }
        }
        Ok(self.reference(asset.id, decoded))
    }

    fn reference(&self, id: u64, decoded: usize) -> BlobReference {
        BlobReference::new(Arc::new(self.scoped(id)), decoded, id)
    }

    fn asset(&self, id: u64) -> Result<AssetRef, AssetFailure> {
        let source = match self.scope {
            InventoryScope::Chat => self.scoped(id),
            InventoryScope::Selected => self
                .inventory
                .lock()
                .job_assets
                .get(&id)
                .cloned()
                .ok_or(AssetFailure::Unknown)?,
        };
        let mut asset = self
            .store
            .get_access(&source.access, source.id, Instant::now())
            .ok_or_else(|| {
                match self
                    .store
                    .pin_for_use(&source.access, source.id, Recency::Keep)
                {
                    Ok(_) => AssetFailure::Unknown,
                    Err(failure) => failure,
                }
            })?;
        asset.id = id;
        Ok(asset)
    }

    fn locate(&self, asset: &AssetRef, recency: Recency) -> Result<Located, AssetFailure> {
        let source = self.scoped(asset.id);
        if let Some(data) = self.store.pin_for_use(&source.access, source.id, recency)? {
            return Ok(Located::Resident(data));
        }
        let limit = byte_limit(&asset.mime, asset.source.as_ref());
        if let Some(size) = asset.size
            && size > limit
        {
            return Err(AssetFailure::TooLarge { size, limit });
        }
        self.store
            .check_size(asset.id, asset.size.unwrap_or_default() as usize)?;
        let (Some(fetcher), Some(source)) = (self.fetcher.as_ref(), asset.source.as_ref()) else {
            return Err(AssetFailure::Unavailable);
        };
        Ok(Located::Remote {
            source: source.clone(),
            fetcher: Arc::clone(fetcher),
        })
    }

    fn block_on_resolve(
        &self,
        asset: &mut AssetRef,
        recency: Recency,
        allowance: Option<&mut Allowance>,
    ) -> Fetched {
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = self.stop.cancelled() => Err(AssetFailure::Stopped),
                fetched = self.resolve(asset, recency, allowance) => fetched,
            }
        })
    }

    async fn resolve(
        &self,
        asset: &mut AssetRef,
        recency: Recency,
        allowance: Option<&mut Allowance>,
    ) -> Fetched {
        let data = match self.locate(asset, recency)? {
            Located::Resident(data) => Ok(data),
            Located::Remote { source, fetcher } => {
                let scoped = self.scoped(asset.id);
                match AssetStore::join(
                    &self.store,
                    &scoped.access,
                    scoped.id,
                    source,
                    fetcher,
                    &self.runtime,
                )? {
                    Download::Ready(data) => Ok(data),
                    Download::Pending(waiter) => waiter.wait(allowance).await,
                }
            }
        }?;
        if asset.is_untyped() {
            self.settle_type(asset, &data)?;
        }
        self.inventory.lock().used.insert(asset.id);
        Ok(data)
    }

    fn settle_type(&self, asset: &mut AssetRef, data: &DiskBlob) -> Result<(), AssetFailure> {
        let mut head = vec![0; data.len().min(HEAD_BYTES)];
        data.read_exact_at(&mut head, 0)
            .map_err(AssetFailure::Storage)?;
        asset.mime = media_type(&asset.name, &head);
        let source = self.scoped(asset.id);
        source.access.with_active(|key| {
            if let Some(row) = row_mut(&mut self.store.entries.lock(), key, source.id) {
                row.asset.mime.clone_from(&asset.mime);
            }
        });
        Ok(())
    }
}

enum Download {
    Ready(DiskBlob),
    Pending(Box<Waiter>),
}

#[derive(Clone)]
struct Ticket {
    store: Weak<AssetStore>,
    access: AssetAccess,
    id: u64,
    attempt: u64,
    retry: Retry,
}

#[derive(Clone, Copy)]
enum Retry {
    Initial,
    Refetch,
}

struct Attempt {
    ticket: Ticket,
    outcome: RefetchOutcome,
}

impl Attempt {
    async fn download(
        &self,
        source: AssetSourceRef,
        fetcher: Arc<dyn AssetFetcher>,
        permits: Arc<Semaphore<Backpressure>>,
        limit: u64,
        progress: &watch::Sender<Progress>,
    ) -> Completion {
        let permit = within(ASSET_PLACE_TIMEOUT, permits.acquire())
            .await
            .map_err(|_elapsed| AssetFailure::Refused(ChatAssetRefusal::Queued))?
            .map_err(|_closed| AssetFailure::Unavailable)?;
        if !self.ticket.access.is_active() {
            return Err(AssetFailure::Refused(ChatAssetRefusal::Revoked));
        }
        progress.send_modify(|progress| progress.started = Some(tokio::time::Instant::now()));
        let data = within(ASSET_FETCH_TIMEOUT, fetcher.fetch(&source, limit))
            .await
            .map_err(|_elapsed| AssetFailure::TimedOut)?
            .map_err(|error| {
                if let crate::transport::TransportError::AssetTooLarge { size, limit } = error {
                    return AssetFailure::TooLarge { size, limit };
                }
                if let crate::transport::TransportError::AssetRefused {
                    cause: MediaRefusal::Gone,
                } = error
                {
                    return AssetFailure::Refused(ChatAssetRefusal::PlatformGone);
                }
                if let Retry::Refetch = self.ticket.retry
                    && let crate::transport::TransportError::AssetRefused {
                        cause: MediaRefusal::Download { status: 401 | 403 },
                    } = error
                {
                    return AssetFailure::Refused(ChatAssetRefusal::PlatformGone);
                }
                if let crate::transport::TransportError::AssetRefused { cause } = error {
                    return AssetFailure::Media(cause);
                }
                if let Retry::Refetch = self.ticket.retry
                    && let crate::transport::TransportError::Service { code } = &error
                    && matches!(
                        code.strip_prefix("http-").unwrap_or(code),
                        "404" | "410" | "401" | "403"
                    )
                {
                    return AssetFailure::Refused(ChatAssetRefusal::PlatformGone);
                }
                AssetFailure::Transport {
                    category: error.category(),
                }
            })?;
        let ticket = self.ticket.clone();
        let trace = OffloadTrace::capture(Some(tracing::Span::current()));
        offload(move || {
            // The permit bounds the buffer, so it is released only after the store consumes it.
            let _permit = permit;
            trace.in_scope(|| {
                ticket
                    .store
                    .upgrade()
                    .ok_or(AssetFailure::Unknown)?
                    .complete(&ticket, &data)
            })
        })
        .await
        .map_err(|_join| AssetFailure::Unavailable)?
    }

    fn finish(mut self, completion: Completion) {
        if let Err(AssetFailure::Refused(ChatAssetRefusal::PlatformGone)) = completion
            && let Some(store) = self.ticket.store.upgrade()
        {
            self.ticket.access.with_active(|key| {
                if let Some(row) = row_mut(&mut store.entries.lock(), key, self.ticket.id)
                    && row.state.is_attempt(self.ticket.attempt)
                {
                    row.state = Attachment::PlatformGone;
                }
            });
        }
        self.outcome = match completion {
            Ok(()) => RefetchOutcome::Refetched,
            Err(failure) => match failure.for_capability(self.ticket.id) {
                ChatAssetRefusal::PlatformGone => RefetchOutcome::PlatformGone,
                ChatAssetRefusal::Revoked => RefetchOutcome::Revoked,
                ChatAssetRefusal::Storage(_)
                | ChatAssetRefusal::Evicted
                | ChatAssetRefusal::Queued
                | ChatAssetRefusal::StoreFailed
                | ChatAssetRefusal::UnknownAsset
                | ChatAssetRefusal::UnsupportedMedia
                | ChatAssetRefusal::PerInvocationLimit
                | ChatAssetRefusal::ByteBudget { .. }
                | ChatAssetRefusal::AssetTooLarge { .. }
                | ChatAssetRefusal::Unavailable
                | ChatAssetRefusal::DataUrl => RefetchOutcome::Unavailable,
            },
        };
    }

    fn reset(&self) {
        if let Some(store) = self.ticket.store.upgrade() {
            store.reset(&self.ticket);
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.reset();
        if let Retry::Refetch = self.ticket.retry
            && let Some(store) = self.ticket.store.upgrade()
        {
            store.retention.lock().refetch(self.outcome);
        }
    }
}

struct Waiter {
    ticket: Ticket,
    joined: tokio::time::Instant,
    progress: watch::Receiver<Progress>,
}

impl Waiter {
    async fn completion(&mut self) -> Completion {
        match self
            .progress
            .wait_for(|progress| progress.completion.is_some())
            .await
        {
            Ok(progress) => progress
                .completion
                .unwrap_or(Err(AssetFailure::Unavailable)),
            Err(_closed) => Err(AssetFailure::Unavailable),
        }
    }

    async fn completion_within(&mut self, allowance: &mut Allowance) -> Completion {
        if allowance.download.is_zero() {
            return Err(AssetFailure::TimedOut);
        }
        let queued = self
            .progress
            .wait_for(|progress| progress.started.is_some() || progress.completion.is_some());
        let started = match tokio::time::timeout_at(self.joined + allowance.place, queued).await {
            Ok(Ok(progress)) => progress.started,
            Ok(Err(_closed)) => return Err(AssetFailure::Unavailable),
            Err(_elapsed) => {
                allowance.place = Duration::ZERO;
                return Err(AssetFailure::Refused(ChatAssetRefusal::Queued));
            }
        };
        // Another waiter's download can have started before this one joined it.
        let started = started.map_or_else(tokio::time::Instant::now, |started| {
            started.max(self.joined)
        });
        allowance.place = allowance.place.saturating_sub(started - self.joined);
        let completion = tokio::time::timeout_at(started + allowance.download, self.completion());
        #[cfg(test)]
        let completion = resolve_tests::observe_download(completion);
        let completion = completion.await;
        allowance.download = allowance.download.saturating_sub(started.elapsed());
        completion.map_err(|_elapsed| AssetFailure::TimedOut)?
    }

    async fn wait(mut self, allowance: Option<&mut Allowance>) -> Fetched {
        let completion = match allowance {
            Some(allowance) => self.completion_within(allowance).await,
            None => self.completion().await,
        };
        completion?;
        let store = self.ticket.store.upgrade().ok_or(AssetFailure::Unknown)?;
        match store.pin_for_use(&self.ticket.access, self.ticket.id, Recency::Keep) {
            Ok(Some(data)) => Ok(data),
            Ok(None) => Err(AssetFailure::Unavailable),
            Err(error) => Err(error),
        }
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if let Some(store) = self.ticket.store.upgrade() {
            store.release_interest(&self.ticket);
        }
    }
}

impl AssetStore {
    fn join(
        self: &Arc<Self>,
        access: &AssetAccess,
        id: u64,
        source: AssetSourceRef,
        fetcher: Arc<dyn AssetFetcher>,
        runtime: &Handle,
    ) -> Result<Download, AssetFailure> {
        access
            .with_active(|key| {
                let mut entries = self.entries.lock();
                Self::refresh_states(&mut entries, &mut self.retention.lock());
                let row = row_mut(&mut entries, key, id).ok_or(AssetFailure::Unknown)?;
                let retry = match &row.state {
                    Attachment::Evicted => Retry::Refetch,
                    Attachment::Downloading(downloading) => downloading.retry,
                    Attachment::Registered
                    | Attachment::Resident(_)
                    | Attachment::NotStored(_)
                    | Attachment::PlatformGone => Retry::Initial,
                };
                let ticket = |attempt| Ticket {
                    store: Arc::downgrade(self),
                    access: access.clone(),
                    id,
                    attempt,
                    retry,
                };
                match &mut row.state {
                    Attachment::Resident(resident) => {
                        return self
                            .retention
                            .lock()
                            .pin(resident, Recency::Keep)
                            .map(Download::Ready)
                            .map_err(AssetFailure::Storage);
                    }
                    Attachment::PlatformGone => {
                        return Err(AssetFailure::Refused(ChatAssetRefusal::PlatformGone));
                    }
                    Attachment::NotStored(_) => {
                        return Err(AssetFailure::not_stored(
                            row.asset.size,
                            &self.retention.lock(),
                        ));
                    }
                    Attachment::Evicted => match source.refill() {
                        storage::Refill::Platform => (),
                        storage::Refill::None => {
                            return Err(AssetFailure::Refused(ChatAssetRefusal::Evicted));
                        }
                    },
                    Attachment::Downloading(downloading) if downloading.interests > 0 => {
                        downloading.interests += 1;
                        return Ok(Download::Pending(Box::new(Waiter {
                            ticket: ticket(downloading.attempt),
                            joined: tokio::time::Instant::now(),
                            progress: downloading.progress.clone(),
                        })));
                    }
                    Attachment::Downloading(_) | Attachment::Registered => (),
                }
                let attempt = self.downloads.attempts.fetch_add(1, Ordering::Relaxed);
                let (sender, progress) = watch::channel(Progress::default());
                let attempt_ticket = ticket(attempt);
                let permits = Arc::clone(&self.downloads.permits);
                let limit = byte_limit(&row.asset.mime, row.asset.source.as_ref());
                let task = self.downloads.spawn(
                    async move {
                        // Built on first poll: a runtime that drops the unpolled future inside
                        // `spawn_on` while `entries` is locked must not run `Attempt::drop`.
                        let task = Attempt {
                            ticket: attempt_ticket,
                            outcome: RefetchOutcome::Unavailable,
                        };
                        let completion = task
                            .download(source, fetcher, permits, limit, &sender)
                            .await;
                        // The entry leaves Downloading before waiters wake, so a retry never joins
                        // a finished attempt.
                        task.finish(completion);
                        sender.send_modify(|progress| progress.completion = Some(completion));
                    },
                    runtime,
                );
                row.state = Attachment::Downloading(Downloading {
                    retry,
                    attempt,
                    task,
                    interests: 1,
                    progress: progress.clone(),
                });
                Ok(Download::Pending(Box::new(Waiter {
                    ticket: ticket(attempt),
                    joined: tokio::time::Instant::now(),
                    progress,
                })))
            })
            .unwrap_or_else(|| Err(AssetFailure::Refused(ChatAssetRefusal::Revoked)))
    }

    fn release_interest(&self, ticket: &Ticket) {
        ticket.access.with_entry(|key| {
            let mut entries = self.entries.lock();
            let Some(row) = row_mut(&mut entries, key, ticket.id) else {
                return;
            };
            match &mut row.state {
                Attachment::Downloading(downloading) => {
                    if downloading.attempt == ticket.attempt {
                        downloading.interests -= 1;
                        if downloading.interests == 0 {
                            downloading.task.abort();
                        }
                    }
                }
                Attachment::Registered
                | Attachment::Resident(_)
                | Attachment::Evicted
                | Attachment::NotStored(_)
                | Attachment::PlatformGone => (),
            }
        });
    }

    fn reset(&self, ticket: &Ticket) {
        ticket.access.with_entry(|key| {
            let mut entries = self.entries.lock();
            if let Some(row) = row_mut(&mut entries, key, ticket.id)
                && row.state.is_attempt(ticket.attempt)
            {
                row.state = match ticket.retry {
                    Retry::Initial => Attachment::Registered,
                    Retry::Refetch => Attachment::Evicted,
                };
            }
        });
    }

    fn complete(&self, ticket: &Ticket, bytes: &[u8]) -> Completion {
        ticket
            .access
            .with_active(|key| {
                let mut entries = self.entries.lock();
                let mut retention = self.retention.lock();
                Self::expire(
                    &mut entries,
                    &mut retention,
                    self.one_shot_idle,
                    Instant::now(),
                );
                let row = row_mut(&mut entries, key, ticket.id).ok_or(AssetFailure::Unknown)?;
                if !row.state.is_attempt(ticket.attempt) {
                    return Err(AssetFailure::Unavailable);
                }
                Self::admit_locked(&mut entries, &mut retention, key, ticket.id, bytes)
                    .map(drop)
                    .map_err(|_recorded| {
                        AssetFailure::not_stored(Some(bytes.len() as u64), &retention)
                    })
            })
            .unwrap_or(Err(AssetFailure::Refused(ChatAssetRefusal::Revoked)))
    }
}

impl Attachment {
    const fn is_attempt(&self, attempt: u64) -> bool {
        match self {
            Self::Downloading(downloading) => downloading.attempt == attempt,
            Self::Registered
            | Self::Resident(_)
            | Self::Evicted
            | Self::NotStored(_)
            | Self::PlatformGone => false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum AssetFailure {
    Refused(ChatAssetRefusal),
    Storage(dekopon_model::asset::BlobError),
    Unknown,
    Unreadable { reason: Unreadable },
    TooLarge { size: u64, limit: u64 },
    Media(crate::transport::MediaRefusal),
    Unavailable,
    TimedOut,
    Stopped,
    Transport { category: &'static str },
}

impl AssetFailure {
    fn not_stored(size: Option<u64>, retention: &Retention) -> Self {
        let limit = retention.size_limit() as u64;
        if let Some(size) = size
            && limit > 0
            && size > limit
        {
            return Self::TooLarge { size, limit };
        }
        Self::Refused(ChatAssetRefusal::StoreFailed)
    }

    fn for_model(self, id: u64) -> String {
        match self {
            Self::Refused(reason) => format!("chat-asset:{id} is unavailable: {reason}."),
            Self::Storage(BlobError::Unauthorized) => {
                Self::Refused(ChatAssetRefusal::Revoked).for_model(id)
            }
            Self::Storage(BlobError::Reclaimed) => {
                Self::Refused(ChatAssetRefusal::Evicted).for_model(id)
            }
            Self::Storage(error) => format!("chat-asset:{id} is unavailable: {error}."),
            Self::Unknown => format!(
                "There is no chat-asset:{id} in this conversation. The reference lines in the messages above name the ones there are."
            ),
            Self::Unreadable { reason } => {
                format!("chat-asset:{id} cannot be opened: {reason}.")
            }
            Self::TooLarge { .. } => self.for_capability(id).note(),
            Self::Media(MediaRefusal::Gone) => {
                Self::Refused(ChatAssetRefusal::PlatformGone).for_model(id)
            }
            Self::Media(MediaRefusal::Signature) => format!(
                "chat-asset:{id} cannot be opened: the downloaded file is not the type it was sent as."
            ),
            Self::Media(MediaRefusal::Download { status }) => {
                format!("chat-asset:{id} could not be downloaded: WhatsApp answered HTTP {status}.")
            }
            Self::Unavailable => format!("chat-asset:{id} cannot be opened."),
            Self::TimedOut => format!("chat-asset:{id} could not be read (fetch-timeout)."),
            Self::Stopped => format!("chat-asset:{id} was not downloaded: the turn was stopped."),
            Self::Transport { category } => {
                format!("chat-asset:{id} could not be read ({category}).")
            }
        }
    }

    const fn for_capability(self, id: u64) -> ChatAssetRefusal {
        match self {
            Self::Refused(reason) => reason,
            Self::Unknown | Self::Storage(BlobError::Unknown) => ChatAssetRefusal::UnknownAsset,
            Self::Unreadable { .. } | Self::Media(MediaRefusal::Signature) => {
                ChatAssetRefusal::UnsupportedMedia
            }
            Self::Media(MediaRefusal::Gone) => ChatAssetRefusal::PlatformGone,
            Self::Storage(BlobError::Reclaimed) => ChatAssetRefusal::Evicted,
            Self::Storage(BlobError::Unauthorized) => ChatAssetRefusal::Revoked,
            Self::TooLarge { size, limit } => ChatAssetRefusal::AssetTooLarge {
                asset: id,
                size,
                limit,
            },
            Self::Storage(_)
            | Self::Media(MediaRefusal::Download { .. })
            | Self::Transport { .. }
            | Self::TimedOut
            | Self::Stopped
            | Self::Unavailable => ChatAssetRefusal::Unavailable,
        }
    }
}

const MAX_RELEASE_TOMBSTONES: usize = 1024;
type RetentionKey = (AssetStateKey, u64);

pub(crate) struct MemoryAssets {
    pub store: Arc<AssetStore>,
    pub access: AssetAccess,
    pub native_inputs: NativeInputs,
}

impl MemoryAssets {
    pub(crate) fn native_eligible(
        &self,
        number: dekopon_core::AssetNumber,
        kind: dekopon_core::asset::AssetKind,
    ) -> bool {
        self.native_inputs.accepts(kind)
            && self
                .store
                .get_access(&self.access, number.get(), Instant::now())
                .is_some_and(|asset| asset.is_fetchable(self.native_inputs))
    }
}

pub(crate) enum SummaryInput {
    Image { mime: String, blob: DiskBlob },
    Text(String),
    Binary { mime: String, blob: DiskBlob },
}

#[derive(Debug)]
pub(crate) enum NotReadable {
    Revoked,
    NotResident,
    LargeImage,
    Gif,
}

impl NotReadable {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Revoked => "revoked",
            Self::NotResident => "not-resident",
            Self::LargeImage => "large-image",
            Self::Gif => "gif",
        }
    }
}

struct SummaryReader {
    file: std::fs::File,
    offset: u64,
}

impl Read for SummaryReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read_at(out, self.offset)?;
        self.offset += read as u64;
        Ok(read)
    }
}

fn check_readable(
    kind: dekopon_core::asset::AssetKind,
    mime: &str,
    bytes: usize,
) -> Result<(), NotReadable> {
    use dekopon_core::asset::AssetKind;
    match kind {
        AssetKind::Image if mime == GIF_MIME => Err(NotReadable::Gif),
        AssetKind::Image if bytes as u64 > MAX_MODEL_MEDIA_BYTES => Err(NotReadable::LargeImage),
        AssetKind::Image | AssetKind::TextDocument | AssetKind::BinaryDocument => Ok(()),
        AssetKind::Audio | AssetKind::Video | AssetKind::Other => Err(NotReadable::NotResident),
    }
}

impl AssetStore {
    pub(crate) fn is_readable(
        &self,
        access: &AssetAccess,
        number: dekopon_core::AssetNumber,
        kind: dekopon_core::asset::AssetKind,
    ) -> bool {
        access
            .with_active(|key| {
                let entries = self.entries.lock();
                let retention = self.retention.lock();
                match entries.get(key).and_then(|entry| {
                    entry
                        .assets
                        .iter()
                        .find(|row| row.asset.id == u64::from(number))
                }) {
                    Some(Row {
                        asset,
                        state: Attachment::Resident(digest),
                    }) => {
                        retention.is_bound(key, asset, digest)
                            && retention.resident_len(digest).is_some_and(|bytes| {
                                check_readable(kind, &asset.mime, bytes).is_ok()
                            })
                    }
                    Some(Row {
                        state:
                            Attachment::Registered
                            | Attachment::Downloading(_)
                            | Attachment::NotStored(_)
                            | Attachment::Evicted
                            | Attachment::PlatformGone,
                        ..
                    })
                    | None => false,
                }
            })
            .unwrap_or(false)
    }

    pub(crate) fn summary_input(
        &self,
        access: &AssetAccess,
        number: dekopon_core::AssetNumber,
        kind: dekopon_core::asset::AssetKind,
    ) -> Result<SummaryInput, NotReadable> {
        use dekopon_core::asset::AssetKind;
        match kind {
            AssetKind::Audio | AssetKind::Video | AssetKind::Other => {
                return Err(NotReadable::NotResident);
            }
            AssetKind::Image | AssetKind::TextDocument | AssetKind::BinaryDocument => {}
        }
        let blob = self
            .pin(access, u64::from(number), Recency::Keep)
            .map_err(summary_unreadable)?
            .ok_or(NotReadable::NotResident)?;
        let mime = access
            .with_active(|key| {
                self.entries
                    .lock()
                    .get(key)
                    .and_then(|entry| {
                        entry
                            .assets
                            .iter()
                            .find(|row| row.asset.id == u64::from(number))
                    })
                    .map(|row| row.asset.mime.clone())
            })
            .ok_or(NotReadable::Revoked)?
            .ok_or(NotReadable::NotResident)?;
        check_readable(kind, &mime, blob.len())?;
        match kind {
            AssetKind::Image => Ok(SummaryInput::Image { mime, blob }),
            AssetKind::BinaryDocument => Ok(SummaryInput::Binary { mime, blob }),
            AssetKind::TextDocument => {
                let mut bytes =
                    Vec::with_capacity(blob.len().min(dekopon_process::DEFAULT_MAX_OUTPUT_BYTES));
                SummaryReader {
                    file: std::fs::File::from(blob.descriptor().map_err(summary_unreadable)?),
                    offset: 0,
                }
                .take(dekopon_process::DEFAULT_MAX_OUTPUT_BYTES as u64)
                .read_to_end(&mut bytes)
                .map_err(|error| summary_unreadable(BlobError::Io(error.kind())))?;
                Ok(SummaryInput::Text(
                    String::from_utf8_lossy(&bytes).into_owned(),
                ))
            }
            AssetKind::Audio | AssetKind::Video | AssetKind::Other => Err(NotReadable::NotResident),
        }
    }
}

fn summary_unreadable(error: BlobError) -> NotReadable {
    match error {
        BlobError::Unauthorized => NotReadable::Revoked,
        BlobError::Unknown | BlobError::Reclaimed | BlobError::Disabled => NotReadable::NotResident,
        BlobError::TooLarge | BlobError::Capacity | BlobError::Io(_) | BlobError::LengthChanged => {
            dekopon_core::warn_event!(
                event: "gateway_memory_summary_refused",
                class: error.category(),
                error: &error
            );
            NotReadable::NotResident
        }
    }
}

impl AssetStore {
    fn get_inventory(&self, access: &AssetAccess) -> Vec<AssetRef> {
        self.assets_for_access(access, Vec::new(), Instant::now())
            .inventory
    }
    fn check_size(&self, id: u64, bytes: usize) -> Result<(), AssetFailure> {
        let retention = self.retention.lock();
        match retention.check_size(id, bytes) {
            Err(BlobError::TooLarge) => Err(AssetFailure::TooLarge {
                size: bytes as u64,
                limit: retention.size_limit() as u64,
            }),
            result => result.map_err(AssetFailure::Storage),
        }
    }
    fn retains(&self) -> bool {
        self.retention.lock().budget > 0
    }
    fn pin_for_use(
        &self,
        access: &AssetAccess,
        id: u64,
        recency: Recency,
    ) -> Result<Option<DiskBlob>, AssetFailure> {
        match self.pin(access, id, recency) {
            Ok(data) => Ok(data),
            Err(BlobError::Reclaimed) => access
                .with_active(|key| {
                    let mut entries = self.entries.lock();
                    let row = row_mut(&mut entries, key, id)
                        .ok_or(AssetFailure::Refused(ChatAssetRefusal::Evicted))?;
                    match &row.state {
                        Attachment::PlatformGone => {
                            Err(AssetFailure::Refused(ChatAssetRefusal::PlatformGone))
                        }
                        Attachment::NotStored(_) => Err(AssetFailure::not_stored(
                            row.asset.size,
                            &self.retention.lock(),
                        )),
                        Attachment::Evicted => {
                            match row.asset.source.as_ref().map(AssetSourceRef::refill) {
                                Some(storage::Refill::Platform) => Ok(None),
                                Some(storage::Refill::None) | None => {
                                    Err(AssetFailure::Refused(ChatAssetRefusal::Evicted))
                                }
                            }
                        }
                        Attachment::Registered
                        | Attachment::Downloading(_)
                        | Attachment::Resident(_) => Ok(None),
                    }
                })
                .unwrap_or_else(|| Err(AssetFailure::Refused(ChatAssetRefusal::Revoked))),
            Err(BlobError::Unauthorized) => Err(AssetFailure::Refused(ChatAssetRefusal::Revoked)),
            Err(BlobError::Unknown) => Err(AssetFailure::Unknown),
            Err(error) => Err(AssetFailure::Storage(error)),
        }
    }

    fn pin(
        &self,
        access: &AssetAccess,
        id: u64,
        recency: Recency,
    ) -> Result<Option<DiskBlob>, BlobError> {
        access
            .with_active(|key| {
                let mut entries = self.entries.lock();
                let mut retention = self.retention.lock();
                Self::expire(
                    &mut entries,
                    &mut retention,
                    self.one_shot_idle,
                    Instant::now(),
                );
                Self::refresh_states(&mut entries, &mut retention);
                let Some(row) = row_mut(&mut entries, key, id) else {
                    let reclaimed = retention.released.contains(&(key.clone(), id));
                    retention.miss(id, 0, if reclaimed { "reclaimed" } else { "unknown" });
                    return Err(if reclaimed {
                        BlobError::Reclaimed
                    } else {
                        BlobError::Unknown
                    });
                };
                if retention.budget == 0 {
                    retention.miss(id, row.asset.size.unwrap_or_default() as usize, "disabled");
                    return Err(BlobError::Disabled);
                }
                match &row.state {
                    Attachment::Resident(digest) => {
                        let digest = digest.clone();
                        drop(entries);
                        retention.pin(&digest, recency).map(Some)
                    }
                    Attachment::Registered | Attachment::Downloading(_) => Ok(None),
                    Attachment::NotStored(reason) => {
                        let error = match reason {
                            StoreFailure::BudgetTooSmall
                            | StoreFailure::StoredTooLarge
                            | StoreFailure::DecodedTooLarge
                            | StoreFailure::AllPinned
                            | StoreFailure::Io => BlobError::Reclaimed,
                        };
                        retention.miss(
                            id,
                            row.asset.size.unwrap_or_default() as usize,
                            "reclaimed",
                        );
                        Err(error)
                    }
                    Attachment::Evicted | Attachment::PlatformGone => {
                        retention.miss(
                            id,
                            row.asset.size.unwrap_or_default() as usize,
                            "reclaimed",
                        );
                        Err(BlobError::Reclaimed)
                    }
                }
            })
            .unwrap_or_else(|| {
                self.retention.lock().miss(id, 0, "unauthorized");
                Err(BlobError::Unauthorized)
            })
    }
    #[cfg(test)]
    pub(crate) fn admit(
        &self,
        access: &AssetAccess,
        id: u64,
        bytes: &[u8],
    ) -> Result<DiskBlob, BlobError> {
        access
            .with_active(|key| {
                let mut entries = self.entries.lock();
                let mut retention = self.retention.lock();
                Self::expire(
                    &mut entries,
                    &mut retention,
                    self.one_shot_idle,
                    Instant::now(),
                );
                Self::admit_locked(&mut entries, &mut retention, key, id, bytes)
            })
            .unwrap_or(Err(BlobError::Unauthorized))
    }
    fn admit_locked(
        entries: &mut HashMap<AssetStateKey, ConversationAssets>,
        retention: &mut Retention,
        key: &AssetStateKey,
        id: u64,
        bytes: &[u8],
    ) -> Result<DiskBlob, BlobError> {
        let row = row_mut(entries, key, id).ok_or(BlobError::Unauthorized)?;
        match &mut row.state {
            Attachment::Resident(digest) if retention.resident(digest) => {
                return retention.pin(digest, Recency::Touch);
            }
            Attachment::Resident(_)
            | Attachment::Registered
            | Attachment::Downloading(_)
            | Attachment::Evicted
            | Attachment::NotStored(_)
            | Attachment::PlatformGone => (),
        }
        row.asset.size = Some(bytes.len() as u64);
        let result = if bytes.len() as u64 > byte_limit(&row.asset.mime, row.asset.source.as_ref())
        {
            Err(BlobError::TooLarge)
        } else {
            retention
                .check_size(id, bytes.len())
                .and_then(|()| retention.store_bytes(key, &row.asset, bytes))
        };
        match result {
            Ok(digest) => {
                row.state = Attachment::Resident(digest.clone());
                Self::refresh_states(entries, retention);
                retention.pin(&digest, Recency::Keep)
            }
            Err(error) => {
                row.state = retention.record_failure(key, &row.asset, error);
                Self::refresh_states(entries, retention);
                Err(error)
            }
        }
    }
}

#[derive(Clone)]
struct ScopedBlob {
    store: Weak<AssetStore>,
    access: AssetAccess,
    id: u64,
}
impl BlobSource for ScopedBlob {
    fn pin(&self) -> Result<DiskBlob, BlobError> {
        let store = self.store.upgrade().ok_or(BlobError::Reclaimed)?;
        match store.pin(&self.access, self.id, Recency::Touch) {
            Ok(Some(data)) => Ok(data),
            Ok(None) | Err(BlobError::Unknown) => Err(BlobError::Reclaimed),
            Err(error) => Err(error),
        }
    }
    fn read(&self) -> Result<Vec<u8>, BlobError> {
        let data = self.pin()?;
        let store = self.store.upgrade().ok_or(BlobError::Reclaimed)?;
        let asset = store
            .get_access(&self.access, self.id, Instant::now())
            .ok_or(BlobError::Unauthorized)?;
        GeneratedImage::new(data, asset.mime, asset.encoding).bytes()
    }
    fn read_prefix(&self, limit: usize) -> Result<Vec<u8>, BlobError> {
        let data = self.pin()?;
        let store = self.store.upgrade().ok_or(BlobError::Reclaimed)?;
        let asset = store
            .get_access(&self.access, self.id, Instant::now())
            .ok_or(BlobError::Unauthorized)?;
        GeneratedImage::new(data, asset.mime, asset.encoding).prefix(limit)
    }
}

impl dekopon_agent::attachment::GeneratedAssetStore for SessionAssets {
    fn register(
        &self,
        descriptor: OwnedFd,
        metadata: &NewAsset,
        capability: &str,
        invocation: &str,
    ) -> Result<u64, BlobError> {
        let registered = self.access.with_active(|key| {
            let mut entries = self.store.entries.lock();
            let mut retention = self.store.retention.lock();
            let id = self.access.allocate_id(&self.store.next_one_shot_id)?;
            let now = Instant::now();
            let derived = metadata.derivation.as_ref().and_then(|derivation| {
                let entry = entries.get(key)?;
                let digest = resident_source_digest(entry, derivation.source)?;
                Some(Derived { derivation: derivation.clone(), source_sha256: digest.to_owned() })
            });
            let mut asset = AssetRef {
                id,
                name: match &self.requester {
                    Some(requester) => format!("{capability} output for {requester}"),
                    None => format!("{capability} output"),
                },
                mime: metadata.content_type.clone(),
                size: Some(metadata.bytes),
                source: Some(AssetSourceRef::Generated {
                    capability: capability.to_owned(),
                    invocation: invocation.to_owned(),
                    derivation: None,
                }),
                arrived: SystemTime::now(),
                encoding: metadata.encoding,
                decoded_size: None,
                sent: false,
            };
            let len = usize::try_from(metadata.bytes).unwrap_or(usize::MAX);
            let result = retention.check_size(id, len).and_then(|()| DiskBlob::from_descriptor(descriptor, len)).and_then(|data| {
                let decoded = GeneratedImage::new(data.clone(), metadata.content_type.clone(), metadata.encoding).decoded_len()?;
                if decoded > dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES {
                    return Err(BlobError::TooLarge);
                }
                let detected = sniff(&data, metadata.encoding)?;
                if let Some(detected) = detected && detected != metadata.content_type {
                    let label: String = metadata.content_type.chars().filter(|c| !c.is_control()).take(128).collect();
                    tracing::info!(name: "gateway.asset.content_type_mismatch", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.content_type_mismatch", asset.id = id, asset.content_type = label, asset.detected_type = detected, asset.bytes = metadata.bytes, asset.sha256 = metadata.sha256 }, "gateway.asset.content_type_mismatch");
                }
                retention.store(key, &asset, data).map(|digest| (digest, decoded))
            });
            let state = match result {
                Ok((digest, decoded)) => {
                    if asset.encoded_media() {
                        asset.decoded_size = Some(decoded as u64);
                    }
                    if let Some(AssetSourceRef::Generated { derivation, .. }) = &mut asset.source {
                        *derivation = derived;
                    }
                    Attachment::Resident(digest)
                }

                Err(error) => retention.record_failure(key, &asset, error),
            };
            let entry = entries.entry(key.clone()).or_insert_with(|| ConversationAssets::new(self.access.weak_fence(), now));
            entry.touched = now;
            entry.assets.push(Row { asset, state });
            AssetStore::refresh_states(&mut entries, &mut retention);
            Ok(id)
        }).unwrap_or(Err(BlobError::Unauthorized));
        if let (Ok(_), Some(turn)) = (&registered, &self.turn) {
            turn.files(&self.store.inventory(&self.access));
        }
        registered
    }
    fn remove(&self, id: u64) -> Result<(), BlobError> {
        let ScopedBlob { access, id, .. } = self.scoped(id);
        access
            .with_active(|key| {
                let mut entries = self.store.entries.lock();
                let entry = entries.get_mut(key).ok_or(BlobError::Unknown)?;
                let index = entry
                    .assets
                    .iter()
                    .position(|row| row.asset.id == id)
                    .ok_or(BlobError::Unknown)?;
                if entry.assets[index].asset.sent {
                    return Err(BlobError::Unauthorized);
                }
                let mut retention = self.store.retention.lock();
                retention.unbind(key, &entry.assets[index].asset)?;
                retention.release_all(key, [entry.assets.remove(index)]);
                Ok(())
            })
            .unwrap_or(Err(BlobError::Unauthorized))
    }
    fn send(&self, id: u64) -> Result<Option<GeneratedImage>, BlobError> {
        let ScopedBlob { access, id, .. } = self.scoped(id);
        let asset = access
            .with_active(|key| {
                let mut entries = self.store.entries.lock();
                let row = row_mut(&mut entries, key, id).ok_or(BlobError::Unknown)?;
                if row.asset.sent {
                    return Ok(None);
                }
                row.asset.sent = true;
                Ok(Some((row.asset.mime.clone(), row.asset.encoding)))
            })
            .unwrap_or(Err(BlobError::Unauthorized))?;
        asset
            .map(|(mime, encoding)| {
                let data = self
                    .store
                    .pin(&access, id, Recency::Touch)?
                    .ok_or(BlobError::Reclaimed)?;
                Ok(GeneratedImage::new(data, mime, encoding))
            })
            .transpose()
    }
    fn leaving_queue(&self, ids: &[u64]) -> Result<(), BlobError> {
        let mut files = Vec::with_capacity(ids.len());
        for &id in ids {
            let ScopedBlob { access, id, .. } = self.scoped(id);
            let file = access
                .with_active(|key| {
                    row_mut(&mut self.store.entries.lock(), key, id)
                        .map(|row| storage::Sought::of(key, &row.asset))
                })
                .ok_or(BlobError::Unauthorized)?
                .ok_or(BlobError::Unknown)?;
            files.push(file);
        }
        self.store.retention.lock().persist_sent(&files)
    }
    fn delivery_failed(&self, files: UndeliveredFiles) {
        self.store.keep_undelivered_files(&self.access, files);
    }
}
impl AssetStore {
    pub(crate) fn keep_undelivered_files(&self, access: &AssetAccess, files: UndeliveredFiles) {
        access.with_active(|key| {
            if let Some(entry) = self.entries.lock().get_mut(key) {
                entry.undelivered.merge(files);
            }
        });
    }

    pub(crate) fn undelivered_files(&self, access: &AssetAccess) -> Option<UndeliveredFiles> {
        access
            .with_active(|key| Some(self.entries.lock().get(key)?.undelivered.clone()))
            .flatten()
            .filter(|files| !files.is_empty())
    }

    pub(crate) fn take_undelivered_files(&self, access: &AssetAccess) -> Option<UndeliveredFiles> {
        access
            .with_active(|key| {
                let mut entries = self.entries.lock();
                Some(std::mem::take(&mut entries.get_mut(key)?.undelivered))
            })
            .flatten()
            .filter(|files| !files.is_empty())
    }
}

fn sniff(blob: &DiskBlob, encoding: AssetEncoding) -> Result<Option<&'static str>, BlobError> {
    let mut stored = [0; 16];
    let count = blob.len().min(stored.len());
    blob.read_exact_at(&mut stored[..count], 0)?;
    let mut decoded = [0; 12];
    let count = match encoding {
        AssetEncoding::Identity => {
            let n = count.min(decoded.len());
            decoded[..n].copy_from_slice(&stored[..n]);
            n
        }
        AssetEncoding::Base64 => {
            let start = Instant::now();
            let span = tracing::info_span!(
                "asset.decode",
                bytes = count,
                duration_us = tracing::field::Empty
            );
            let result = span.in_scope(|| {
                let mut reader = dekopon_core::base64::DecoderReader::new(
                    &stored[..count],
                    &dekopon_core::base64::STANDARD,
                );
                let mut n = 0;
                while n < decoded.len() {
                    let read = reader.read(&mut decoded[n..])?;
                    if read == 0 {
                        break;
                    }
                    n += read;
                }
                Ok::<_, BlobError>(n)
            });
            span.record("duration_us", start.elapsed().as_micros() as u64);
            result?
        }
    };
    Ok(signature_mime(&decoded[..count]))
}

pub(crate) const HEAD_BYTES: usize = 8 * 1024;

pub(crate) fn media_type(name: &str, head: &[u8]) -> String {
    if let Some(mime) = signature_mime(head) {
        return mime.to_owned();
    }
    let guess = mime_guess::from_path(name).first_raw();
    let text = !head.contains(&0)
        && match std::str::from_utf8(head) {
            Ok(_) => true,
            Err(error) => error.error_len().is_none(),
        };
    // Extensions lie about text: `.ts` is registered as video, and a source file is readable only
    // as a text type.
    let fits = |mime: &&str| match AssetKind::of(mime) {
        AssetKind::TextDocument => text,
        AssetKind::Other if *mime == "image/svg+xml" => text,
        AssetKind::Image
        | AssetKind::BinaryDocument
        | AssetKind::Audio
        | AssetKind::Video
        | AssetKind::Other => !text,
    };
    let fallback = if text {
        "text/plain"
    } else {
        "application/octet-stream"
    };
    guess.filter(fits).unwrap_or(fallback).to_owned()
}

pub(crate) fn signature_mime(prefix: &[u8]) -> Option<&'static str> {
    if prefix.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if prefix.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if prefix.starts_with(b"GIF87a") || prefix.starts_with(b"GIF89a") {
        Some(GIF_MIME)
    } else if prefix.starts_with(b"RIFF") && prefix.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else if prefix.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else {
        None
    }
}

#[cfg(test)]
#[path = "tests/asset_note.rs"]
mod note_tests;

#[cfg(test)]
#[path = "tests/asset_resolve.rs"]
mod resolve_tests;

#[cfg(test)]
pub(crate) mod retention_tests {
    use super::*;
    use dekopon_broker_protocol::AssetSend;
    use parking_lot::Mutex;

    fn inventory_rows(session: &SessionAssets) -> Vec<AssetRow> {
        session
            .store
            .get_inventory(&session.access)
            .iter()
            .map(|asset| asset.row(asset.size))
            .collect()
    }

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use dekopon_agent::attachment::{
        AssetHint, AttachmentLimit, ChatAssetInputs, GeneratedAssetStore, Holding, ReplyAttachments,
    };
    use serde_json::json;

    fn test_grant() -> crate::memory::record::GrantDigest {
        crate::memory::record::GrantDigest::of(&["grant".to_owned()])
    }

    fn other_grant() -> crate::memory::record::GrantDigest {
        crate::memory::record::GrantDigest::of(&["other-grant".to_owned()])
    }

    pub(super) fn access(name: &str) -> AssetAccess {
        AssetAccess::persistent(
            ConversationKey::private(
                &"reviewer".parse().unwrap(),
                "dev",
                name,
                &"drn:tel:number::15550000001".parse().unwrap(),
            ),
            1,
            Arc::new(AssetFence::new().with_grant(test_grant().hex())),
        )
    }
    fn register(store: &AssetStore, access: &AssetAccess) -> u64 {
        store
            .assets_for_access(
                access,
                vec![PendingAsset {
                    name: "input.png".into(),
                    mime: "image/png".into(),
                    size: Some(3),
                    source: Some(AssetSourceRef::Telegram {
                        file_id: "file".into(),
                    }),
                }],
                Instant::now(),
            )
            .arrived[0]
    }
    fn input(session: &SessionAssets, id: u64) -> Result<DiskBlob, ChatAssetRefusal> {
        Handle::current()
            .block_on(session.resolve_input(id))
            .map(|resolved| resolved.blob)
    }
    fn residents(store: &AssetStore) -> usize {
        store.retention.lock().resident_files()
    }
    pub(crate) async fn hold_downloads(store: &AssetStore) -> dekopon_concurrency::Permit {
        store
            .downloads
            .permits
            .acquire_many(MAX_CONCURRENT_DOWNLOADS as u32)
            .await
            .unwrap()
    }
    pub(crate) fn reclaim(store: &AssetStore, access: &AssetAccess, id: u64) {
        let mut entries = store.entries.lock();
        let row = row_mut(&mut entries, &access.key, id).unwrap();
        store
            .retention
            .lock()
            .evict((access.key.clone(), id), row)
            .unwrap();
    }
    pub(crate) fn store(budget: usize) -> Arc<AssetStore> {
        Arc::new(AssetStore::with_retention(
            8,
            Duration::from_secs(600),
            budget,
        ))
    }

    #[tokio::test(start_paused = true)]
    async fn asset_kind_agrees_with_the_allowlist() {
        use crate::memory::journal::{Entry, records::tests::journal};
        use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
        use dekopon_core::asset::AssetKind::{
            self, Audio, BinaryDocument, Image, Other, TextDocument, Video,
        };
        use dekopon_model::model::{ContentPart, ModelMessage};

        let cases = [
            ("image/png", Image),
            ("image/jpeg", Image),
            ("image/webp", Image),
            ("image/gif", Image),
            ("text/plain", TextDocument),
            ("text/markdown", TextDocument),
            ("text/csv", TextDocument),
            ("text/html", TextDocument),
            ("text/xml", TextDocument),
            ("application/json", TextDocument),
            ("application/xml", TextDocument),
            ("application/pdf", BinaryDocument),
            ("application/msword", BinaryDocument),
            (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                BinaryDocument,
            ),
            (
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
                BinaryDocument,
            ),
            (
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                BinaryDocument,
            ),
            ("application/rtf", BinaryDocument),
            ("video/quicktime", Video),
            ("application/zip", Other),
            ("text/x-python", Other),
            ("application/yaml", Other),
            ("image/svg+xml", Other),
            ("image/svg+xml; charset=utf-8", Other),
            ("Image/SVG+XML; malformed", Other),
            ("image/svg+xml-extra", Other),
            ("image/heic", Other),
            ("audio/mpeg", Audio),
            ("application/octet-stream", Other),
        ];
        let store = store(1024 * 1024);
        let access = access("kinds");
        let registered = store.assets_for_access(
            &access,
            cases
                .iter()
                .map(|(mime, _)| PendingAsset {
                    name: "input".into(),
                    mime: (*mime).into(),
                    size: Some(13),
                    source: Some(AssetSourceRef::Telegram {
                        file_id: (*mime).into(),
                    }),
                })
                .collect(),
            Instant::now(),
        );
        for id in &registered.arrived {
            drop(store.admit(&access, *id, b"file contents").unwrap());
        }
        let (_dir, journal) = journal();
        store.attach_journal(&journal).unwrap();
        let stem = access.key.conversation.journal_stem();
        journal
            .append(
                &stem,
                &Entry {
                    at: SystemTime::now(),
                    grant: &test_grant(),
                    captured: &crate::tests::captured("files", None),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[registered.arrived],
                    inventory: &registered.inventory,
                    next_asset_id: access.next_asset_id(),
                },
            )
            .unwrap()
            .unwrap();
        let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
        assert_eq!(snapshot.records[0].header.arrived.len(), cases.len());
        for (asset, (mime, expected)) in snapshot.records[0].header.arrived.iter().zip(cases) {
            assert_eq!(AssetKind::of(mime), expected, "{mime}");
            assert_eq!(asset.kind, expected, "{mime}");
            let native = match expected {
                Image | BinaryDocument => true,
                TextDocument | Audio | Video | Other => false,
            };
            assert_eq!(NativeInputs::ALL.accepts(expected), native, "{mime}");
        }
        let session = SessionAssets::new(store, access, None, Handle::current(), NativeInputs::ALL);
        tokio::task::spawn_blocking(move || {
            let model = FetchScript {
                calls: std::sync::atomic::AtomicUsize::new(0),
                fetches: cases.len(),
                last: Mutex::new(vec![]),
            };
            run_prompt_session(
                &model,
                &NoScripts,
                SessionInputs::new(
                    "read the files",
                    PromptLimits {
                        max_steps: cases.len() as u32 + 1,
                        max_capability_calls: 0,
                    },
                )
                .with_assets(&session),
                &[],
            )
            .0
            .unwrap();
            let messages = model.last.lock();
            for (index, (mime, kind)) in cases.iter().enumerate() {
                let text = fetch_result(&messages, index);
                let opens = *kind == TextDocument || *mime == "application/octet-stream";
                assert_eq!(text == "file contents", opens, "{mime}");
                assert_svg_fetch_guidance(mime, index + 1, text);
                let parts = messages.iter().filter_map(ModelMessage::parts).flatten();
                let native = parts
                    .filter(|part| match part {
                        ContentPart::Image { mime: shown, .. }
                        | ContentPart::File { mime: shown, .. } => shown == mime,
                        ContentPart::Text(_) | ContentPart::Audio { .. } => false,
                    })
                    .count();
                assert_eq!(
                    native,
                    match kind {
                        Image if *mime == GIF_MIME => 0,
                        Image | BinaryDocument => 1,
                        TextDocument | Audio | Video | Other => 0,
                    },
                    "{mime}"
                );
            }
        })
        .await
        .unwrap();
    }

    fn assert_svg_fetch_guidance(mime: &str, id: usize, text: &str) {
        match mime {
            "image/svg+xml" | "image/svg+xml; charset=utf-8" | "Image/SVG+XML; malformed" => {
                for guidance in [
                    "file type from the attachment inventory",
                    "If its line there says `read with asset cat`, read the SVG source that way",
                    "its contents are unverified",
                    "Titles, revisions and any other contents come only from a read of that file \
                     that succeeded: a filename, a type, a replay receipt or an earlier answer is \
                     not a read.",
                    "Fetch any earlier image again",
                    "attribute those details to that image",
                    "only if you have evidence linking the two files",
                ] {
                    assert!(text.contains(guidance), "{text}");
                }
            }
            "image/heic" | "image/svg+xml-extra" => assert_eq!(
                text,
                format!("chat-asset:{id} cannot be opened: not a type the gateway can show you.")
            ),
            _ => {}
        }
    }

    #[tokio::test]
    async fn an_svg_fetch_preserves_the_specific_refusal_without_exposing_other_assets() {
        use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
        use dekopon_model::model::{ContentPart, ModelMessage};

        let store = store(64);
        let current = access("current");
        let other = access("other");
        let missing_source = PendingAsset {
            name: "input.svg".into(),
            mime: "image/svg+xml".into(),
            size: None,
            source: None,
        };
        let foreign = PendingAsset {
            name: "other.svg".into(),
            source: Some(AssetSourceRef::Telegram {
                file_id: "other".into(),
            }),
            ..missing_source.clone()
        };
        assert_eq!(
            store
                .assets_for_access(&current, vec![missing_source], Instant::now())
                .arrived,
            [1]
        );
        register(&store, &other);
        assert_eq!(
            store
                .assets_for_access(&other, vec![foreign], Instant::now())
                .arrived,
            [2]
        );

        let session =
            SessionAssets::new(store, current, None, Handle::current(), NativeInputs::ALL);
        tokio::task::spawn_blocking(move || {
            let model = FetchScript {
                calls: Default::default(),
                fetches: 2,
                last: Mutex::new(Vec::new()),
            };
            run_prompt_session(
                &model,
                &NoScripts,
                SessionInputs::new(
                    "read the files",
                    PromptLimits {
                        max_steps: 3,
                        max_capability_calls: 0,
                    },
                )
                .with_assets(&session),
                &[],
            )
            .0
            .unwrap();
            let messages = model.last.lock();
            let missing = fetch_result(&messages, 0);
            assert!(
                missing.starts_with("chat-asset:1 cannot be opened: the gateway cannot see this file at all."),
                "{missing}"
            );
            assert_eq!(
                fetch_result(&messages, 1),
                "There is no chat-asset:2 in this conversation. The reference lines in the messages above name the ones there are."
            );
            assert!(messages.iter().filter_map(ModelMessage::parts).flatten().all(
                |part| matches!(part, ContentPart::Text(_))
            ));
        })
        .await
        .unwrap();
    }

    const SVG_SOURCE: &str = "<?xml version=\"1.0\"?>\n<!DOCTYPE svg [<!ENTITY rev \"bbbbbbbbbbbb\">]>\n<svg xmlns=\"http://www.w3.org/2000/svg\" xmlns:xlink=\"http://www.w3.org/1999/xlink\">\n<title>Title B</title>\n<desc>revision &rev;</desc>\n<script>alert(1)</script>\n<image href=\"https://example.invalid/remote.png\"/>\n</svg>\n";

    #[derive(Clone, Copy, Debug)]
    enum CatProvider {
        Absent,
        GrantedWithoutCommand,
        Denied,
        ReadsSvg,
        RefusesSvg,
    }

    struct AssetCat {
        provider: CatProvider,
        session: Arc<SessionAssets>,
        runtime: Handle,
    }

    impl AssetCat {
        fn cat(&self, content_type: &str, bytes: Vec<u8>) -> Result<String, String> {
            let svg = content_type
                .parse::<mime::Mime>()
                .is_ok_and(|parsed| parsed.type_() == mime::IMAGE);
            let reads = match self.provider {
                CatProvider::ReadsSvg => cat_reads(content_type),
                CatProvider::RefusesSvg => cat_reads(content_type) && !svg,
                CatProvider::Absent | CatProvider::GrantedWithoutCommand | CatProvider::Denied => {
                    unreachable!("never invoked")
                }
            };
            if !reads {
                return Err(format!(
                    "binary-content: asset cat refuses content type {content_type}"
                ));
            }
            if bytes.len() > 131_072 {
                return Err("too-large: asset cat exceeds 131072 decoded bytes".to_owned());
            }
            let text = String::from_utf8(bytes).map_err(|_invalid| {
                "invalid-text: asset cat requires UTF-8; no transcoding is performed".to_owned()
            })?;
            Ok(format!(
                "{}\n",
                json!({"text": text, "content_type": content_type})
            ))
        }
    }

    impl dekopon_shell::CapabilityInvoker for AssetCat {
        fn granted(&self) -> Vec<String> {
            match self.provider {
                CatProvider::ReadsSvg
                | CatProvider::RefusesSvg
                | CatProvider::GrantedWithoutCommand => {
                    vec!["asset.cat".to_owned()]
                }
                CatProvider::Denied => vec!["asset.ls".to_owned()],
                CatProvider::Absent => vec![],
            }
        }

        fn command_words(&self) -> Vec<String> {
            match self.provider {
                CatProvider::Absent | CatProvider::GrantedWithoutCommand => vec![],
                CatProvider::Denied | CatProvider::ReadsSvg | CatProvider::RefusesSvg => {
                    vec!["asset".to_owned()]
                }
            }
        }

        fn run(
            &self,
            call: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            use dekopon_agent::attachment::ChatAssetSource as _;
            use dekopon_shell::{Arg, CapabilityCallResult, RunResult, render_command};
            if !self.has_command_word(&call.word) {
                return dekopon_shell::render_run(call, None, streams);
            }
            if !self.is_granted("asset.cat") {
                return render_command(
                    streams,
                    "",
                    "dekopon-shell: asset: asset.cat isn't granted in this chat. Granted here: asset.ls. `asset --help` shows command syntax.\n".to_owned(),
                    127,
                );
            }
            let [Arg::Text(verb), Arg::Asset(number)] = call.argv.as_slice() else {
                panic!("this provider only runs `asset cat chat-asset:N`");
            };
            assert_eq!(verb, "cat");
            let input = json!({"source": format!("chat-asset:{}", number.get())});
            let resolved = match self
                .runtime
                .block_on(self.session.resolve_input(number.get()))
            {
                Ok(resolved) => resolved,
                Err(refusal) => {
                    return RunResult::Returned(CapabilityCallResult::Denied {
                        reason: format!(
                            "the gateway refused this call before it reached the broker: {}",
                            refusal.note()
                        ),
                    });
                }
            };
            let result = match self.cat(&resolved.row.content_type, resolved.blob.read().unwrap()) {
                Ok(stdout) => match render_command(streams, &stdout, String::new(), 0) {
                    RunResult::Returned(result) => result,
                    RunResult::Invoked { .. } | RunResult::NotRun(_) | RunResult::Uncertain(_) => {
                        unreachable!()
                    }
                },
                Err(error) => CapabilityCallResult::Failed {
                    error,
                    detail: None,
                },
            };
            RunResult::Invoked {
                capability: "asset.cat".to_owned(),
                input,
                secret_use: None,
                result,
            }
        }

        fn invoke(
            &self,
            proposal: dekopon_shell::CommandProposal,
            _: dekopon_shell::Streams,
            _: &dekopon_process::TreeContext,
        ) -> dekopon_shell::CapabilityCallResult {
            panic!(
                "{} runs only as the asset command word",
                proposal.capability
            )
        }
    }

    struct ToolScript {
        calls: Vec<(&'static str, serde_json::Value)>,
        made: std::sync::atomic::AtomicUsize,
        last: Mutex<Vec<dekopon_model::model::ModelMessage>>,
        tools: Mutex<Vec<dekopon_model::model::ModelTool>>,
    }

    impl ToolScript {
        fn new(calls: Vec<(&'static str, serde_json::Value)>) -> Self {
            Self {
                calls,
                made: Default::default(),
                last: Mutex::new(Vec::new()),
                tools: Mutex::new(Vec::new()),
            }
        }
    }

    impl dekopon_model::model::ChatModel for ToolScript {
        fn complete(
            &self,
            messages: &[dekopon_model::model::ModelMessage],
            tools: &[dekopon_model::model::ModelTool],
            _options: &dekopon_model::model::CompletionOptions,
            _on_event: &mut (
                     dyn FnMut(dekopon_model::TurnEvent) -> std::ops::ControlFlow<()> + Send
                 ),
        ) -> Result<dekopon_model::model::AssistantTurn, dekopon_model::error::InferenceError>
        {
            use dekopon_model::model::{AssistantTurn, ModelFunctionCall, ModelToolCall};
            let made = self.made.fetch_add(1, Ordering::Relaxed);
            *self.last.lock() = messages.to_vec();
            *self.tools.lock() = tools.to_vec();
            Ok(match self.calls.get(made) {
                Some((name, arguments)) => AssistantTurn::new(
                    None,
                    vec![ModelToolCall {
                        id: format!("call-{made}").into(),
                        kind: "function".into(),
                        function: ModelFunctionCall {
                            name: (*name).into(),
                            arguments: arguments.to_string(),
                        },
                    }],
                    None,
                ),
                None => AssistantTurn::new(Some("answered".into()), vec![], None),
            })
        }
    }

    fn tool_result(messages: &[dekopon_model::model::ModelMessage], index: usize) -> &str {
        use dekopon_model::model::ModelMessage;
        let id = format!("call-{index}");
        messages
            .iter()
            .find_map(|message| match message {
                ModelMessage::ToolResults {
                    tool_call_id,
                    content,
                } if tool_call_id.as_str() == id => Some(content.as_str()),
                ModelMessage::ToolResults { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::System { .. }
                | ModelMessage::Journal { .. } => None,
            })
            .unwrap()
    }

    fn pending(name: &str, mime: &str, size: usize) -> PendingAsset {
        PendingAsset {
            name: name.into(),
            mime: mime.into(),
            size: Some(size as u64),
            source: Some(AssetSourceRef::Telegram {
                file_id: name.into(),
            }),
        }
    }

    struct Turn {
        session: Arc<SessionAssets>,
        prompt: String,
    }

    fn svg_turn(
        store: Arc<AssetStore>,
        access: AssetAccess,
        files: Vec<(PendingAsset, Vec<u8>)>,
        reader: TextReader,
    ) -> Turn {
        let mut registered = Registered::empty();
        for (file, bytes) in files {
            registered = store.assets_for_access(&access, vec![file], Instant::now());
            drop(store.admit(&access, registered.arrived[0], &bytes).unwrap());
        }
        let note = reference_note(
            &registered,
            NativeInputs::ALL,
            reader,
            crate::transport::MAX_INBOUND_TEXT_BYTES,
        );
        Turn {
            session: Arc::new(SessionAssets::new(
                store,
                access,
                None,
                Handle::current(),
                NativeInputs::ALL,
            )),
            prompt: format!(
                "What type and title does this file have?{}\n\n{}",
                arrival_markers(&registered),
                note.text
            ),
        }
    }

    fn run_turn(
        turn: &Turn,
        provider: CatProvider,
        model: &ToolScript,
        prior: &[dekopon_model::model::ModelMessage],
    ) {
        use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
        let runtime = dekopon_agent::ShellRuntime {
            invoker: AssetCat {
                provider,
                session: Arc::clone(&turn.session),
                runtime: Handle::current(),
            },
            limits: dekopon_process::Limits::default(),
            calls: dekopon_process::CallBudget::new(8),
            threads: dekopon_test_support::shell_threads(),
        };
        run_prompt_session(
            model,
            &runtime,
            SessionInputs::new(
                &turn.prompt,
                PromptLimits {
                    max_steps: model.calls.len() as u32 + 1,
                    max_capability_calls: 8,
                },
            )
            .with_assets(&*turn.session),
            prior,
        )
        .0
        .unwrap();
    }

    fn bash(script: &str) -> (&'static str, serde_json::Value) {
        ("bash", json!({"command": script}))
    }

    fn exit_code(result: &str) -> u8 {
        result
            .rsplit_once("[exit code: ")
            .and_then(|(_, code)| code.strip_suffix(']'))
            .unwrap()
            .parse()
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clipped_text_fetch_points_to_the_file_only_with_both_command_and_grant() {
        let mut log = "line\n".repeat(10_000);
        log.replace_range(4_999 * 5..5_000 * 5, "FAIL\n");
        let turn = svg_turn(
            store(1024 * 1024),
            access("review"),
            vec![
                (pending("first.txt", "text/plain", 2), b"ok".to_vec()),
                (
                    pending("log.txt", "text/plain", log.len()),
                    log.into_bytes(),
                ),
            ],
            TextReader::AssetCat,
        );
        tokio::task::spawn_blocking(move || {
            for (provider, readable) in [
                (CatProvider::ReadsSvg, true),
                (CatProvider::Denied, false),
                (CatProvider::GrantedWithoutCommand, false),
            ] {
                let mut calls = vec![("fetch_chat_asset", json!({"id": 2}))];
                if readable {
                    calls.push(bash("asset cat chat-asset:2 | jq -r .text | grep FAIL"));
                }
                let model = ToolScript::new(calls);
                run_turn(&turn, provider, &model, &[]);
                let messages = model.last.lock();
                let preview = tool_result(&messages, 0);
                let footer = preview.lines().last().unwrap();
                assert!(
                    footer.starts_with("[incomplete: 50000 bytes, 10000 lines;"),
                    "{footer}"
                );
                assert!(!preview.contains("FAIL"));
                if readable {
                    assert!(
                        footer.contains("read it with asset cat chat-asset:2 |"),
                        "{footer}"
                    );
                    assert!(!preview.contains("unavailable"));
                    assert_eq!(tool_result(&messages, 1), "FAIL\n[exit code: 0]");
                } else {
                    assert!(
                        footer.contains("asset cat is unavailable"),
                        "{provider:?}: {footer}"
                    );
                    assert!(!preview.contains("read it with"));
                    assert!(!preview.contains("asset cat chat-asset:"));
                }
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_granted_svg_read_reaches_the_model_and_the_earlier_png_stays_unreplayed() {
        use dekopon_model::model::{
            AssistantTurn, ContentPart, ModelFunctionCall, ModelMessage, ModelToolCall,
        };
        let png = b"\x89PNG\r\n\x1a\n<title>Title A</title> revision aaaaaaaaaaaa".to_vec();
        let turn = svg_turn(
            store(1024 * 1024),
            access("replay"),
            vec![
                (pending("earlier.png", "image/png", png.len()), png),
                (
                    pending("dekopon-diagram.svg", "image/svg+xml", SVG_SOURCE.len()),
                    SVG_SOURCE.as_bytes().to_vec(),
                ),
            ],
            TextReader::AssetCat,
        );
        let prior = [
            ModelMessage::user("What is this? [gateway: attached chat-asset:1 — earlier.png]"),
            ModelMessage::Assistant {
                turn: AssistantTurn::new(
                    None,
                    vec![ModelToolCall {
                        id: "earlier-fetch".into(),
                        kind: "function".into(),
                        function: ModelFunctionCall {
                            name: "fetch_chat_asset".into(),
                            arguments: json!({"id": 1}).to_string(),
                        },
                    }],
                    None,
                ),
            },
            ModelMessage::tool(
                "earlier-fetch",
                "chat-asset:1 was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again.",
            ),
            ModelMessage::Assistant {
                turn: AssistantTurn::new(
                    Some("It is an architecture diagram.".into()),
                    vec![],
                    None,
                ),
            },
        ];
        let model = ToolScript::new(vec![bash("asset cat chat-asset:2 | head -n 60")]);
        tokio::task::spawn_blocking(move || {
            run_turn(&turn, CatProvider::ReadsSvg, &model, &prior);
            let messages = model.last.lock();
            assert!(turn.prompt.contains(
                "chat-asset:2 — dekopon-diagram.svg (image/svg+xml, 287 B) — read with `asset cat chat-asset:2` — attached to this message"
            ), "{}", turn.prompt);
            let result = tool_result(&messages, 0);
            assert_eq!(exit_code(result), 0, "{result}");
            let (stdout, _) = result.rsplit_once("[exit code: ").unwrap();
            let envelope: serde_json::Value = serde_json::from_str(stdout.trim_end()).unwrap();
            assert_eq!(
                envelope,
                json!({"text": SVG_SOURCE, "content_type": "image/svg+xml"})
            );
            let prompt = serde_json::to_string(&*messages).unwrap();
            assert!(prompt.contains("Title B"));
            for earlier in ["Title A", "aaaaaaaaaaaa"] {
                assert!(!prompt.contains(earlier), "{prompt}");
            }
            assert!(
                messages
                    .iter()
                    .filter_map(ModelMessage::parts)
                    .flatten()
                    .all(|part| matches!(part, ContentPart::Text(_)))
            );
            let tools = model.tools.lock();
            let script = tools.iter().find(|tool| tool.name == "bash").unwrap();
            assert!(
                script
                    .description
                    .contains("Name and type come from the list, contents only from a read that succeeded."),
                "{}",
                script.description
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_svg_read_reaches_the_model_in_every_pipeline_form_without_content() {
        let forms = [
            ("asset cat chat-asset:1 | head -n 60", true),
            ("asset cat chat-asset:1", false),
            (
                "set -o pipefail\nasset cat chat-asset:1 | head -n 60",
                false,
            ),
        ];
        for (provider, reader, line, refusal) in [
            (
                CatProvider::Absent,
                TextReader::Absent,
                "not readable here; a command can take it as chat-asset:1",
                "dekopon-shell: asset: command not found",
            ),
            (
                CatProvider::Denied,
                TextReader::Absent,
                "not readable here; a command can take it as chat-asset:1",
                "dekopon-shell: asset: asset.cat isn't granted in this chat. Granted here: asset.ls. `asset --help` shows command syntax.",
            ),
            (
                CatProvider::RefusesSvg,
                TextReader::AssetCat,
                "read with `asset cat chat-asset:1`",
                "asset.cat: failed: binary-content: asset cat refuses content type image/svg+xml",
            ),
        ] {
            let turn = svg_turn(
                store(1024 * 1024),
                access("refused"),
                vec![(
                    pending("dekopon-diagram.svg", "image/svg+xml", SVG_SOURCE.len()),
                    SVG_SOURCE.as_bytes().to_vec(),
                )],
                reader,
            );
            assert!(turn.prompt.contains(line), "{provider:?}: {}", turn.prompt);
            let model = ToolScript::new(forms.iter().map(|(script, _)| bash(script)).collect());
            let results = tokio::task::spawn_blocking(move || {
                run_turn(&turn, provider, &model, &[]);
                let messages = model.last.lock();
                (0..forms.len())
                    .map(|index| tool_result(&messages, index).to_owned())
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap();
            for (result, (script, exits_zero)) in results.iter().zip(forms) {
                assert!(result.contains(refusal), "{provider:?} {script}: {result}");
                assert_eq!(
                    exit_code(result) == 0,
                    exits_zero,
                    "{provider:?} {script}: {result}"
                );
                assert!(
                    !result.contains("Title B"),
                    "{provider:?} {script}: {result}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_failed_read_shows_its_file_line_and_refusal_and_no_content() {
        let svg = || {
            (
                pending("dekopon-diagram.svg", "image/svg+xml", SVG_SOURCE.len()),
                SVG_SOURCE.as_bytes().to_vec(),
            )
        };
        let invalid = vec![b'<', 0xff, 0xfe, b'>'];
        let oversized = vec![b'a'; 131_073];
        for (case, files, reclaimed, line, refusal) in [
            (
                "reclaimed",
                vec![svg()],
                true,
                "chat-asset:1 — dekopon-diagram.svg (image/svg+xml, 287 B) — read with `asset cat chat-asset:1`",
                "asset: denied: the gateway refused this call before it reached the broker: the attachment's bytes could not be read",
            ),
            (
                "invalid UTF-8",
                vec![(
                    pending("broken.svg", "image/svg+xml", invalid.len()),
                    invalid.clone(),
                )],
                false,
                "chat-asset:1 — broken.svg (image/svg+xml, 4 B) — read with `asset cat chat-asset:1`",
                "asset.cat: failed: invalid-text: asset cat requires UTF-8; no transcoding is performed",
            ),
            (
                "over the cap",
                vec![(
                    pending("large.svg", "image/svg+xml", oversized.len()),
                    oversized.clone(),
                )],
                false,
                "read with `asset cat chat-asset:1`",
                "asset.cat: failed: too-large: asset cat exceeds 131072 decoded bytes",
            ),
            (
                "image/heic",
                vec![(pending("photo.heic", "image/heic", 4), b"heic".to_vec())],
                false,
                "chat-asset:1 — photo.heic (image/heic, 4 B) — not readable here; a command can take it as chat-asset:1",
                "asset.cat: failed: binary-content: asset cat refuses content type image/heic",
            ),
        ] {
            let store = store(1024 * 1024);
            let access = access("failed");
            let turn = svg_turn(
                Arc::clone(&store),
                access.clone(),
                files,
                TextReader::AssetCat,
            );
            if reclaimed {
                reclaim(&store, &access, 1);
            }
            assert!(turn.prompt.contains(line), "{case}: {}", turn.prompt);
            let model = ToolScript::new(vec![bash("asset cat chat-asset:1")]);
            let result = tokio::task::spawn_blocking(move || {
                run_turn(&turn, CatProvider::ReadsSvg, &model, &[]);
                tool_result(&model.last.lock(), 0).to_owned()
            })
            .await
            .unwrap();
            assert!(result.contains(refusal), "{case}: {result}");
            assert_ne!(exit_code(&result), 0, "{case}: {result}");
            for content in ["\"text\"", "Title B", "aaaa"] {
                assert!(!result.contains(content), "{case}: {result}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn asset_cat_reads_a_text_file_the_chat_gave_no_type_and_refuses_a_binary_one() {
        const TEXT: &str = "first — second → third\n";
        const REFUSED: &str = "asset.cat: failed: binary-content: asset cat refuses content type application/octet-stream";
        for (name, bytes, refusal) in [
            ("notes.txt", TEXT.as_bytes(), None),
            ("job.py", TEXT.as_bytes(), None),
            ("main.ts", TEXT.as_bytes(), None),
            ("fix.diff", TEXT.as_bytes(), None),
            ("noise.bin", &b"\x9c\xff\x13\xfe"[..], Some(REFUSED)),
        ] {
            let turn = svg_turn(
                store(1024),
                access("untyped"),
                vec![(
                    pending(name, "application/octet-stream", bytes.len()),
                    bytes.to_vec(),
                )],
                TextReader::AssetCat,
            );
            let model = ToolScript::new(vec![bash("asset cat chat-asset:1")]);
            let result = tokio::task::spawn_blocking(move || {
                run_turn(&turn, CatProvider::ReadsSvg, &model, &[]);
                tool_result(&model.last.lock(), 0).to_owned()
            })
            .await
            .unwrap();
            match refusal {
                Some(refusal) => assert!(result.contains(refusal), "{name}: {result}"),
                None => {
                    let (stdout, _) = result.rsplit_once("[exit code: 0]").expect(name);
                    let envelope: serde_json::Value =
                        serde_json::from_str(stdout.trim_end()).unwrap();
                    assert_eq!(envelope["text"], TEXT, "{name}");
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn another_conversations_svg_has_no_line_here_and_no_read() {
        let other = access("other");
        let store = store(1024 * 1024);
        for name in ["first.svg", "foreign.svg"] {
            let id = store
                .assets_for_access(
                    &other,
                    vec![pending(name, "image/svg+xml", SVG_SOURCE.len())],
                    Instant::now(),
                )
                .arrived[0];
            drop(store.admit(&other, id, SVG_SOURCE.as_bytes()).unwrap());
        }
        let turn = svg_turn(
            store,
            access("current"),
            vec![(pending("mine.txt", "text/plain", 2), b"hi".to_vec())],
            TextReader::AssetCat,
        );
        assert!(!turn.prompt.contains("chat-asset:2"), "{}", turn.prompt);
        assert!(!turn.prompt.contains("foreign.svg"), "{}", turn.prompt);
        let model = ToolScript::new(vec![
            bash("asset cat chat-asset:2"),
            ("fetch_chat_asset", json!({"id": 2})),
        ]);
        let (read, fetched) = tokio::task::spawn_blocking(move || {
            run_turn(&turn, CatProvider::ReadsSvg, &model, &[]);
            let messages = model.last.lock();
            (
                tool_result(&messages, 0).to_owned(),
                tool_result(&messages, 1).to_owned(),
            )
        })
        .await
        .unwrap();
        assert!(
            read.contains("asset: denied: the gateway refused this call before it reached the broker: the conversation has no attachment with that number"),
            "{read}"
        );
        assert_ne!(exit_code(&read), 0, "{read}");
        assert_eq!(
            fetched,
            "There is no chat-asset:2 in this conversation. The reference lines in the messages above name the ones there are."
        );
        assert!(!read.contains("Title B") && !fetched.contains("Title B"));
    }

    fn fetch_result(messages: &[dekopon_model::model::ModelMessage], index: usize) -> &str {
        use dekopon_model::model::ModelMessage;
        let id = format!("fetch-{index}");
        messages
            .iter()
            .find_map(|message| match message {
                ModelMessage::ToolResults {
                    tool_call_id,
                    content,
                } if tool_call_id.as_str() == id => Some(content.as_str()),
                ModelMessage::ToolResults { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::System { .. }
                | ModelMessage::Journal { .. } => None,
            })
            .unwrap()
    }

    struct OneByteFetcher;

    impl AssetFetcher for OneByteFetcher {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, crate::transport::TransportError>>
        {
            Box::pin(async { Ok(vec![9]) })
        }
    }

    pub(super) struct FetchScript {
        pub(super) calls: std::sync::atomic::AtomicUsize,
        pub(super) fetches: usize,
        pub(super) last: Mutex<Vec<dekopon_model::model::ModelMessage>>,
    }

    impl dekopon_model::model::ChatModel for FetchScript {
        fn complete(
            &self,
            messages: &[dekopon_model::model::ModelMessage],
            _tools: &[dekopon_model::model::ModelTool],
            _options: &dekopon_model::model::CompletionOptions,
            _on_event: &mut (
                     dyn FnMut(dekopon_model::TurnEvent) -> std::ops::ControlFlow<()> + Send
                 ),
        ) -> Result<dekopon_model::model::AssistantTurn, dekopon_model::error::InferenceError>
        {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            if call == self.fetches {
                *self.last.lock() = messages.to_vec();
                Ok(dekopon_model::model::AssistantTurn::new(
                    Some("seen".into()),
                    vec![],
                    None,
                ))
            } else {
                Ok(dekopon_model::model::AssistantTurn::new(
                    None,
                    vec![dekopon_model::model::ModelToolCall {
                        id: format!("fetch-{call}").into(),
                        kind: "function".into(),
                        function: dekopon_model::model::ModelFunctionCall {
                            name: "fetch_chat_asset".into(),
                            arguments: json!({"id": call + 1}).to_string(),
                        },
                    }],
                    None,
                ))
            }
        }
    }

    pub(crate) struct NoScripts;

    impl dekopon_agent::prompt::ScriptRuntime for NoScripts {
        fn run_script(&self, _: &str, _participant: Option<&str>) -> dekopon_shell::ScriptOutcome {
            panic!("this model only fetches chat assets")
        }
        fn capability_calls_used(&self) -> u32 {
            0
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_crossing_fetch_preserves_the_real_store_images_at_both_retention_budgets() {
        use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
        use dekopon_model::model::ContentPart;
        use tracing_subscriber::prelude::*;

        for budget in [40 * 1024 * 1024, 64 * 1024 * 1024] {
            let store = store(budget);
            let access = access("crossing");
            let ids: Vec<_> = (1..=8).map(|_| register(&store, &access)).collect();
            for (index, id) in ids.iter().enumerate() {
                drop(
                    store
                        .admit(&access, *id, &vec![(index + 1) as u8; 5 * 1024 * 1024])
                        .unwrap(),
                );
            }
            let crossing_id = store
                .assets_for_access(
                    &access,
                    vec![PendingAsset {
                        name: "ninth.png".into(),
                        mime: "image/png".into(),
                        size: Some(1),
                        source: Some(AssetSourceRef::Telegram {
                            file_id: "ninth".into(),
                        }),
                    }],
                    Instant::now(),
                )
                .arrived[0];
            assert_eq!(crossing_id, 9);
            let session = SessionAssets::new(
                store,
                access,
                Some(Arc::new(OneByteFetcher)),
                Handle::current(),
                NativeInputs::ALL,
            );
            tokio::task::spawn_blocking(move || {
                let capture = dekopon_test_support::CaptureLayer::workspace();
                let _guard = tracing_subscriber::registry()
                    .with(capture.clone())
                    .set_default();
                let model = FetchScript {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                    fetches: 9,
                    last: Mutex::new(vec![]),
                };
                run_prompt_session(
                    &model,
                    &NoScripts,
                    SessionInputs::new(
                        "show each photo",
                        PromptLimits {
                            max_steps: 11,
                            max_capability_calls: 0,
                        },
                    )
                    .with_assets(&session),
                    &[],
                )
                .0
                .unwrap();
                let last = model.last.lock();
                let images: Vec<_> = last
                    .iter()
                    .filter_map(|message| message.parts())
                    .flatten()
                    .filter_map(|part| match part {
                        ContentPart::Image { data, .. } => {
                            Some(data.read().expect("previous image remains resident"))
                        }
                        ContentPart::Text(_)
                        | ContentPart::File { .. }
                        | ContentPart::Audio { .. } => None,
                    })
                    .collect();
                assert_eq!(images.len(), 8);
                assert!(
                    !last
                        .iter()
                        .filter_map(|message| message.content())
                        .any(|text| text.contains("was released from disk retention"))
                );
                for (index, image) in images.iter().enumerate() {
                    assert_eq!(image.len(), 5 * 1024 * 1024);
                    assert!(image.iter().all(|byte| *byte == (index + 1) as u8));
                }
                let refusal = last
                    .iter()
                    .filter(|message| message.role() == "tool")
                    .filter_map(|message| message.content())
                    .find(|text| text.contains("chat-asset:9"))
                    .expect("crossing ID appears in the tool response");
                assert!(
                    refusal.contains(if budget == 40 * 1024 * 1024 {
                        "unavailable"
                    } else {
                        "will not be shown"
                    }),
                    "{refusal}"
                );
                assert_eq!(
                    capture
                        .events_where(
                            "dekopon_agent::audit",
                            &[("audit.event", "agent.asset.refused"), ("asset.id", "9")]
                        )
                        .len(),
                    1
                );
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_text_fetch_cannot_cross_the_model_request_byte_limit() {
        use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
        use tracing_subscriber::prelude::*;

        let store = store(64 * 1024 * 1024);
        let access = access("text-crossing");
        let ids: Vec<_> = (1..=8).map(|_| register(&store, &access)).collect();
        for (index, id) in ids.iter().enumerate() {
            drop(
                store
                    .admit(&access, *id, &vec![(index + 1) as u8; 5 * 1024 * 1024])
                    .unwrap(),
            );
        }
        let text_id = store
            .assets_for_access(
                &access,
                vec![PendingAsset {
                    name: "note.txt".into(),
                    mime: "text/plain".into(),
                    size: Some(1),
                    source: Some(AssetSourceRef::Telegram {
                        file_id: "note".into(),
                    }),
                }],
                Instant::now(),
            )
            .arrived[0];
        assert_eq!(text_id, 9);
        drop(store.admit(&access, text_id, b"x").unwrap());
        let session = SessionAssets::new(store, access, None, Handle::current(), NativeInputs::ALL);
        tokio::task::spawn_blocking(move || {
            let capture = dekopon_test_support::CaptureLayer::workspace();
            let _guard = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let model = FetchScript {
                calls: std::sync::atomic::AtomicUsize::new(0),
                fetches: 9,
                last: Mutex::new(vec![]),
            };
            run_prompt_session(
                &model,
                &NoScripts,
                SessionInputs::new(
                    "show the note",
                    PromptLimits {
                        max_steps: 11,
                        max_capability_calls: 0,
                    },
                )
                .with_assets(&session),
                &[],
            )
            .0
            .unwrap();
            let last = model.last.lock();
            assert_eq!(
                last.iter()
                    .filter_map(|message| message.parts())
                    .flatten()
                    .filter(|part| matches!(part, dekopon_model::model::ContentPart::Image { .. }))
                    .count(),
                8
            );
            let refusal = last
                .iter()
                .filter(|message| message.role() == "tool")
                .filter_map(|message| message.content())
                .find(|text| text.contains("chat-asset:9"))
                .expect("the unseen text ID is reported");
            assert!(refusal.contains("will not be shown"), "{refusal}");
            assert!(!last.iter().any(|message| message.content() == Some("x")));
            assert_eq!(
                capture
                    .events_where(
                        "dekopon_agent::audit",
                        &[("audit.event", "agent.asset.refused"), ("asset.id", "9")]
                    )
                    .len(),
                1
            );
        })
        .await
        .unwrap();
    }

    pub(crate) fn durable_window() -> crate::config::MemoryWindow {
        crate::config::MemoryWindow {
            level: crate::config::MemoryLevel::Thread,
            idle_timeout: Duration::from_secs(3600),
            limits: dekopon_agent::prompt::HistoryLimits {
                max_turns: 8,
                max_bytes: 65536,
            },
            forget_after: Duration::from_secs(3600),
        }
    }

    fn journal_inventory(
        journal: &crate::memory::journal::Journal,
        access: &AssetAccess,
        inventory: &[AssetRef],
        at: SystemTime,
    ) {
        let grant = if *access.key.grant == test_grant().hex() {
            test_grant()
        } else {
            other_grant()
        };
        let stem = access.key.conversation.journal_stem();
        journal
            .append(
                &stem,
                &crate::memory::journal::Entry {
                    at,
                    grant: &grant,
                    captured: &crate::tests::captured("file", Some("seen")),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory,
                    next_asset_id: access.next_asset_id(),
                },
            )
            .unwrap();
        journal.maintain(&stem, at, access.next_asset_id(), &mut |_| {});
    }

    fn generated_row(store: &AssetStore, access: &AssetAccess) -> u64 {
        let id = register(store, access);
        row_mut(&mut store.entries.lock(), &access.key, id)
            .unwrap()
            .asset
            .source = Some(AssetSourceRef::Generated {
            capability: "asset.attach".into(),
            invocation: "invocation".into(),
            derivation: None,
        });
        id
    }

    struct Journaled {
        directory: tempfile::TempDir,
        journal: crate::memory::journal::Journal,
        store: AssetStore,
    }

    impl Journaled {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let journal = crate::memory::journal::Journal::open(
                &directory.path().join("journal"),
                Duration::from_secs(3600),
            )
            .unwrap();
            let store = Self::attach(directory.path(), &journal);
            Self {
                directory,
                journal,
                store,
            }
        }

        fn attach(
            directory: &std::path::Path,
            journal: &crate::memory::journal::Journal,
        ) -> AssetStore {
            let store = AssetStore::with_retention(8, Duration::from_secs(3600), 64)
                .with_storage(&directory.join("assets"))
                .unwrap();
            store.attach_journal(journal).unwrap();
            store
        }

        fn path(&self, access: &AssetAccess) -> std::path::PathBuf {
            let stem = access.key.conversation.journal_stem();
            self.directory
                .path()
                .join("journal")
                .join(format!("{stem}.jsonl"))
        }

        fn file(&self, access: &AssetAccess, bytes: &[u8], at: SystemTime) {
            let id = register(&self.store, access);
            drop(self.store.admit(access, id, bytes).unwrap());
            let mut inventory = self.store.inventory(access);
            inventory.retain(|asset| asset.id == id);
            journal_inventory(&self.journal, access, &inventory, at);
        }

        fn age(&self, access: &AssetAccess) {
            std::fs::File::options()
                .write(true)
                .open(self.path(access))
                .unwrap()
                .set_modified(SystemTime::now() - Duration::from_secs(7200))
                .unwrap();
        }

        fn maintain(&self, access: &AssetAccess) {
            self.journal.maintain(
                &access.key.conversation.journal_stem(),
                SystemTime::now(),
                access.next_asset_id(),
                &mut |_| {},
            );
        }

        fn stored(&self) -> Vec<Vec<u8>> {
            let mut files: Vec<_> = std::fs::read_dir(self.directory.path().join("assets/blobs"))
                .unwrap()
                .map(|entry| std::fs::read(entry.unwrap().path()).unwrap())
                .collect();
            files.sort();
            files
        }

        fn room_message(&self, access: &AssetAccess, ts: &str, inventory: &[AssetRef]) {
            self.journal
                .append(
                    &access.key.conversation.journal_stem(),
                    &crate::memory::journal::Entry {
                        at: SystemTime::now(),
                        grant: &test_grant(),
                        captured: &crate::tests::captured("room", Some("seen")),
                        room_message: Some(crate::memory::record::RoomMessage {
                            author: dekopon_core::Subject::slack_user("T1", "U1").unwrap(),
                            message_id: ts.to_owned(),
                            native_root: ts.to_owned(),
                            others: Vec::new(),
                        }),
                        plan: None,
                        attachments: Default::default(),
                        arrivals: &[],
                        inventory,
                        next_asset_id: 1,
                    },
                )
                .unwrap()
                .unwrap();
        }

        fn adopt(&self, from: &AssetAccess, into: &AssetAccess) -> usize {
            self.journal
                .adopt(
                    &from.key.conversation.journal_stem(),
                    &into.key.conversation.journal_stem(),
                    |_| true,
                    &mut |_| {},
                )
                .unwrap()
                .copied
        }
    }

    fn reclaim_failures(capture: &dekopon_test_support::CaptureLayer) -> usize {
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.asset.reclaim.failed")],
            )
            .len()
    }

    #[tokio::test]
    async fn a_published_removal_is_not_refused_when_the_directory_cannot_sync() {
        use std::os::unix::fs::PermissionsExt as _;

        if crate::current_uid() == 0 {
            return;
        }
        let world = Journaled::new();
        let (capture, _guard) = crate::tests::capture_spans();
        let owner = access("drafts");
        let id = register(&world.store, &owner);
        let mut inventory = world.store.inventory(&owner);
        let turn = session(Arc::new(world.store), owner.clone());
        let directory = world.directory.path().join("assets");
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o300)).unwrap();
        let removal = turn.remove(id);
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        let reopened = AssetStore::new(1, Duration::ZERO)
            .with_storage(&directory)
            .unwrap();
        reopened
            .retention
            .lock()
            .exclude_removed(&owner.key.conversation.journal_stem(), &mut inventory);
        assert!(inventory.is_empty());
        removal.unwrap();
        assert!(turn.store.inventory(&owner).is_empty());
        let warnings = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("message", "gateway.asset.removal.unsynced"),
                ("error.kind", "PermissionDenied"),
            ],
        );
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].field("error").is_some());
    }

    #[tokio::test]
    async fn an_empty_inventory_keeps_the_highest_removal_until_saved() {
        let world = Journaled::new();
        let owner = room_participants("drafts").0;
        let stem = owner.key.conversation.journal_stem();
        let pending = |store: &AssetStore| {
            store
                .retention
                .lock()
                .removed_ids(&stem)
                .collect::<Vec<_>>()
        };
        let last = FIRST_ROOM_ASSET_ID + 1;
        let now = SystemTime::now();
        journal_inventory(&world.journal, &owner, &[], now);
        let turn = session(Arc::new(world.store), owner.clone());
        let inventory = TurnInventory::open(&turn.store, &stem);
        for id in FIRST_ROOM_ASSET_ID..=last {
            assert_eq!(register(&turn.store, &owner), id);
            turn.remove(id).unwrap();
        }
        journal_inventory(&world.journal, &owner, &[], now);
        inventory.close();
        assert_eq!(pending(&turn.store), [last]);
        drop(turn);

        let store = Journaled::attach(world.directory.path(), &world.journal);
        let records = world
            .journal
            .record_snapshot(&stem, true)
            .unwrap()
            .unwrap()
            .records;
        assert_eq!(records[1].header.next_asset_id, last + 1);
        let forget = |index: usize| {
            world
                .journal
                .forget(
                    &stem,
                    &std::collections::BTreeSet::from([records[index].header.turn]),
                    &mut |_| {},
                )
                .unwrap();
        };
        forget(1);
        assert_eq!(pending(&store), [last]);
        drop(store);
        for _ in 0..2 {
            let store = Journaled::attach(world.directory.path(), &world.journal);
            let fresh = room_participants("drafts").0;
            store.restore(
                &fresh,
                Vec::new(),
                records[0].header.next_asset_id,
                Instant::now(),
            );
            assert_eq!(fresh.next_asset_id(), last + 1);
            let other = room_participants("copy").0;
            store.restore(&other, Vec::new(), 1, Instant::now());
            assert_eq!(other.next_asset_id(), FIRST_ROOM_ASSET_ID);
        }
        let store = Journaled::attach(world.directory.path(), &world.journal);
        journal_inventory(&world.journal, &owner, &[], now);
        forget(0);
        assert!(pending(&store).is_empty());
    }

    #[tokio::test]
    async fn a_helper_removal_survives_a_stale_inventory_saved_after_it() {
        let world = Journaled::new();
        let owner = access("parent");
        let other = access("other");
        let now = SystemTime::now();
        world.file(&owner, b"aaa", now);
        world.file(&other, b"bbb", now);
        let stale = world.store.inventory(&owner);
        let parent = session(Arc::new(world.store), owner.clone());
        let helper = parent.helper(&crate::tests::image_model(), CancelSignal::never());
        let arg = dekopon_shell::Arg::Asset(1u64.try_into().unwrap());
        helper.accept(
            parent.select(&[arg]).await.unwrap(),
            &mut SharedFiles::new(),
        );
        helper.remove(1).unwrap();
        journal_inventory(&world.journal, &owner, &stale, now);
        drop(helper);
        drop(parent);

        let store = Journaled::attach(world.directory.path(), &world.journal);
        let owner = access("parent");
        let other = access("other");
        for access in [&owner, &other] {
            let recalled = world
                .journal
                .recall(
                    &access.key.conversation.journal_stem(),
                    &crate::memory::journal::records::Audience::Grant(test_grant()),
                    durable_window(),
                    now,
                )
                .unwrap();
            store.restore(
                access,
                recalled.assets,
                recalled.next_asset_id,
                Instant::now(),
            );
        }
        assert!(store.inventory(&owner).is_empty());
        assert_eq!(register(&store, &owner), 2);
        assert_eq!(
            store
                .pin(&other, 1, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"bbb"
        );
    }

    #[test]
    fn a_turn_reclaims_its_files_while_another_conversation_is_unreadable() {
        let (capture, _guard) = crate::tests::capture_spans();
        let world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        let now = SystemTime::now();
        world.file(&first, b"aaa", now);
        world.file(&second, b"bbb", now);
        std::fs::write(world.path(&second), b"{broken\n").unwrap();
        journal_inventory(&world.journal, &first, &[], now + Duration::from_secs(7200));
        assert_eq!(world.stored(), [b"bbb"]);
        assert_eq!(reclaim_failures(&capture), 0);
    }

    #[test]
    fn a_file_only_another_conversation_names_survives_every_turn() {
        let world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        let now = SystemTime::now();
        world.file(&second, b"bbb", now);
        for turn in 0..3 {
            let at = now + Duration::from_secs(7200 * turn);
            world.file(&first, format!("a{turn}").as_bytes(), at);
            assert!(world.stored().contains(&b"bbb".to_vec()));
        }
        assert!(!world.stored().contains(&b"a0".to_vec()));
    }

    #[test]
    fn forgetting_turns_reclaims_the_files_they_named() {
        let world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        world.file(&first, b"aaa", SystemTime::now());
        world.file(&second, b"bbb", SystemTime::now());
        let stem = first.key.conversation.journal_stem();
        let turns = world
            .journal
            .record_snapshot(&stem, true)
            .unwrap()
            .unwrap()
            .records
            .iter()
            .map(|head| head.header.turn)
            .collect();
        world.journal.forget(&stem, &turns, &mut |_| {}).unwrap();
        assert_eq!(world.stored(), [b"bbb"]);
    }

    #[test]
    fn the_age_sweep_reclaims_the_files_of_another_conversation() {
        let world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        world.file(&first, b"aaa", SystemTime::now());
        world.file(&second, b"bbb", SystemTime::now());
        world.age(&second);
        world.maintain(&first);
        assert_eq!(world.stored(), [b"aaa"]);
    }

    #[test]
    fn the_agent_cap_reclaims_the_files_of_cut_and_corrupt_conversations() {
        for corrupt in [false, true] {
            let mut world = Journaled::new();
            let (first, second) = (access("first"), access("second"));
            let now = SystemTime::now();
            world.file(&second, b"bbb", now - Duration::from_secs(60));
            world.file(&first, b"aaa", now);
            if corrupt {
                std::fs::write(world.path(&second), b"{broken\n").unwrap();
            }
            let cap = std::fs::metadata(world.path(&first)).unwrap().len();
            world.journal.agent_bytes.insert("reviewer".to_owned(), cap);
            world.maintain(&first);
            assert!(!world.path(&second).exists());
            assert_eq!(world.stored(), [b"aaa"]);
        }
    }

    #[test]
    fn the_agent_cap_inside_a_room_move_reclaims_the_files_it_cuts() {
        let mut world = Journaled::new();
        let (from, into, cut) = (access("from"), access("into"), access("cut"));
        world.file(&cut, b"ccc", SystemTime::now() - Duration::from_secs(60));
        world.room_message(&from, "1700000000.000001", &[]);
        let room = std::fs::metadata(world.path(&from)).unwrap().len();
        world
            .journal
            .agent_bytes
            .insert("reviewer".to_owned(), room * 2 + 64);
        assert_eq!(world.adopt(&from, &into), 1);
        assert!(!world.path(&cut).exists());
        assert!(world.path(&into).exists());
        assert!(world.stored().is_empty());
    }

    #[test]
    fn a_room_move_reclaims_a_file_its_new_order_no_longer_names() {
        let world = Journaled::new();
        let from = access("from");
        let into = AssetAccess::one_shot(access("into").key.conversation, String::new());
        let id = register(&world.store, &into);
        drop(world.store.admit(&into, id, b"bbb").unwrap());
        let inventory = world.store.inventory(&into);
        world.room_message(&into, "1700000000.000003", &inventory);
        world.room_message(&into, "1700000000.000001", &[]);
        world.room_message(&from, "1700000000.000002", &[]);
        assert_eq!(world.stored(), [b"bbb"]);
        assert_eq!(world.adopt(&from, &into), 1);
        assert!(world.stored().is_empty());
    }

    #[test]
    fn a_room_move_that_resets_a_corrupt_destination_reclaims_its_files() {
        let world = Journaled::new();
        let (from, into) = (access("from"), access("into"));
        world.file(&from, b"aaa", SystemTime::now());
        world.file(&into, b"bbb", SystemTime::now());
        std::fs::write(world.path(&into), b"{broken\n").unwrap();
        assert_eq!(world.adopt(&from, &into), 0);
        assert_eq!(world.stored(), [b"aaa"]);
    }

    #[test]
    fn an_unreadable_file_keeps_its_references_while_the_others_are_reconciled() {
        let (capture, _guard) = crate::tests::capture_spans();
        let world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        world.file(&first, b"aaa", SystemTime::now());
        world.file(&second, b"bbb", SystemTime::now());
        world.age(&second);
        std::fs::remove_file(world.path(&first)).unwrap();
        std::fs::create_dir(world.path(&first)).unwrap();
        world.maintain(&first);
        assert_eq!(world.stored(), [b"aaa"]);
        assert_eq!(reclaim_failures(&capture), 1);
    }

    #[test]
    fn a_restart_reclaims_what_a_cut_left_before_its_files_were_reconciled() {
        let mut world = Journaled::new();
        let (first, second) = (access("first"), access("second"));
        world.file(&first, b"aaa", SystemTime::now());
        world.file(&second, b"bbb", SystemTime::now());
        world.age(&second);
        world.store = AssetStore::with_retention(8, Duration::from_secs(3600), 64);
        world.maintain(&first);
        assert!(!world.path(&second).exists());
        assert_eq!(world.stored().len(), 2);
        world.store = Journaled::attach(world.directory.path(), &world.journal);
        assert_eq!(world.stored(), [b"aaa"]);
    }

    #[test]
    fn a_full_budget_evicts_the_oldest_inbound_file_before_any_generated_file() {
        let store = store(9);
        let access = access("ordering");
        let generated = generated_row(&store, &access);
        drop(store.admit(&access, generated, b"gen").unwrap());
        let oldest = register(&store, &access);
        drop(store.admit(&access, oldest, b"old").unwrap());
        let newest = register(&store, &access);
        drop(store.admit(&access, newest, b"new").unwrap());
        let incoming = register(&store, &access);
        drop(store.admit(&access, incoming, b"inc").unwrap());
        assert_eq!(
            store.pin(&access, oldest, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert!(
            store
                .pin(&access, generated, Recency::Keep)
                .unwrap()
                .is_some()
        );
        assert!(store.pin(&access, newest, Recency::Keep).unwrap().is_some());
        let pinned = store.pin(&access, newest, Recency::Keep).unwrap();
        let next = register(&store, &access);
        drop(store.admit(&access, next, b"nxt").unwrap());
        assert_eq!(
            store.pin(&access, incoming, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert_eq!(pinned.unwrap().read().unwrap(), b"new");
    }

    #[test]
    fn restart_recovers_a_journaled_upload_before_discarding_pending_bindings() {
        let directory = tempfile::tempdir().unwrap();
        let journal_path = directory.path().join("journal");
        let journal =
            crate::memory::journal::Journal::open(&journal_path, Duration::from_secs(3600))
                .unwrap();
        let path = directory.path().join("assets");
        let access = access("interrupted");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 9)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let id = register(&store, &access);
        drop(store.admit(&access, id, b"aaa").unwrap());
        let inventory = store.inventory(&access);
        let uncommitted = register(&store, &access);
        drop(store.admit(&access, uncommitted, b"bbb").unwrap());
        let generated = generated_row(&store, &access);
        drop(store.admit(&access, generated, b"gen").unwrap());
        assert_eq!(store.retention.lock().bytes, 9);
        drop(store);
        journal_inventory(&journal, &access, &inventory, SystemTime::now());
        drop(journal);
        let journal =
            crate::memory::journal::Journal::open(&journal_path, Duration::from_secs(3600))
                .unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &access,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert_eq!(
            store
                .pin(&access, id, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
        assert_eq!(store.retention.lock().bytes, 3);
        assert_eq!(std::fs::read_dir(path.join("blobs")).unwrap().count(), 1);
    }

    #[test]
    fn another_chat_can_take_its_delivery_notice_during_a_resident_pin() {
        use std::sync::mpsc::sync_channel;

        let directory = tempfile::tempdir().unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(directory.path())
            .unwrap();
        let first = access("pin");
        let second = access("notice");
        let id = register(&store, &first);
        drop(store.admit(&first, id, b"aaa").unwrap());
        register(&store, &second);
        let notice = UndeliveredFiles {
            failed: vec!["report.txt".into()],
            unconfirmed: vec![],
        };
        store.keep_undelivered_files(&second, notice.clone());

        std::thread::scope(|scope| {
            let (paused, ready) = sync_channel(1);
            let (release, resume) = sync_channel(1);
            store.retention.lock().before_recency_save = Some((paused, resume));
            let pin = scope.spawn(|| store.pin(&first, id, Recency::Touch));
            ready.recv_timeout(Duration::from_secs(3)).unwrap();

            let (send, received) = sync_channel(1);
            let store = &store;
            let reader = scope.spawn(move || {
                let taken = store.take_undelivered_files(&second);
                let again = store.take_undelivered_files(&second);
                send.send((taken, again)).unwrap();
            });
            let result = received.recv_timeout(Duration::from_secs(3));
            release.send(()).unwrap();
            reader.join().unwrap();
            let blob = pin.join().unwrap().unwrap().unwrap();
            assert_eq!(blob.read().unwrap(), b"aaa");
            assert_eq!(
                result.expect("notice waited for the pin"),
                (Some(notice), None)
            );
        });
    }

    #[test]
    fn unchanged_index_state_does_not_replace_the_file_but_recency_does() {
        use std::os::unix::fs::MetadataExt as _;
        let directory = tempfile::tempdir().unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(directory.path())
            .unwrap();
        let access = access("unchanged-index");
        let id = register(&store, &access);
        drop(store.admit(&access, id, b"aaa").unwrap());
        let index = std::fs::File::open(directory.path().join("index.json")).unwrap();
        let before = index.metadata().unwrap().ino();
        store.retention.lock().sweep();
        assert_eq!(
            std::fs::metadata(directory.path().join("index.json"))
                .unwrap()
                .ino(),
            before
        );
        drop(store.pin(&access, id, Recency::Touch).unwrap());
        assert_ne!(
            std::fs::metadata(directory.path().join("index.json"))
                .unwrap()
                .ino(),
            before
        );
    }

    #[test]
    fn a_written_upload_survives_failed_reconciliation_cleanup_and_restart() {
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let directory = tempfile::tempdir().unwrap();
        let journal_path = directory.path().join("journal");
        let asset_path = directory.path().join("assets");
        let journal =
            crate::memory::journal::Journal::open(&journal_path, Duration::from_secs(3600))
                .unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(&asset_path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let access = access("written");
        let pending = store.publication(&access).unwrap();
        let id = register(&store, &access);
        drop(store.admit(&access, id, b"aaa").unwrap());
        let blocked = asset_path.join("index.pending");
        std::fs::create_dir(&blocked).unwrap();
        assert!(matches!(
            journal.append(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::Entry {
                    at: SystemTime::now(),
                    grant: &test_grant(),
                    captured: &crate::tests::captured("file", Some("seen")),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &store.inventory(&access),
                    next_asset_id: access.next_asset_id(),
                },
            ),
            Ok(Some(_))
        ));
        let failed = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.asset.reclaim.failed")],
        );
        assert!(!failed.is_empty());
        assert_eq!(failed[0].field("error.type"), Some("io"));
        assert_eq!(
            failed[0].field("error"),
            Some("could not read or write the conversation journal (invalid data)")
        );
        assert!(
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[("message", "gateway.journal.append.failed")]
                )
                .is_empty()
        );
        std::fs::remove_dir(&blocked).unwrap();
        pending.finish_blocking();
        assert_eq!(
            store
                .pin(&access, id, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
        drop(store);
        drop(journal);
        let journal =
            crate::memory::journal::Journal::open(&journal_path, Duration::from_secs(3600))
                .unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(&asset_path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &access,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert_eq!(
            store
                .pin(&access, id, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
    }

    #[tokio::test]
    async fn publication_drop_defers_filesystem_cleanup_until_awaited_blocking_work() {
        let directory = tempfile::tempdir().unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(directory.path())
            .unwrap();
        let access = access("async-cleanup");
        let publication = store.publication(&access).unwrap();
        let id = register(&store, &access);
        drop(store.admit(&access, id, b"aaa").unwrap());
        drop(publication);
        assert_eq!(store.retention.lock().bytes, 3);
        assert_eq!(
            std::fs::read_dir(directory.path().join("blobs"))
                .unwrap()
                .count(),
            1
        );
        store.finish_publications().await;
        assert_eq!(store.retention.lock().bytes, 0);
        assert_eq!(
            std::fs::read_dir(directory.path().join("blobs"))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn terminal_publication_reclaims_unjournaled_uploads_but_protects_live_handoffs() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let path = directory.path().join("assets");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 9)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let cancelled = access("cancelled");
        let pending = store.publication(&cancelled).unwrap();
        let id = register(&store, &cancelled);
        drop(store.admit(&cancelled, id, b"aaa").unwrap());
        let pending = pending.seal();
        cancelled.fence.as_ref().unwrap().deactivate();
        store.inventory(&access("sweep"));
        journal_inventory(&journal, &cancelled, &[], SystemTime::now());
        assert_eq!(store.retention.lock().bytes, 3);
        pending.finish_blocking();
        assert_eq!(store.retention.lock().bytes, 0);
        assert_eq!(std::fs::read_dir(path.join("blobs")).unwrap().count(), 0);
        let committed = access("committed");
        let pending = store.publication(&committed).unwrap();
        let id = register(&store, &committed);
        drop(store.admit(&committed, id, b"bbb").unwrap());
        journal_inventory(
            &journal,
            &committed,
            &store.inventory(&committed),
            SystemTime::now(),
        );
        pending.finish_blocking();
        let aborted = store.publication(&committed).unwrap();
        let id = register(&store, &committed);
        drop(store.admit(&committed, id, b"ccc").unwrap());
        let aborted = aborted.seal();
        let following = store.publication(&committed).unwrap();
        let id = register(&store, &committed);
        drop(store.admit(&committed, id, b"ddd").unwrap());
        aborted.finish_blocking();
        assert_eq!(store.retention.lock().bytes, 9);
        following.finish_blocking();
        assert_eq!(store.retention.lock().bytes, 3);
        assert_eq!(std::fs::read_dir(path.join("blobs")).unwrap().count(), 1);
    }

    #[test]
    fn restart_restores_inbound_residency_and_evicts_unrecalled_files_by_persisted_recency() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let first = access("first");
        let second = access("second");
        let path = directory.path().join("assets");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let a = register(&store, &first);
        drop(store.admit(&first, a, b"aaa").unwrap());
        journal_inventory(
            &journal,
            &first,
            &store.inventory(&first),
            SystemTime::now(),
        );
        let b = register(&store, &second);
        drop(store.admit(&second, b, b"bbb").unwrap());
        journal_inventory(
            &journal,
            &second,
            &store.inventory(&second),
            SystemTime::now(),
        );
        drop(store.pin(&first, a, Recency::Touch).unwrap());
        drop(store);
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &first.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &first,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert_eq!(
            store
                .pin(&first, a, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
        let c = register(&store, &first);
        drop(store.admit(&first, c, b"ccc").unwrap());
        assert_eq!(store.retention.lock().bytes, 6);
        let recalled = journal
            .recall(
                &second.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &second,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert_eq!(
            store.pin(&second, b, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert!(matches!(
            row_mut(&mut store.entries.lock(), &second.key, b)
                .unwrap()
                .state,
            Attachment::Evicted
        ));
    }

    #[test]
    fn journal_deletion_counts_shared_digests_and_memory_expiry_keeps_named_files() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let store = AssetStore::with_retention(1, Duration::from_secs(3600), 6)
            .with_storage(&directory.path().join("assets"))
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let first = access("first");
        let mut second = AssetAccess::one_shot(access("second").key.conversation, String::new());
        second.key.grant = Arc::new(test_grant().hex());
        let now = SystemTime::now();
        for access in [&first, &second] {
            let id = register(&store, access);
            drop(store.admit(access, id, b"aaa").unwrap());
            journal_inventory(&journal, access, &store.inventory(access), now);
        }
        assert_eq!(store.retention.lock().bytes, 3);
        AssetStore::expire(
            &mut store.entries.lock(),
            &mut store.retention.lock(),
            Duration::ZERO,
            Instant::now(),
        );
        assert_eq!(store.retention.lock().bytes, 3);
        let later = now + Duration::from_secs(7200);
        journal_inventory(&journal, &first, &[], later);
        assert_eq!(store.retention.lock().bytes, 3);
        journal_inventory(&journal, &second, &[], later);
        assert_eq!(store.retention.lock().bytes, 0);
        assert_eq!(
            std::fs::read_dir(directory.path().join("assets/blobs"))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn store_modes_and_index_and_traces_exclude_bearer_sources() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("assets");
        std::fs::create_dir(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        let access = access("private");
        let id = register(&store, &access);
        row_mut(&mut store.entries.lock(), &access.key, id)
            .unwrap()
            .asset
            .source = Some(AssetSourceRef::Slack {
            file_id: "F15-secret-id".into(),
            url: "https://files.slack.com/F15-bearer".into(),
        });
        drop(store.admit(&access, id, b"aaa").unwrap());
        for dir in [&path, &path.join("blobs")] {
            assert_eq!(
                std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(std::fs::metadata(dir).unwrap().uid(), crate::current_uid());
        }
        let blob = std::fs::read_dir(path.join("blobs"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        for file in [&blob, &path.join("index.json")] {
            assert_eq!(
                std::fs::metadata(file).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        store.report_startup().unwrap();
        let started = capture.events_where(
            "dekopon_gatewayd::audit",
            &[("audit.event", "gateway.asset.store_started")],
        );
        assert_eq!(started.len(), 1);
        assert_eq!(
            started[0].field("asset.store.path"),
            Some(path.display().to_string().as_str())
        );
        assert_eq!(started[0].field("asset.store.budget_bytes"), Some("6"));
        assert!(
            started[0]
                .field("asset.store.free_bytes")
                .unwrap()
                .parse::<u64>()
                .is_ok()
        );
        let index = std::fs::read_to_string(path.join("index.json")).unwrap();
        for text in [index, capture.events_text(), capture.spans_text()] {
            assert!(!text.contains("F15-secret-id"));
            assert!(!text.contains("F15-bearer"));
            assert!(!text.contains("files.slack.com"));
        }
    }

    #[test]
    fn a_pending_file_survives_unrelated_journal_work_and_a_retired_generation() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(&directory.path().join("assets"))
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let first = access("pending");
        let id = register(&store, &first);
        drop(store.admit(&first, id, b"aaa").unwrap());
        journal_inventory(&journal, &access("unrelated"), &[], SystemTime::now());
        assert_eq!(
            store
                .pin(&first, id, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
        journal_inventory(
            &journal,
            &first,
            &store.inventory(&first),
            SystemTime::now(),
        );
        first.fence.as_ref().unwrap().deactivate();
        store.inventory(&access("sweep"));
        assert_eq!(
            store.pin(&first, id, Recency::Keep),
            Err(BlobError::Unauthorized)
        );
        assert_eq!(store.retention.lock().bytes, 3);
        journal_inventory(
            &journal,
            &first,
            &[],
            SystemTime::now() + Duration::from_secs(7200),
        );
        assert_eq!(store.retention.lock().bytes, 0);
    }

    #[test]
    fn not_stored_reasons_survive_restart_and_crash_leftovers_are_swept() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let path = directory.path().join("assets");
        let access = access("oversized");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 2)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let id = register(&store, &access);
        assert_eq!(store.admit(&access, id, b"aaa"), Err(BlobError::TooLarge));
        journal_inventory(
            &journal,
            &access,
            &store.inventory(&access),
            SystemTime::now(),
        );
        drop(store);
        std::fs::write(path.join("blobs").join("ab".repeat(32)), b"orphan").unwrap();
        std::fs::write(path.join("blobs/staging"), b"interrupted write").unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 2)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &access,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert!(matches!(
            row_mut(&mut store.entries.lock(), &access.key, id)
                .unwrap()
                .state,
            Attachment::NotStored(StoreFailure::BudgetTooSmall)
        ));
        assert_eq!(std::fs::read_dir(path.join("blobs")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn sent_base64_files_keep_the_previous_journal_row_format() {
        let directory = tempfile::tempdir().unwrap();
        let journal =
            crate::memory::journal::Journal::open(directory.path(), Duration::from_secs(3600))
                .unwrap();
        let turn = session(store(8), access("pictures"));
        let (fd, metadata) = received(b"YWJj", "image/png", AssetEncoding::Base64);
        let id = turn
            .register(fd, &metadata, "image.edit", "invocation")
            .unwrap();
        assert!(turn.send(id).unwrap().is_some());
        let inventory = turn.store.inventory(&turn.access);
        journal_inventory(&journal, &turn.access, &inventory, SystemTime::now());
        let snapshot = journal
            .record_snapshot(&turn.access.key.conversation.journal_stem(), true)
            .unwrap()
            .unwrap();
        let rows = &snapshot.records[0].header.assets;
        assert_eq!(
            serde_json::to_value(rows).unwrap(),
            serde_json::json!([{
                "id": id, "atMs": rows[0].at_ms, "name": "image.edit output",
                "mime": "image/png", "size": 4,
                "source": {"kind": "generated", "capability": "image.edit", "invocation": "invocation"}
            }])
        );
    }

    #[tokio::test]
    async fn a_failed_send_index_write_keeps_the_batch_out_of_the_upload() {
        let world = Journaled::new();
        let (capture, _guard) = crate::tests::capture_spans();
        let turn = session(Arc::new(world.store), access("pictures"));
        let queue = ReplyAttachments::new(
            AttachmentLimit::new(2, Holding::OneAtATime),
            Arc::<SessionAssets>::clone(&turn),
            "slack".to_owned(),
        );
        for bytes in [b"abc", b"def"] {
            let (fd, metadata) = received(bytes, "image/png", AssetEncoding::Identity);
            let id = turn.register(fd, &metadata, "image.edit", "draw").unwrap();
            queue.receive(
                [],
                vec![],
                vec![AssetSend::Unnamed(id)],
                ("image.send", "send"),
                None,
            );
            assert!(turn.send(id).unwrap().is_none());
        }
        assert_eq!(queue.remaining(), 0);
        std::fs::create_dir(world.directory.path().join("assets/index.pending")).unwrap();
        assert!(queue.take().is_empty());
        let failed = turn.store.undelivered_files(&turn.access).unwrap();
        assert_eq!(failed.failed.len(), 2);
        let stopped = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.asset.upload_stopped")],
        );
        assert_eq!(stopped.len(), 1);
        assert!(stopped[0].field("error").is_some());
        let index = turn.store.retention.lock().index_snapshot();
        assert!(
            index["bindings"]
                .as_array()
                .unwrap()
                .iter()
                .all(|file| file["sent"].is_null())
        );
    }

    #[tokio::test]
    async fn generated_recall_preserves_encoding_and_send_state_and_never_reuses_removed_numbers() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let open = || {
            let store = AssetStore::with_retention(8, Duration::from_secs(3600), 8)
                .with_storage(&directory.path().join("assets"))
                .unwrap();
            store.attach_journal(&journal).unwrap();
            session(Arc::new(store), access("pictures"))
        };
        let save = |turn: &SessionAssets| {
            journal_inventory(
                &journal,
                &turn.access,
                &turn.store.inventory(&turn.access),
                SystemTime::now(),
            );
        };
        let restore = || {
            let turn = open();
            let recalled = journal
                .recall(
                    &turn.access.key.conversation.journal_stem(),
                    &crate::memory::journal::records::Audience::Grant(test_grant()),
                    durable_window(),
                    SystemTime::now(),
                )
                .unwrap();
            turn.store.restore(
                &turn.access,
                recalled.assets,
                recalled.next_asset_id,
                Instant::now(),
            );
            turn
        };
        let generate = |turn: &SessionAssets, bytes: &[u8]| {
            let (fd, metadata) = received(
                STANDARD.encode(bytes).as_bytes(),
                "image/png",
                AssetEncoding::Base64,
            );
            turn.register(fd, &metadata, "image.edit", "invocation")
                .unwrap()
        };
        let turn = open();
        let sent = generate(&turn, b"abc");
        let draft = generate(&turn, b"def");
        let removed = generate(&turn, b"def");
        assert!(turn.send(sent).unwrap().is_some());
        turn.leaving_queue(&[sent]).unwrap();
        save(&turn);
        let pending = directory.path().join("assets/index.pending");
        std::fs::create_dir(&pending).unwrap();
        assert_eq!(
            turn.remove(removed),
            Err(BlobError::Io(std::io::ErrorKind::InvalidData))
        );
        std::fs::remove_dir(pending).unwrap();
        assert!(turn.resolve_input(removed).await.is_ok());
        turn.remove(removed).unwrap();
        drop(turn);

        let turn = restore();
        assert_eq!(
            turn.list(TextReader::Absent).next().unwrap(),
            format!("chat-asset:{draft} — image.edit output (image/png, 3 B)")
        );
        assert!(matches!(
            turn.resolve_input(removed).await,
            Err(ChatAssetRefusal::Evicted)
        ));
        assert!(turn.send(sent).unwrap().is_none());
        assert_eq!(turn.remove(sent), Err(BlobError::Unauthorized));
        let row = turn.resolve_input(draft).await.unwrap().row;
        assert!(!row.sent);
        assert_eq!(row.encoding, AssetEncoding::Base64);
        assert_eq!(row.origin, "provider:image.edit");
        assert_eq!(turn.send(draft).unwrap().unwrap().bytes().unwrap(), b"def");
        let fresh = generate(&turn, b"ghi");
        assert_eq!(fresh, removed + 1);
        assert_eq!(turn.store.retained_bytes(), 8);
        turn.remove(fresh).unwrap();
        save(&turn);
        drop(turn);

        let turn = restore();
        assert!(matches!(
            turn.resolve_input(sent).await,
            Err(ChatAssetRefusal::Evicted)
        ));
        assert!(matches!(
            turn.resolve_input(fresh).await,
            Err(ChatAssetRefusal::UnknownAsset)
        ));
        assert_eq!(generate(&turn, b"jkl"), fresh + 1);
    }

    #[test]
    fn journal_deletion_unlinks_a_pinned_file_but_keeps_its_bytes_charged_until_close() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let path = directory.path().join("assets");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let access = access("pinned");
        let id = register(&store, &access);
        let pin = store.admit(&access, id, b"aaa").unwrap();
        journal_inventory(
            &journal,
            &access,
            &store.inventory(&access),
            SystemTime::now(),
        );
        journal_inventory(
            &journal,
            &access,
            &[],
            SystemTime::now() + Duration::from_secs(7200),
        );
        assert_eq!(std::fs::read_dir(path.join("blobs")).unwrap().count(), 0);
        assert_eq!(
            store.pin(&access, id, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert_eq!(pin.read().unwrap(), b"aaa");
        assert_eq!(store.retention.lock().bytes, 3);
        let next = register(&store, &access);
        assert_eq!(store.admit(&access, next, b"bbb"), Err(BlobError::Capacity));
        assert!(matches!(
            row_mut(&mut store.entries.lock(), &access.key, next)
                .unwrap()
                .state,
            Attachment::NotStored(StoreFailure::AllPinned)
        ));
        drop(pin);
        store.retention.lock().sweep();
        assert_eq!(store.retention.lock().bytes, 0);
    }

    #[test]
    fn keeping_a_pin_never_changes_persisted_recency() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let path = directory.path().join("assets");
        let access = access("keep");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let first = register(&store, &access);
        drop(store.admit(&access, first, b"aaa").unwrap());
        let second = register(&store, &access);
        drop(store.admit(&access, second, b"bbb").unwrap());
        drop(store.pin(&access, first, Recency::Keep).unwrap());
        journal_inventory(
            &journal,
            &access,
            &store.inventory(&access),
            SystemTime::now(),
        );
        drop(store);
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &access,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        let incoming = register(&store, &access);
        drop(store.admit(&access, incoming, b"ccc").unwrap());
        assert_eq!(
            store.pin(&access, first, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert!(store.pin(&access, second, Recency::Keep).unwrap().is_some());
    }

    #[test]
    fn identical_numbers_and_arrival_times_under_different_grants_never_alias() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 6)
            .with_storage(&directory.path().join("assets"))
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let first = access("same-conversation");
        let second = AssetAccess::persistent(
            first.key.conversation.clone(),
            2,
            Arc::new(AssetFence::new().with_grant(other_grant().hex())),
        );
        let old = register(&store, &first);
        let new = register(&store, &second);
        assert_eq!(old, new);
        let at = store
            .get_access(&first, old, Instant::now())
            .unwrap()
            .arrived;
        row_mut(&mut store.entries.lock(), &second.key, new)
            .unwrap()
            .asset
            .arrived = at;
        drop(store.admit(&first, old, b"old").unwrap());
        journal_inventory(
            &journal,
            &first,
            &store.inventory(&first),
            SystemTime::now(),
        );
        drop(store.admit(&second, new, b"new").unwrap());
        journal_inventory(
            &journal,
            &second,
            &store.inventory(&second),
            SystemTime::now(),
        );
        assert_eq!(
            store
                .pin(&first, old, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"old"
        );
        assert_eq!(
            store
                .pin(&second, new, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"new"
        );
        assert_eq!(store.retention.lock().bytes, 6);
        first.fence.as_ref().unwrap().deactivate();
        assert_eq!(
            store.pin(&first, old, Recency::Keep),
            Err(BlobError::Unauthorized)
        );
    }

    #[test]
    fn a_relaxed_chat_keeps_one_copy_of_a_file_after_the_grant_that_saved_it_is_forgotten() {
        let mut world = Journaled::new();
        let first = access("relaxed");
        let later = |generation| {
            AssetAccess::persistent(
                first.key.conversation.clone(),
                generation,
                Arc::new(
                    AssetFence::new()
                        .with_grant(other_grant().hex())
                        .with_continuity(ContinuityPolicy::Relaxed),
                ),
            )
        };
        let stem = first.key.conversation.journal_stem();
        let recall = |world: &Journaled, access: &AssetAccess| {
            let recalled = world
                .journal
                .recall(
                    &stem,
                    &crate::memory::journal::records::Audience::Relaxed,
                    durable_window(),
                    SystemTime::now(),
                )
                .unwrap();
            world.store.restore(
                access,
                recalled.assets,
                recalled.next_asset_id,
                Instant::now(),
            );
        };
        let read = |world: &Journaled, access: &AssetAccess, id| {
            world
                .store
                .pin(access, id, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap()
        };
        world.file(&first, b"aaa", SystemTime::now());
        first.fence.as_ref().unwrap().deactivate();
        let saved = world.store.retention.lock().index_snapshot()["bindings"][0]["key"].clone();
        assert_eq!(
            saved,
            json!({"stem": stem, "id": 1, "at_ms": saved["at_ms"], "grant": test_grant().hex()})
        );

        let second = later(2);
        recall(&world, &second);
        let new = register(&world.store, &second);
        assert_eq!(new, 2);
        assert_eq!(read(&world, &second, 1), b"aaa");
        journal_inventory(
            &world.journal,
            &second,
            &world.store.inventory(&second),
            SystemTime::now(),
        );
        let turns = world
            .journal
            .record_snapshot(&stem, true)
            .unwrap()
            .unwrap()
            .records
            .iter()
            .filter(|head| head.header.grant == test_grant())
            .map(|head| head.header.turn)
            .collect();
        world.journal.forget(&stem, &turns, &mut |_| {}).unwrap();
        second.fence.as_ref().unwrap().deactivate();
        world.store = Journaled::attach(world.directory.path(), &world.journal);

        let third = later(3);
        recall(&world, &third);
        assert_eq!(read(&world, &third, 1), b"aaa");
        let photo = world.store.get_access(&third, 1, Instant::now()).unwrap();
        let mut retention = world.store.retention.lock();
        retention.mark_sent(&third.key, &photo);
        let mut reopened = photo.clone();
        assert!(matches!(
            retention.lookup(&third.key, &mut reopened),
            Attachment::Resident(_)
        ));
        assert!(reopened.sent);
        for bytes in [b"bbb", b"ccc"] {
            retention.store_bytes(&third.key, &photo, bytes).unwrap();
            assert_eq!(
                retention.index_snapshot()["bindings"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
        retention.unbind(&third.key, &photo).unwrap();
        assert_eq!(retention.index_snapshot()["bindings"], json!([]));
    }

    #[test]
    fn a_shared_digest_becoming_resident_restores_each_retained_binding() {
        let store = store(3);
        let first = access("first");
        let second = access("second");
        let a = register(&store, &first);
        let b = register(&store, &second);
        drop(store.admit(&first, a, b"aaa").unwrap());
        drop(store.admit(&second, b, b"aaa").unwrap());
        let pressure = register(&store, &first);
        drop(store.admit(&first, pressure, b"bbb").unwrap());
        assert_eq!(
            store.pin(&second, b, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        let incoming = register(&store, &first);
        drop(store.admit(&first, incoming, b"aaa").unwrap());
        assert_eq!(
            store
                .pin(&second, b, Recency::Keep)
                .unwrap()
                .unwrap()
                .read()
                .unwrap(),
            b"aaa"
        );
        assert_eq!(store.retention.lock().bytes, 3);
    }

    #[test]
    fn a_zero_budget_never_reads_a_restored_file() {
        let directory = tempfile::tempdir().unwrap();
        let journal = crate::memory::journal::Journal::open(
            &directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap();
        let path = directory.path().join("assets");
        let access = access("disabled");
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let id = register(&store, &access);
        drop(store.admit(&access, id, b"aaa").unwrap());
        journal_inventory(
            &journal,
            &access,
            &store.inventory(&access),
            SystemTime::now(),
        );
        drop(store);
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 0)
            .with_storage(&path)
            .unwrap();
        store.attach_journal(&journal).unwrap();
        let recalled = journal
            .recall(
                &access.key.conversation.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(test_grant()),
                durable_window(),
                SystemTime::now(),
            )
            .unwrap();
        store.restore(
            &access,
            recalled.assets,
            recalled.next_asset_id,
            Instant::now(),
        );
        assert!(!store.retains());
        assert_eq!(
            store.pin(&access, id, Recency::Keep),
            Err(BlobError::Disabled)
        );
    }

    #[test]
    fn a_post_publish_io_failure_never_leaves_uncounted_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let store = AssetStore::with_retention(8, Duration::from_secs(3600), 3)
            .with_storage(directory.path())
            .unwrap();
        let access = access("late-io");
        let id = register(&store, &access);
        store.retention.lock().after_publish_error = Some(std::io::ErrorKind::StorageFull);
        assert_eq!(
            store.admit(&access, id, b"aaa"),
            Err(BlobError::Io(std::io::ErrorKind::StorageFull))
        );
        assert!(matches!(
            row_mut(&mut store.entries.lock(), &access.key, id)
                .unwrap()
                .state,
            Attachment::NotStored(StoreFailure::Io)
        ));
        assert_eq!(
            std::fs::read_dir(directory.path().join("blobs"))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(store.retention.lock().bytes, 3);
        let next = register(&store, &access);
        drop(store.admit(&access, next, b"bbb").unwrap());
        assert_eq!(
            std::fs::read_dir(directory.path().join("blobs"))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(store.retention.lock().bytes, 3);
    }

    #[test]
    fn a_live_generation_inventory_outlives_an_hour_of_idleness() {
        let store = AssetStore::new(8, crate::ONE_SHOT_ASSET_IDLE);
        let access = access("live");
        let id = register(&store, &access);
        let later = Instant::now() + Duration::from_secs(7200);
        assert_eq!(
            store
                .assets_for_access(&access, vec![], later)
                .inventory
                .len(),
            1
        );
        assert_eq!(store.get_access(&access, id, later).unwrap().id, id);
    }

    #[test]
    fn a_one_shot_inventory_still_expires_when_idle() {
        let store = AssetStore::new(8, crate::ONE_SHOT_ASSET_IDLE);
        let access = AssetAccess::one_shot(access("one-shot").key.conversation, String::new());
        let id = register(&store, &access);
        let later = Instant::now() + crate::ONE_SHOT_ASSET_IDLE;
        assert!(
            store
                .assets_for_access(&access, vec![], later)
                .inventory
                .is_empty()
        );
        assert!(store.get_access(&access, id, later).is_none());
    }

    #[test]
    fn a_retired_generation_still_prunes_its_inventory() {
        let store = store(1024);
        let retired = access("retired");
        register(&store, &retired);
        retired.fence.as_ref().unwrap().deactivate();
        register(&store, &access("replacement"));
        assert!(!store.entries.lock().contains_key(&retired.key));
    }

    #[test]
    fn lru_use_a_admit_c_evicts_b_and_listing_does_not_touch() {
        let store = store(6);
        let access = access("one");
        let a = register(&store, &access);
        let b = register(&store, &access);
        drop(store.admit(&access, a, b"aaa").unwrap());
        drop(store.admit(&access, b, b"bbb").unwrap());
        drop(store.pin(&access, a, Recency::Touch).unwrap());
        assert_eq!(store.get_inventory(&access).len(), 2);
        let c = register(&store, &access);
        drop(store.admit(&access, c, b"ccc").unwrap());
        assert!(store.pin(&access, a, Recency::Keep).unwrap().is_some());
        assert_eq!(
            store.pin(&access, b, Recency::Touch),
            Err(BlobError::Reclaimed)
        );
        assert!(store.pin(&access, c, Recency::Keep).unwrap().is_some());
        assert_eq!(store.retention.lock().bytes, 6);
    }

    #[test]
    fn pins_oversize_zero_and_failure_accounting_do_not_displace_useful_assets() {
        let store = store(3);
        let access = access("one");
        let a = register(&store, &access);
        let pin = store.admit(&access, a, b"aaa").unwrap();
        let b = register(&store, &access);
        assert_eq!(store.admit(&access, b, b"bbbb"), Err(BlobError::TooLarge));
        assert_eq!(store.admit(&access, b, b"bbb"), Err(BlobError::Capacity));
        assert_eq!(pin.read().unwrap(), b"aaa");
        assert_eq!(store.retention.lock().bytes, 3);
        drop(pin);
        drop(store.admit(&access, b, b"bbb").unwrap());
        assert_eq!(store.retention.lock().bytes, 3);
        let zero = AssetStore::with_retention(8, Duration::from_secs(600), 0);
        let c = register(&zero, &access);
        assert_eq!(zero.admit(&access, c, b""), Err(BlobError::Disabled));
        assert_eq!(zero.retention.lock().bytes, 0);
    }

    #[test]
    fn weak_references_do_not_pin_and_retired_pins_stay_accounted() {
        let store = store(3);
        let first = access("one");
        let a = register(&store, &first);
        let pin = store.admit(&first, a, b"aaa").unwrap();
        let weak = BlobReference::new(
            Arc::new(ScopedBlob {
                store: Arc::downgrade(&store),
                access: first.clone(),
                id: a,
            }),
            3,
            a,
        );
        first.fence.as_ref().unwrap().deactivate();
        assert_eq!(weak.read(), Err(BlobError::Unauthorized));
        let second = access("two");
        let b = register(&store, &second);
        assert_eq!(store.admit(&second, b, b"bbb"), Err(BlobError::Capacity));
        assert_eq!(
            pin.read().unwrap(),
            b"aaa",
            "already active pin survives retirement"
        );
        drop(pin);
        drop(store.admit(&second, b, b"bbb").unwrap());
        assert_eq!(store.retention.lock().bytes, 3);
        assert_eq!(
            store.pin(&second, a + 10, Recency::Touch),
            Err(BlobError::Unknown)
        );
    }

    #[test]
    fn release_tombstones_remain_bounded_under_budget_eviction() {
        let store = store(8);
        let earlier = access("two");
        let access = access("one");
        for id in 0..MAX_RELEASE_TOMBSTONES as u64 {
            store.retention.lock().tombstone((earlier.key.clone(), id));
        }
        let mut evicted = Vec::new();
        for _ in 0..6 {
            let id = register(&store, &access);
            drop(store.admit(&access, id, &id.to_be_bytes()).unwrap());
            evicted.push((access.key.clone(), id));
        }
        evicted.pop();
        assert_eq!(residents(&store), 1);
        let cache = store.retention.lock();
        assert_eq!(cache.released.len(), MAX_RELEASE_TOMBSTONES);
        assert!(
            cache
                .released
                .iter()
                .skip(MAX_RELEASE_TOMBSTONES - evicted.len())
                .eq(&evicted)
        );
        assert_eq!(cache.bytes, 8);
    }

    #[test]
    fn retention_write_failure_has_zero_charge_and_no_resident_entry() {
        const CHILD: &str = "DEKOPON_TEST_RETENTION_WRITE_FAILURE";
        if std::env::var_os(CHILD).is_none() {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("not-a-directory");
            std::fs::write(&path, b"fixture").unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "asset::retention_tests::retention_write_failure_has_zero_charge_and_no_resident_entry"])
                .env(CHILD, "1").env("TMPDIR", &path).env("TMP", &path).env("TEMP", &path).output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        let store = store(3);
        let access = access("one");
        let id = register(&store, &access);
        assert!(matches!(
            store.admit(&access, id, b"aaa"),
            Err(BlobError::Io(_))
        ));
        assert_eq!(store.retention.lock().bytes, 0);
        assert_eq!(residents(&store), 0);
    }

    #[test]
    fn retention_miss_is_correlated_and_contains_only_bounded_metadata() {
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone().with_filter(
                tracing_subscriber::EnvFilter::try_new(crate::OTEL_TRACE_FILTER).unwrap(),
            ))
            .set_default();
        let span = tracing::info_span!("gateway.turn");
        assert!(
            span.metadata()
                .unwrap()
                .target()
                .starts_with("dekopon_gatewayd::")
        );
        span.in_scope(|| {
            assert_eq!(Retention::new(3).check_size(7, 4), Err(BlobError::TooLarge));
            tracing::info!(target: "legacy_gateway::audit", "wrong audit target");
        });
        let events = capture.events_where(
            "dekopon_gatewayd::audit",
            &[("audit.event", "gateway.asset.retention_miss")],
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].parent(), Some("gateway.turn"));
        assert!(capture.records().iter().any(|record| matches!(
            record,
            dekopon_test_support::Record::Span {
                name: "gateway.turn",
                ..
            }
        )));
        assert!(
            capture
                .events_where("legacy_gateway::audit", &[])
                .is_empty()
        );
        for (field, value) in [
            ("asset.id", "7"),
            ("asset.bytes", "4"),
            ("asset.budget", "3"),
        ] {
            assert_eq!(events[0].field(field), Some(value), "{field}: {events:?}");
        }
        let text = capture.text();
        assert!(!text.contains("dekopon-assets-") && !text.contains("base64"));
    }

    #[derive(Default)]
    pub(crate) struct Fetcher {
        pub calls: std::sync::atomic::AtomicUsize,
        pub bytes: std::sync::atomic::AtomicUsize,
        pub gone: std::sync::atomic::AtomicBool,
    }
    impl AssetFetcher for Fetcher {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, crate::transport::TransportError>>
        {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {
                if self.gone.load(Ordering::Relaxed) {
                    return Err(crate::transport::TransportError::Service { code: "404".into() });
                }
                self.bytes.fetch_add(3, Ordering::Relaxed);
                Ok(b"aaa".to_vec())
            })
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn unknown_and_known_zero_lengths_stay_distinct_without_listing_downloads() {
        let store = store(16);
        let access = access("lengths");
        let registered = store.assets_for_access(
            &access,
            [None, Some(0), Some(2048)]
                .into_iter()
                .enumerate()
                .map(|(index, size)| PendingAsset {
                    name: format!("input-{index}.png"),
                    mime: "image/png".into(),
                    size,
                    source: Some(AssetSourceRef::WhatsApp {
                        media_id: "789".into(),
                        mime: "image/png".into(),
                    }),
                })
                .collect(),
            Instant::now(),
        );
        let note = reference_note(
            &registered,
            NativeInputs::ALL,
            crate::asset::TextReader::AssetCat,
            crate::transport::MAX_INBOUND_TEXT_BYTES,
        )
        .text;
        assert!(note.contains("input-0.png (image/png, size unknown)"));
        assert!(note.contains("input-1.png (image/png, 0 B)"));
        assert!(note.contains("input-2.png (image/png, 2 KB)"));
        let fetcher = Arc::new(Fetcher::default());
        let session = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            Some(Arc::clone(&fetcher) as Arc<dyn AssetFetcher>),
            Handle::current(),
            NativeInputs::ALL,
        );
        assert_eq!(
            inventory_rows(&session)
                .iter()
                .map(|row| row.bytes)
                .collect::<Vec<_>>(),
            [None, Some(0), Some(2048)]
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 0);
        tokio::task::spawn_blocking(move || {
            let id = registered.arrived[0];
            let blob = input(&session, id).unwrap();
            assert_eq!(blob.len(), 3);
            assert_eq!(inventory_rows(&session)[0].bytes, Some(3));
            drop(blob);
            reclaim(&store, &access, id);
            assert_eq!(
                store.pin(&access, id, Recency::Keep),
                Err(BlobError::Reclaimed)
            );
            assert_eq!(inventory_rows(&session)[0].bytes, Some(3));
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
            let empty_id = registered.arrived[1];
            let empty = store.admit(&access, empty_id, b"").unwrap();
            assert_eq!(empty.len(), 0);
            assert_eq!(inventory_rows(&session)[1].bytes, Some(0));
            drop(empty);
            reclaim(&store, &access, empty_id);
            assert_eq!(
                store.pin(&access, empty_id, Recency::Keep),
                Err(BlobError::Reclaimed)
            );
            assert_eq!(inventory_rows(&session)[1].bytes, Some(0));
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn downloaded_oversize_with_unknown_or_underreported_size_never_redownloads() {
        for (reported_size, downloads) in [(None, 1), (Some(0), 1), (Some(1), 1), (Some(3), 0)] {
            let store = store(2);
            let access = access("one");
            let id = store
                .assets_for_access(
                    &access,
                    vec![PendingAsset {
                        name: "input.png".into(),
                        mime: "image/png".into(),
                        size: reported_size,
                        source: Some(AssetSourceRef::Telegram {
                            file_id: "file".into(),
                        }),
                    }],
                    Instant::now(),
                )
                .arrived[0];
            let fetcher = Arc::new(Fetcher::default());
            let session = SessionAssets::new(
                Arc::clone(&store),
                access,
                Some(Arc::clone(&fetcher) as Arc<dyn AssetFetcher>),
                Handle::current(),
                NativeInputs::ALL,
            );
            tokio::task::spawn_blocking(move || {
                let refused = ChatAssetRefusal::AssetTooLarge {
                    asset: id,
                    size: 3,
                    limit: 2,
                };
                assert_eq!(session.fetch(id).unwrap_err(), refused.note());
                assert_eq!(session.fetch(id).unwrap_err(), refused.note());
                assert_eq!(input(&session, id).unwrap_err(), refused);
                assert_eq!(fetcher.calls.load(Ordering::Relaxed), downloads);
                assert_eq!(inventory_rows(&session)[0].bytes, Some(3));
                assert_eq!(store.retention.lock().bytes, 0);
                assert_eq!(residents(&store), 0);
            })
            .await
            .unwrap();
        }
    }

    const VOICE: &[u8] = include_bytes!("../tests/fixtures/media/cat-meow-opus.ogg");
    const VIDEO: &[u8] = include_bytes!("../tests/fixtures/media/cat-gallop.mp4");

    async fn whatsapp_command_media(
        kind: &str,
        media: serde_json::Value,
        label: &'static str,
        bytes: &'static [u8],
        expected: dekopon_core::asset::AssetKind,
        name: &str,
    ) {
        use crate::transport::{
            ChatTransport as _,
            whatsapp::tests_media::{MediaPeer, admitted, bytes_reply, message_webhook, metadata},
        };

        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, label, bytes),
            1 => bytes_reply(bytes),
            _ => panic!("one metadata lookup and one download"),
        })
        .await;
        let (transport, message) = admitted(&peer.origin, &message_webhook(kind, media)).await;
        assert_eq!(message.input_refusal, None);
        let store = store(bytes.len());
        let access = access("one");
        let registered = store.assets_for_access(&access, message.assets, Instant::now());
        let [id] = registered.arrived.as_slice() else {
            panic!("one registered {kind} asset");
        };
        let id = *id;
        let session = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            transport.asset_fetcher(),
            Handle::current(),
            NativeInputs::ALL,
        );
        let input = session
            .resolve_input(id)
            .await
            .expect("a command can read the bytes");
        assert_eq!(input.blob.read().unwrap(), bytes);
        assert_eq!(input.row.content_type, crate::asset::platform_mime(label));

        let registered = store.assets_for_access(&access, Vec::new(), Instant::now());
        let asset = &registered.inventory[0];
        assert_eq!(dekopon_core::asset::AssetKind::of(&asset.mime), expected);
        assert!(!asset.is_fetchable(NativeInputs::ALL));
        assert_eq!(
            NoteLine::for_asset(asset, NativeInputs::ALL, TextReader::AssetCat).render(asset, true),
            format!(
                "\n  chat-asset:{id} — {name} ({}, {}) — not readable here; a command can take it as chat-asset:{id} — attached to this message",
                asset.mime,
                kibibytes(bytes.len() as u64)
            )
        );
        assert_eq!(peer.requests.lock().len(), 2);
        peer.finish().await;
    }

    #[tokio::test]
    async fn a_whatsapp_voice_note_becomes_a_command_only_audio_asset() {
        whatsapp_command_media(
            "audio",
            serde_json::json!({"id":"789", "mime_type":"audio/ogg; codecs=opus", "voice":true}),
            "audio/ogg; codecs=opus",
            VOICE,
            dekopon_core::asset::AssetKind::Audio,
            "voice note",
        )
        .await;
    }

    #[tokio::test]
    async fn a_whatsapp_video_becomes_a_command_only_video_asset() {
        whatsapp_command_media(
            "video",
            serde_json::json!({"id":"789", "mime_type":"video/mp4", "caption":"Watch this"}),
            "video/mp4",
            VIDEO,
            dekopon_core::asset::AssetKind::Video,
            "video",
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn whatsapp_png_validation_does_not_spool_outside_a_full_pinned_budget() {
        use crate::transport::{
            ChatTransport as _,
            whatsapp::tests_media::{MediaPeer, PNG, admitted_photo, bytes_reply, metadata},
        };
        use tracing_subscriber::prelude::*;

        let peer = MediaPeer::new(|origin, index| match index {
            0 => metadata(origin, "image/png", PNG),
            1 => bytes_reply(PNG),
            _ => panic!("unexpected redownload"),
        })
        .await;
        let (transport, message) = admitted_photo(&peer.origin, "image/png", None).await;
        let store = store(PNG.len());
        let access = access("one");
        let pinned_id = register(&store, &access);
        let id = store
            .assets_for_access(&access, message.assets, Instant::now())
            .arrived[0];
        let session = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            transport.asset_fetcher(),
            Handle::current(),
            NativeInputs::ALL,
        );
        tokio::task::spawn_blocking(move || {
            let capture = dekopon_test_support::CaptureLayer::workspace();
            let _guard = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let pin = store
                .admit(&access, pinned_id, &vec![0; PNG.len()])
                .unwrap();
            let is_write = |record: &dekopon_test_support::Record| {
                matches!(record,
                dekopon_test_support::Record::Span { name: "asset.spool", .. }
                if record.field("operation") == Some("write"))
            };
            assert!(
                capture.records().iter().any(is_write),
                "capture must observe actual spool writes"
            );
            let before = capture.records().len();
            assert!(session.fetch(id).unwrap_err().contains("store-failed"));
            assert!(
                !capture.records()[before..].iter().any(is_write),
                "PNG validation must not spool before budget admission"
            );
            assert_eq!(store.retention.lock().bytes, PNG.len());
            assert_eq!(pin.read().unwrap(), vec![0; PNG.len()]);
            assert!(session.fetch(id).unwrap_err().contains("store-failed"));
        })
        .await
        .unwrap();
        assert_eq!(
            peer.requests.lock().len(),
            2,
            "one metadata lookup and one download"
        );
        peer.finish().await;
    }

    #[tokio::test]
    async fn a_finished_download_holds_no_pin_once_its_waiter_returns() {
        let store = store(3);
        let access = access("one");
        let a = register(&store, &access);
        let fetcher: Arc<dyn AssetFetcher> = Arc::new(Fetcher::default());
        let source = AssetSourceRef::Telegram {
            file_id: "file".into(),
        };
        let join = || match AssetStore::join(
            &store,
            &access,
            a,
            source.clone(),
            Arc::clone(&fetcher),
            &Handle::current(),
        )
        .unwrap()
        {
            Download::Pending(waiter) => waiter,
            Download::Ready(_) => panic!("the download has not started"),
        };
        let first = join();
        let second = join();
        assert_eq!(first.wait(None).await.unwrap().read().unwrap(), b"aaa");
        let b = register(&store, &access);
        drop(store.admit(&access, b, b"bbb").unwrap());
        assert!(matches!(
            second.wait(None).await,
            Err(AssetFailure::Unavailable)
        ));
    }

    struct Stalled {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Semaphore>,
    }
    impl AssetFetcher for Stalled {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, crate::transport::TransportError>>
        {
            Box::pin(async {
                self.entered.notify_one();
                let _released = self.release.acquire().await;
                Ok(b"ok".to_vec())
            })
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_download_does_not_hold_up_another_conversations_retained_attachment() {
        let store = store(8);
        let stalled_access = access("stalled");
        let stalled_id = register(&store, &stalled_access);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let fetcher = Stalled {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        let stalled = SessionAssets::new(
            Arc::clone(&store),
            stalled_access,
            Some(Arc::new(fetcher) as Arc<dyn AssetFetcher>),
            Handle::current(),
            NativeInputs::ALL,
        );
        let stalled = tokio::task::spawn_blocking(move || {
            stalled
                .fetch(stalled_id)
                .map(|asset| asset.data.read().unwrap())
        });
        entered.notified().await;

        let retained_access = access("retained");
        let retained_id = register(&store, &retained_access);
        drop(store.admit(&retained_access, retained_id, b"kep").unwrap());
        let retained = session(Arc::clone(&store), retained_access);
        let read = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || retained.fetch(retained_id)),
        )
        .await
        .expect("a retained read does not wait on another conversation's download")
        .unwrap()
        .unwrap();
        assert_eq!(read.data.read().unwrap(), b"kep");

        release.add_permits(1);
        assert_eq!(stalled.await.unwrap().unwrap(), b"ok");
    }

    fn received(bytes: &[u8], label: &str, encoding: AssetEncoding) -> (OwnedFd, NewAsset) {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut file, bytes).unwrap();
        (
            std::fs::File::open(file.path()).unwrap().into(),
            NewAsset {
                descriptor: 0,
                content_type: label.to_owned(),
                encoding,
                bytes: bytes.len() as u64,
                sha256: "0".repeat(64),
                derivation: None,
            },
        )
    }
    fn session(store: Arc<AssetStore>, access: AssetAccess) -> Arc<SessionAssets> {
        Arc::new(SessionAssets::new(
            store,
            access,
            None,
            Handle::current(),
            NativeInputs::ALL,
        ))
    }
    #[tokio::test]
    async fn derived_assets_skip_sent_rows_and_offer_the_newest_result_for_at_most_four_keys() {
        let store = store(1024);
        let conversation = access("bounded");
        let source = register(&store, &conversation);
        drop(store.admit(&conversation, source, b"photo").unwrap());
        let turn = session(Arc::clone(&store), conversation);
        let derive = |key: &str, pixels: &[u8]| {
            let (fd, mut metadata) = received(pixels, "image/png", AssetEncoding::Identity);
            metadata.derivation = Some(Derivation {
                source,
                key: key.to_owned(),
                stdout: String::new(),
            });
            turn.register(fd, &metadata, "image.convert", key).unwrap()
        };
        let keys = ["k0", "k1", "k2", "k3", "k4"];
        let outputs: Vec<u64> = keys.iter().map(|key| derive(key, key.as_bytes())).collect();
        let newest_k4 = derive("k4", b"k4 again");
        let offered = |turn: &SessionAssets| {
            turn.derived_assets(source)
                .into_iter()
                .map(|candidate| candidate.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            offered(&turn),
            [newest_k4, outputs[3], outputs[2], outputs[1]]
        );
        assert!(turn.send(newest_k4).unwrap().is_some());
        assert_eq!(
            offered(&turn),
            [outputs[4], outputs[3], outputs[2], outputs[1]]
        );
    }

    #[tokio::test]
    async fn derived_assets_follow_the_source_bytes_across_turns_and_reimports_within_its_grant() {
        let store = store(256);
        let conversation = access("derived");
        let source = register(&store, &conversation);
        let original = b"original photo";
        drop(store.admit(&conversation, source, original).unwrap());
        let first_turn = session(Arc::clone(&store), conversation.clone());
        let (fd, mut metadata) = received(
            b"\xff\xd8\xff transformed",
            "image/jpeg",
            AssetEncoding::Identity,
        );
        metadata.derivation = Some(Derivation {
            source,
            key: "a".repeat(64),
            stdout: "{\"width\":64}\n".to_owned(),
        });
        let output = first_turn
            .register(fd, &metadata, "image.convert", "convert")
            .unwrap();
        assert_eq!(output, source + 1);

        let next_turn = session(Arc::clone(&store), conversation.clone());
        let inventory = store.assets_for_access(&conversation, Vec::new(), Instant::now());
        let note = reference_note(&inventory, NativeInputs::ALL, TextReader::Absent, 1024);
        assert!(
            note.text
                .contains(&format!("derived from chat-asset:{source}"))
        );

        let reimport = register(&store, &conversation);
        assert_ne!(reimport, source);
        drop(store.admit(&conversation, reimport, original).unwrap());
        let different = register(&store, &conversation);
        drop(
            store
                .admit(&conversation, different, b"different photo")
                .unwrap(),
        );
        let original_lock = first_turn
            .derivation_lock(source)
            .unwrap()
            .try_lock_owned()
            .unwrap();
        let reimport_lock = next_turn.derivation_lock(reimport).unwrap();
        assert!(reimport_lock.try_lock().is_err());
        assert!(
            next_turn
                .derivation_lock(different)
                .unwrap()
                .try_lock()
                .is_ok()
        );
        drop(original_lock);
        assert!(reimport_lock.try_lock().is_ok());
        drop(first_turn);

        assert!(next_turn.derived_assets(different).is_empty());
        for input in [source, reimport] {
            let candidates = next_turn.derived_assets(input);
            let [candidate] = candidates.as_slice() else {
                panic!("expected one derived asset, got {}", candidates.len());
            };
            assert_eq!(candidate.id, output);
            assert_eq!(candidate.derivation.source, source);
        }

        let changed_grant = AssetAccess::persistent(
            conversation.key.conversation.clone(),
            1,
            Arc::new(AssetFence::new().with_grant("another grant".to_owned())),
        );
        let other_id = register(&store, &changed_grant);
        drop(store.admit(&changed_grant, other_id, original).unwrap());
        assert!(
            session(Arc::clone(&store), changed_grant)
                .derived_assets(other_id)
                .is_empty()
        );

        let (fd, _) = received(b"small", "image/jpeg", AssetEncoding::Identity);
        metadata.bytes = 512;
        let failed = next_turn
            .register(fd, &metadata, "image.convert", "failure")
            .unwrap();
        assert_ne!(failed, output);
        assert_eq!(next_turn.derived_assets(source).len(), 1);
        next_turn.remove(output).unwrap();
        assert!(next_turn.derived_assets(reimport).is_empty());
        let pixels = b"\xff\xd8\xff rebuilt";
        let (fd, _) = received(pixels, "image/jpeg", AssetEncoding::Identity);
        metadata.bytes = pixels.len() as u64;
        let rebuilt = next_turn
            .register(fd, &metadata, "image.convert", "rebuild")
            .unwrap();
        assert_eq!(next_turn.derived_assets(reimport)[0].id, rebuilt);
        reclaim(&store, &conversation, rebuilt);
        assert!(next_turn.derived_assets(reimport).is_empty());
    }

    async fn single_asset_call_in_flight(
        store: &Arc<AssetStore>,
        conversation: &AssetAccess,
    ) -> (
        Arc<SessionAssets>,
        u64,
        dekopon_agent::attachment::PreparedRun,
    ) {
        let source = register(store, conversation);
        drop(
            store
                .admit(conversation, source, b"original photo")
                .unwrap(),
        );
        let turn = session(Arc::clone(store), conversation.clone());
        let (fd, mut metadata) = received(
            b"\xff\xd8\xff transformed",
            "image/jpeg",
            AssetEncoding::Identity,
        );
        metadata.derivation = Some(Derivation {
            source,
            key: "a".repeat(64),
            stdout: "{}\n".to_owned(),
        });
        let derived = turn
            .register(fd, &metadata, "image.convert", "convert")
            .unwrap();
        let argv = [dekopon_shell::Arg::Asset(
            dekopon_core::AssetNumber::parse(&format!("chat-asset:{source}")).unwrap(),
        )];
        let in_flight = dekopon_agent::attachment::ChatAssetInputs::new(Arc::clone(&turn) as _)
            .prepare_run_offering(&argv, 4, dekopon_broker_protocol::Reuse::Derived)
            .await
            .unwrap();
        let offered = in_flight.assets.rows[0].derived.as_deref().unwrap();
        assert_eq!(
            offered.iter().map(|asset| asset.id).collect::<Vec<_>>(),
            [derived]
        );
        (turn, derived, in_flight)
    }

    #[tokio::test]
    async fn a_reply_naming_an_offer_evicted_by_a_sibling_output_is_refused_as_evicted() {
        let store = store(40);
        let conversation = access("sibling");
        let (turn, derived, in_flight) = single_asset_call_in_flight(&store, &conversation).await;
        let (fd, plain) = received(
            &[7; 20],
            "application/octet-stream",
            AssetEncoding::Identity,
        );
        let sibling = turn.register(fd, &plain, "other.tool", "sibling").unwrap();
        assert!(
            store
                .pin(&conversation, sibling, Recency::Keep)
                .unwrap()
                .is_some()
        );
        let source = in_flight.assets.rows[0].id;
        drop(in_flight);
        assert!(matches!(
            turn.resolve_input(derived).await,
            Err(ChatAssetRefusal::Evicted)
        ));
        assert!(turn.derived_assets(source).is_empty());
    }

    #[tokio::test]
    async fn another_conversations_upload_is_admitted_while_a_single_asset_call_is_in_flight() {
        let store = store(40);
        let (_turn, _, in_flight) = single_asset_call_in_flight(&store, &access("busy")).await;
        let other = access("bystander");
        let upload = register(&store, &other);
        assert!(store.admit(&other, upload, &[9; 20]).is_ok());
        drop(in_flight);
    }

    #[tokio::test]
    async fn pathless_removal_closes_residency_and_disabled_intake_keeps_a_reference() {
        let store = store(3);
        let access = access("one");
        let session = session(Arc::clone(&store), access.clone());
        let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
        let id = session
            .register(fd, &metadata, "asset.attach", "invocation")
            .unwrap();
        session.remove(id).unwrap();
        assert_eq!(store.retention.lock().bytes, 0);
        assert!(inventory_rows(&session).is_empty());
        let disabled = Arc::new(AssetStore::with_retention(8, Duration::from_secs(600), 0));
        let disabled_session = SessionAssets::new(
            Arc::clone(&disabled),
            access.clone(),
            None,
            Handle::current(),
            NativeInputs::ALL,
        );
        let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
        let id = disabled_session
            .register(fd, &metadata, "asset.attach", "invocation")
            .unwrap();
        assert_eq!(disabled.get_inventory(&access)[0].id, id);
        assert_eq!(disabled.retention.lock().bytes, 0);
    }

    fn conversation_note(turn: &SessionAssets, inputs: NativeInputs) -> String {
        let files = turn
            .store
            .assets_for_access(&turn.access, Vec::new(), Instant::now());
        reference_note(&files, inputs, TextReader::Absent, 1024).text
    }

    #[tokio::test]
    async fn an_evicted_plugin_picture_loses_its_command_hint_in_the_next_note() {
        let mib = 1024 * 1024;
        let turn = session(store(12 * mib), access("picture"));
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.resize(9 * mib, 0);
        let encoded = STANDARD.encode(png);
        let (fd, metadata) = received(encoded.as_bytes(), "image/png", AssetEncoding::Base64);
        let id = turn.register(fd, &metadata, "image.edit", "large").unwrap();
        assert_eq!(
            conversation_note(&turn, NativeInputs::ALL),
            format!(
                "{NOTE_HEADER}\n  chat-asset:{id} — image.edit output (image/png, 9.0 MB) — too large to look at (over 8.0 MB); a command can take it as chat-asset:{id}]"
            )
        );
        let input = turn.resolve_input(id).await.unwrap();
        assert_eq!(input.blob.len(), 12 * mib);
        drop(input);

        let (fd, metadata) = received(b"new", "text/plain", AssetEncoding::Identity);
        let next = turn.register(fd, &metadata, "text.edit", "small").unwrap();
        let line = format!("chat-asset:{next} — text.edit output (text/plain, 3 B)");
        assert_eq!(
            conversation_note(&turn, NativeInputs::ALL),
            format!(
                "{NOTE_HEADER}\n  chat-asset:{id} — image.edit output — unavailable\n  {line}{NOTE_FOOTER}]"
            )
        );
        assert!(matches!(
            turn.resolve_input(id).await,
            Err(ChatAssetRefusal::Evicted)
        ));
        assert_eq!(turn.list(TextReader::Absent).collect::<Vec<_>>(), [line]);
    }

    #[tokio::test]
    async fn unstored_plugin_audio_leaves_fetch_advice_to_readable_files() {
        let store = store(8);
        let access = access("clip");
        let ogg = [AudioFormat::Ogg].into_iter().collect();
        let inputs = NativeInputs {
            audio: ogg,
            ..NativeInputs::ALL
        };
        let fetcher = Arc::new(Fetcher::default());
        let turn = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            Some(Arc::clone(&fetcher) as Arc<dyn AssetFetcher>),
            Handle::current(),
            inputs,
        );
        let (fd, metadata) = received(VOICE, "audio/ogg", AssetEncoding::Identity);
        let clip = turn.register(fd, &metadata, "audio.edit", "clip").unwrap();
        let missing = format!("\n  chat-asset:{clip} — audio.edit output — unavailable");
        for model in [
            inputs,
            NativeInputs {
                listener: ogg,
                ..NativeInputs::ALL
            },
            NativeInputs::ALL,
        ] {
            assert_eq!(
                conversation_note(&turn, model),
                format!("{NOTE_HEADER}{missing}]")
            );
        }

        let upload = register(&store, &access);
        drop(store.admit(&access, upload, b"aaa").unwrap());
        let (fd, metadata) = received(b"\x89PNG\r\n\x1a\n", "image/png", AssetEncoding::Identity);
        let image = turn.register(fd, &metadata, "image.edit", "small").unwrap();
        assert_eq!(
            store.pin(&access, upload, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        assert_eq!(
            conversation_note(&turn, inputs),
            format!(
                "{NOTE_HEADER}{missing}\n  chat-asset:{upload} — input.png (image/png, 3 B)\n  chat-asset:{image} — image.edit output (image/png, 8 B){NOTE_FOOTER_AUDIO}]"
            )
        );
        assert_eq!(
            turn.resolve_input(upload)
                .await
                .unwrap()
                .blob
                .read()
                .unwrap(),
            b"aaa"
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn oversized_plugin_media_goes_to_commands_in_both_file_lists() {
        use AssetEncoding::{Base64, Identity};
        let mib = 1024 * 1024;
        let png = &b"\x89PNG\r\n\x1a\n"[..];
        for (mime, prefix, encoding, len, action) in [
            ("image/png", png, Base64, 9 * mib, "look at"),
            ("image/png", png, Base64, 8 * mib + 1, "look at"),
            ("audio/ogg", b"OggS", Identity, 9 * mib, "hear"),
            ("audio/ogg", b"OggS", Base64, 9 * mib, "hear"),
            ("audio/ogg", b"OggS", Base64, 8 * mib, "hear"),
        ] {
            let store = store(64 * mib);
            let job = access("plugin-media");
            let inputs = NativeInputs {
                audio: [AudioFormat::Ogg].into_iter().collect(),
                ..NativeInputs::ALL
            };
            let turn = Arc::new(SessionAssets::new(
                Arc::clone(&store),
                job.clone(),
                None,
                Handle::current(),
                inputs,
            ));
            let mut raw = prefix.to_vec();
            raw.resize(len, 0);
            let bytes = match encoding {
                AssetEncoding::Identity => raw.clone(),
                AssetEncoding::Base64 => STANDARD.encode(&raw).into_bytes(),
            };
            let (fd, metadata) = received(&bytes, mime, encoding);
            let id = turn.register(fd, &metadata, "media.edit", "large").unwrap();
            let registered = store.assets_for_access(&job, Vec::new(), Instant::now());
            let note = reference_note(&registered, inputs, TextReader::Absent, 1024);
            let label = format!("media.edit output ({mime}, {})", kibibytes(len as u64));
            let viewer = Arc::clone(&turn);
            let fetched = tokio::task::spawn_blocking(move || viewer.fetch(id))
                .await
                .unwrap();
            if len == 8 * mib {
                let line = format!("chat-asset:{id} — {label}");
                assert_eq!(
                    note.text,
                    format!("{NOTE_HEADER}\n  {line}{NOTE_FOOTER_AUDIO}]")
                );
                assert_eq!(turn.list(TextReader::Absent).collect::<Vec<_>>(), [line]);
                assert_eq!(fetched.unwrap().data.len(), len);
                continue;
            }
            assert!(fetched.is_err());
            let line = |id| {
                format!(
                    "chat-asset:{id} — {label} — too large to {action} (over 8.0 MB); a command can take it as chat-asset:{id}"
                )
            };
            let input = turn.resolve_input(id).await.unwrap();
            assert_eq!(input.row.bytes, Some(bytes.len() as u64));
            assert_eq!(input.row.encoding, encoding);
            assert_eq!(
                GeneratedImage::new(input.blob, input.row.content_type, input.row.encoding)
                    .bytes()
                    .unwrap(),
                raw
            );
            assert_eq!(note.text, format!("{NOTE_HEADER}\n  {}]", line(id)));
            assert_eq!(
                turn.list(TextReader::Absent).collect::<Vec<_>>(),
                [line(id)]
            );
            let chat = access("chat");
            register(&store, &chat);
            let parent = SessionAssets::new(store, chat, None, Handle::current(), inputs);
            let alias = parent.job_asset(&job, id).unwrap();
            assert_ne!(alias, id);
            assert_eq!(parent.list(TextReader::Absent).next().unwrap(), line(alias));
        }
    }

    #[tokio::test]
    async fn encoded_intake_and_reference_budget_use_decoded_limits() {
        let store = store(64 * 1024 * 1024);
        let session = session(Arc::clone(&store), access("encoded-limits"));
        let raw = vec![0; dekopon_core::asset::MAX_DECODED_ASSET_BYTES];
        let encoded = STANDARD.encode(&raw);
        assert_eq!(encoded.len(), 11_184_812);
        let mut references = Vec::new();
        for _ in 0..5 {
            let (fd, metadata) = received(encoded.as_bytes(), "image/png", AssetEncoding::Base64);
            let id = session
                .register(fd, &metadata, "image.edit", "invocation")
                .unwrap();
            references.push(format!("chat-asset:{id}"));
        }
        assert_eq!(store.retention.lock().bytes, encoded.len());
        let registered = store.assets_for_access(&session.access, Vec::new(), Instant::now());
        let note = reference_note(&registered, NativeInputs::ALL, TextReader::Absent, 1024);
        assert!(note.text.ends_with(&format!("{NOTE_FOOTER}]")));
        let line = "chat-asset:5 — image.edit output (image/png, 8.0 MB)";
        assert!(note.text.contains(line));
        assert_eq!(session.list(TextReader::Absent).next().unwrap(), line);
        let inputs = ChatAssetInputs::new(Arc::<SessionAssets>::clone(&session));
        let argv = references
            .iter()
            .map(|text| dekopon_shell::Arg::Asset(dekopon_core::AssetNumber::parse(text).unwrap()))
            .collect::<Vec<_>>();
        let dekopon_agent::attachment::PreparedRun { assets, pins, .. } =
            inputs.prepare_run(&argv, 4).await.unwrap();
        assert_eq!(assets.descriptors.len(), 5);
        assert_eq!(
            pins.iter().map(DiskBlob::len).sum::<usize>(),
            5 * encoded.len()
        );
        drop((assets, pins));
        let over = vec![0; dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES + 1];
        for encoding in [AssetEncoding::Identity, AssetEncoding::Base64] {
            for len in [raw.len() + 1, over.len() - 1, over.len()] {
                let bytes = match encoding {
                    AssetEncoding::Identity => over[..len].to_vec(),
                    AssetEncoding::Base64 => STANDARD.encode(&over[..len]).into_bytes(),
                };
                let (fd, metadata) = received(&bytes, "image/png", encoding);
                let id = session
                    .register(fd, &metadata, "image.edit", "large")
                    .unwrap();
                let mut entries = store.entries.lock();
                let row = row_mut(&mut entries, &session.access.key, id).unwrap();
                if len == over.len() {
                    assert!(matches!(
                        row.state,
                        Attachment::NotStored(StoreFailure::DecodedTooLarge)
                    ));
                } else {
                    assert!(matches!(row.state, Attachment::Resident(_)));
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn http_probe_streams_nine_mib_into_chat_only_with_a_larger_grant() {
        use dekopon_broker_host::{
            BrokerHostError, BrokerHostLimits, BrokerProviderRegistry, HostCallRejection, Streams,
            asset::AssetInputs,
        };
        use dekopon_capability::{ProposedInvocation, broker::AuthorizationGate};
        use dekopon_test_support::{LoopbackServer, provider_fixture};

        let root = tempfile::tempdir().unwrap();
        let response_limit = 10 * 1024 * 1024;
        let mut registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits {
                max_http_response_bytes: response_limit,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        registry.set_assets(dekopon_http_host::asset::AssetDirectory::new(
            root.path().to_owned(),
            64 * 1024 * 1024,
        ));
        let session = session(store(64 * 1024 * 1024), access("stream"));
        let size = 9 * 1024 * 1024;
        for grant in [
            json!({"attach": true}),
            json!({"attach": true, "maxFileBytes": 41943040}),
        ] {
            let mut response =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n")
                    .into_bytes();
            response.resize(response.len() + size, b'x');
            let server = LoopbackServer::sequence([response]);
            let providers = serde_json::from_value(json!({"http-probe": {
                "constraints": {"timeoutMs": 30000, "http": {
                    "allowedHosts": [server.authority()], "allowedMethods": ["POST"], "maxRequests": 1,
                    "maxRequestBytes": 16384, "maxResponseBytes": response_limit, "allowPlaintextLoopback": true
                }},
                "capabilities": {"http-probe.fetch": {"constraints": {"asset": grant}}}
            }})).unwrap();
            let (sets, problems) =
                dekopon_brokerd::capabilities::constraint_sets(&providers, registry.manifests());
            assert!(problems.is_empty(), "{problems:?}");
            let (capability, set) = sets.into_iter().next().unwrap();
            let proposal = ProposedInvocation::new(
                "stream".parse().unwrap(),
                capability,
                dekopon_core::Actor::Agent {
                    agent: "probe".parse().unwrap(),
                },
                "00000000000000000000000000000001".parse().unwrap(),
                json!({"assetMode": "stream", "references": [], "uri": format!("{}/file", server.url())}),
            );
            let authorized = AuthorizationGate::new()
                .authorize(proposal, set.provider, set.constraints)
                .unwrap();
            let (stdout, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
            let inputs = AssetInputs {
                streams: Some(Streams {
                    stdin: None,
                    stdout: stdout.into(),
                }),
                ..Default::default()
            };
            let result = registry.invoke(authorized, None, inputs).await;
            let request = server.request_text().to_ascii_lowercase();
            assert!(request.starts_with("post /file http/1.1\r\n"));
            assert!(request.contains(&format!("\r\nhost: {}\r\n", server.authority())));
            assert!(!request.contains("authorization:"));
            assert!(server.recorded().is_empty());
            server.join();
            if grant.get("maxFileBytes").is_none() {
                let failure = result.unwrap_err();
                let BrokerHostError::HostCallRejected {
                    reason: HostCallRejection::AssetCallRejected(error),
                    ..
                } = *failure.error
                else {
                    panic!("{failure:?}")
                };
                assert_eq!(error.code.as_str(), "too-large");
                continue;
            }
            let assets = result.unwrap().assets;
            let [metadata] = assets.attached.as_slice() else {
                panic!("{assets:?}")
            };
            let fd = assets.files[metadata.descriptor as usize]
                .file()
                .try_clone()
                .unwrap();
            let id = session
                .register(fd.into(), metadata, "http-probe.fetch", "stream")
                .unwrap();
            let blob = session.scoped(id).pin().unwrap();
            assert_eq!(blob.len(), size);
            assert!(blob.read().unwrap().iter().all(|&byte| byte == b'x'));
        }
    }

    #[tokio::test]
    async fn decoded_prefix_sniff_logs_once_only_on_label_disagreement() {
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let session = session(store(1024), access("one"));
        let raw = b"\x89PNG\r\n\x1a\nPRIVATE_PAYLOAD";
        for encoding in [AssetEncoding::Identity, AssetEncoding::Base64] {
            let bytes = match encoding {
                AssetEncoding::Identity => raw.to_vec(),
                AssetEncoding::Base64 => STANDARD.encode(raw).into_bytes(),
            };
            for label in ["image/png", "image/jpeg"] {
                let before = capture
                    .text()
                    .matches("audit.event=\"gateway.asset.content_type_mismatch\"")
                    .count();
                let (fd, metadata) = received(&bytes, label, encoding);
                let id = session
                    .register(fd, &metadata, "image.edit", "invocation")
                    .unwrap();
                assert_eq!(
                    inventory_rows(&session)
                        .iter()
                        .find(|row| row.id == id)
                        .unwrap()
                        .content_type,
                    label
                );
                let after = capture
                    .text()
                    .matches("audit.event=\"gateway.asset.content_type_mismatch\"")
                    .count();
                assert_eq!(after - before, usize::from(label != "image/png"));
                assert_eq!(
                    GeneratedImage::new(
                        session.resolve_input(id).await.unwrap().blob,
                        label.to_owned(),
                        encoding
                    )
                    .bytes()
                    .unwrap(),
                    raw
                );
            }
        }
        let text = capture.text();
        assert!(!text.contains("PRIVATE_PAYLOAD") && !text.contains(&STANDARD.encode(raw)));
        assert!(text.contains("asset.detected_type") && text.contains("asset.sha256"));
    }
    #[tokio::test]
    async fn output_note_and_mismatch_label_are_bounded_at_128_characters() {
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let session = session(store(1024), access("one"));
        let slot = ReplyAttachments::new(
            AttachmentLimit::new(4, Holding::OneAtATime),
            Arc::<SessionAssets>::clone(&session),
            "local".to_owned(),
        );
        for length in [128, 129] {
            let label = "a".repeat(length);
            let (fd, metadata) = received(b"\x89PNG\r\n\x1a\n", &label, AssetEncoding::Identity);
            let note = slot.receive(
                [(metadata, fd)],
                vec![],
                vec![],
                ("image.edit", "invocation"),
                None,
            );
            assert!(note.contains(&"a".repeat(128)));
            assert!(!note.contains(&"a".repeat(129)));
            assert_eq!(
                inventory_rows(&session).last().unwrap().content_type,
                label,
                "only presentation is bounded, never the authoritative label"
            );
        }
        assert!(capture.text().contains(&"a".repeat(128)));
        assert!(!capture.text().contains(&"a".repeat(129)));
    }

    #[test]
    fn sniff_reads_only_the_decoded_prefix_at_twelve_bytes_and_one_past() {
        for length in [12, 13] {
            let mut bytes = b"RIFFxxxxWEBP".to_vec();
            bytes.resize(length, b'x');
            let raw = DiskBlob::from_bytes(&bytes).unwrap();
            assert_eq!(
                sniff(&raw, AssetEncoding::Identity).unwrap(),
                Some("image/webp")
            );
            let encoded = DiskBlob::from_bytes(STANDARD.encode(&bytes).as_bytes()).unwrap();
            assert_eq!(
                sniff(&encoded, AssetEncoding::Base64).unwrap(),
                Some("image/webp")
            );
        }
    }

    #[tokio::test]
    async fn the_tenth_send_queues_the_eleventh_refuses_and_a_new_turn_has_fresh_allowance() {
        let limit = AttachmentLimit::new(10, Holding::OneAtATime);
        let session = session(store(1024), access("one"));
        let slot = ReplyAttachments::new(
            limit,
            Arc::<SessionAssets>::clone(&session),
            "slack".to_owned(),
        );
        for index in 1..=11 {
            let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
            let id = session
                .register(fd, &metadata, "asset.attach", "invocation")
                .unwrap();
            let note = slot.receive(
                [],
                vec![],
                vec![AssetSend::Unnamed(id)],
                ("asset.send", "send"),
                None,
            );
            let expected = if index <= 10 {
                format!(
                    "[gateway: chat-asset:{id} will be attached to your final answer ({index} of 10); not sent yet]\n"
                )
            } else {
                format!(
                    "[gateway: chat-asset:{id} was not added to the reply: this reply already carries its limit of 10 attachments]\n"
                )
            };
            assert_eq!(note, expected);
        }
        assert_eq!(slot.remaining(), 0);
        let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
        assert_eq!(
            slot.receive(
                [(metadata, fd)],
                vec![],
                vec![],
                ("asset.attach", "invocation"),
                Some(AssetHint::Send),
            ),
            "[gateway: chat-asset:12 (text/plain, 3 stored bytes) is ready, not in your reply yet]\n"
        );
        assert_eq!(slot.take().len(), 10);
        slot.finish(dekopon_agent::attachment::FilesOutcome::Tried(
            vec![dekopon_agent::attachment::Attempt::Confirmed; 10],
        ));
        let next = ReplyAttachments::new(limit, session, "slack".to_owned());
        assert_eq!(next.remaining(), 10);
        next.receive(
            [],
            vec![],
            vec![AssetSend::Unnamed(1)],
            ("asset.send", "again"),
            None,
        );
        assert_eq!(next.remaining(), 10);
        assert!(next.take().is_empty());
    }

    #[tokio::test]
    async fn each_terminal_disposition_logs_once_and_only_failed_sends_leave_a_notice() {
        use dekopon_agent::attachment::{Attempt, FilesOutcome};
        use tracing_subscriber::prelude::*;
        for (disposition, error, attempt) in [
            (
                FilesOutcome::Abandoned,
                Some("turn ended before reply"),
                Attempt::Held,
            ),
            (
                FilesOutcome::Tried(Vec::new()),
                Some("delivery failed"),
                Attempt::Held,
            ),
            (
                FilesOutcome::Tried(vec![Attempt::Refused]),
                Some("delivery failed"),
                Attempt::Refused,
            ),
            (
                FilesOutcome::Tried(vec![Attempt::Unconfirmed]),
                Some("delivery unconfirmed"),
                Attempt::Unconfirmed,
            ),
            (
                FilesOutcome::Tried(vec![Attempt::Confirmed]),
                None,
                Attempt::Confirmed,
            ),
        ] {
            let capture = dekopon_test_support::CaptureLayer::workspace();
            let _guard = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let store = store(1024);
            let access = access("one");
            let session = session(Arc::clone(&store), access.clone());
            register(&store, &access);
            let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
            let id = session
                .register(fd, &metadata, "asset.attach", "invocation")
                .unwrap();
            assert_eq!(id, 2);
            let slot = ReplyAttachments::new(
                AttachmentLimit::new(4, Holding::OneAtATime),
                session,
                "local".to_owned(),
            );
            slot.receive(
                [],
                vec![],
                vec![AssetSend::Unnamed(id)],
                ("asset.send", "send"),
                None,
            );
            if disposition != FilesOutcome::Abandoned {
                drop(slot.take());
            }
            slot.finish(disposition.clone());
            slot.finish(disposition.clone());
            drop(slot);
            assert_eq!(
                capture
                    .text()
                    .matches("audit.event=\"agent.asset.send\"")
                    .count(),
                1
            );
            let dispatched = error.is_none();
            assert!(capture.text().contains(&format!("dispatched={dispatched}")));
            match error {
                Some(error) => assert!(capture.text().contains(error)),
                None => assert!(!capture.text().contains("error=")),
            }
            let file = vec![format!("asset-{id}.txt (chat-asset:{id})")];
            let expected = match attempt {
                Attempt::Held | Attempt::Refused => Some(UndeliveredFiles {
                    failed: file,
                    unconfirmed: Vec::new(),
                }),
                Attempt::Unconfirmed => Some(UndeliveredFiles {
                    failed: Vec::new(),
                    unconfirmed: file,
                }),
                Attempt::Confirmed => None,
            };
            assert_eq!(store.undelivered_files(&access), expected);
            assert_eq!(store.take_undelivered_files(&access), expected);
            assert!(store.take_undelivered_files(&access).is_none());
        }
    }

    #[tokio::test]
    async fn returning_untold_files_merges_new_failures_only_while_access_is_live() {
        let store = store(1024);
        let (alice, bob) = room_participants("files");
        let sender = session(Arc::clone(&store), alice.clone());
        let (fd, metadata) = received(b"abc", "text/plain", AssetEncoding::Identity);
        let id = sender
            .register(fd, &metadata, "asset.attach", "invocation")
            .unwrap();
        assert!(sender.send(id).unwrap().is_some());
        sender.delivery_failed(UndeliveredFiles {
            failed: vec![],
            unconfirmed: vec!["report.txt".into()],
        });
        let taken = store.take_undelivered_files(&alice).unwrap();
        let newer = UndeliveredFiles {
            failed: vec!["notes.txt".into()],
            unconfirmed: vec![],
        };
        store.keep_undelivered_files(&bob, newer.clone());
        store.keep_undelivered_files(&alice, taken);
        let both = store.take_undelivered_files(&alice).unwrap();
        assert_eq!(both.failed, newer.failed);
        assert_eq!(both.unconfirmed, ["report.txt"]);
        assert!(sender.send(id).unwrap().is_none());

        alice.participant.as_ref().unwrap().deactivate();
        store.keep_undelivered_files(&alice, both);
        assert!(store.undelivered_files(&bob).is_none());
    }

    fn room_participants(name: &str) -> (AssetAccess, AssetAccess) {
        let room =
            ConversationKey::shared(&"reviewer".parse().unwrap(), "slack", name).slack_room(None);
        let fence = Arc::new(AssetFence::room());
        let participant = || {
            AssetAccess::room(
                room.clone(),
                1,
                Arc::clone(&fence),
                Arc::new(AssetFence::new()),
            )
        };
        (participant(), participant())
    }

    fn upload(name: &str) -> PendingAsset {
        PendingAsset {
            name: name.into(),
            mime: "image/png".into(),
            size: Some(3),
            source: Some(AssetSourceRef::Telegram {
                file_id: name.into(),
            }),
        }
    }

    fn ids(store: &AssetStore, access: &AssetAccess) -> Vec<u64> {
        store
            .inventory(access)
            .iter()
            .map(|asset| asset.id)
            .collect()
    }

    #[tokio::test]
    async fn exhausted_asset_ids_refuse_registration_without_reusing_an_id() {
        let store = store(1024);
        let conversation = access("full");
        conversation.advance_asset_id(u64::MAX);
        store.next_one_shot_id.store(u64::MAX, Ordering::Release);
        let once = AssetAccess::one_shot(conversation.key.conversation.clone(), test_grant().hex());
        for access in [conversation, once] {
            let turn = session(Arc::clone(&store), access);
            let (fd, metadata) = received(b"photo", "image/png", AssetEncoding::Identity);
            assert_eq!(
                turn.register(fd, &metadata, "image.convert", "call"),
                Err(BlobError::Capacity)
            );
            assert_eq!(turn.register_thread_attachment(upload("next")), None);
            assert!(ids(&store, &turn.access).is_empty());
        }
    }

    #[tokio::test]
    async fn an_ended_participant_registers_nothing_while_the_room_lives() {
        let store = store(1024);
        let (alice, bob) = room_participants("ended-participant");
        let alice_session = session(Arc::clone(&store), alice.clone());
        let bob_session = session(Arc::clone(&store), bob.clone());
        assert_eq!(
            alice_session.register_thread_attachment(upload("first")),
            Some(1001)
        );
        alice.participant.as_ref().unwrap().deactivate();
        assert_eq!(
            alice_session.register_thread_attachment(upload("refused")),
            None
        );
        assert_eq!(bob.next_asset_id(), 1002);
        assert_eq!(ids(&store, &bob), [1001]);
        assert_eq!(
            bob_session.register_thread_attachment(upload("second")),
            Some(1002)
        );
        assert_eq!(ids(&store, &bob), [1001, 1002]);
    }

    #[tokio::test]
    async fn a_fetch_whose_starter_leaves_frees_the_room_row_for_the_next_reader() {
        let store = store(8);
        let (alice, bob) = room_participants("revoked-fetch");
        let id = register(&store, &alice);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let fetcher: Arc<dyn AssetFetcher> = Arc::new(Stalled {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let reader = |access: &AssetAccess| {
            SessionAssets::new(
                Arc::clone(&store),
                access.clone(),
                Some(Arc::clone(&fetcher)),
                Handle::current(),
                NativeInputs::ALL,
            )
        };
        let (alice_session, bob_session) = (reader(&alice), reader(&bob));
        let mut alice_read = alice_session.resolve_input(id);
        assert!(futures_util::poll!(&mut alice_read).is_pending());
        entered.notified().await;
        let mut bob_read = bob_session.resolve_input(id);
        assert!(futures_util::poll!(&mut bob_read).is_pending());
        alice.participant.as_ref().unwrap().deactivate();
        release.add_permits(1);
        assert_eq!(
            alice_read.await.map(|resolved| resolved.blob).unwrap_err(),
            ChatAssetRefusal::Revoked
        );
        drop(bob_read.await);
        match &row_mut(&mut store.entries.lock(), &bob.key, id)
            .unwrap()
            .state
        {
            Attachment::Registered => (),
            Attachment::Downloading(_)
            | Attachment::Resident(_)
            | Attachment::NotStored(_)
            | Attachment::Evicted
            | Attachment::PlatformGone => panic!("the abandoned attempt still owns the row"),
        }
        release.add_permits(1);
        assert_eq!(
            bob_session
                .resolve_input(id)
                .await
                .unwrap()
                .blob
                .read()
                .unwrap(),
            b"ok"
        );
    }

    #[tokio::test]
    async fn a_generated_file_is_named_for_its_capability_and_requester() {
        let store = store(1024);
        let access = access("named-output");
        let session = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            None,
            Handle::current(),
            NativeInputs::ALL,
        )
        .requested_by(Some("alice".parse().unwrap()));
        let (descriptor, metadata) = received(
            b"\x89PNG\r\n\x1a\npixels",
            "image/png",
            AssetEncoding::Identity,
        );
        let id = session
            .register(descriptor, &metadata, "gpt-image.edit", "invocation-1")
            .unwrap();
        assert_eq!(
            store.get_access(&access, id, Instant::now()).unwrap().name,
            "gpt-image.edit output for alice"
        );
    }
}
