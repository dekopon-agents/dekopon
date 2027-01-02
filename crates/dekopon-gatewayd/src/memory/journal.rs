pub(crate) mod records;

pub(crate) mod tools;
pub(crate) use tools::JournalMemoryTools;

use dekopon_concurrency::Mutex;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    num::{NonZeroU64, NonZeroUsize},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_agent::memory::{CapturedTurn, Item};
use dekopon_core::{AgentId, AssetNumber, asset::AssetKind};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use self::records::{Audience, Boot, Snapshot, walk};
use super::record::{
    ArrivedAsset, AssetRow, GrantDigest, RecordId, RetirementTold, RoomMessage, Slot, SummaryPlan,
    TurnId, TurnRecord,
};
use crate::{
    asset::{AssetRef, AssetSourceRef, ChatFile, PendingAsset},
    config::{MemoryWindow, memory::AttachmentSummaries},
    conversation::ROOM_JOURNAL_PREFIX,
    memory::engine::Replacement,
    spools::{Markers, Reason, Reclaimer, Stored},
};

const EXTENSION: &str = "jsonl";
const MOVED_EXTENSION: &str = "moved";
const WHATSAPP_MEDIA_LIFETIME: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Serialize, Deserialize)]
struct MovedThrough {
    through: String,
}

#[derive(Debug, Error)]
pub(crate) enum JournalError {
    #[error("could not read or write the conversation journal ({kind})")]
    Io { kind: io::ErrorKind },
    #[error("a conversation journal file did not parse and was discarded")]
    Corrupt(ResetReason),
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ResetReason {
    Damaged,
    NewerFormat(String),
}

impl From<io::Error> for JournalError {
    fn from(error: io::Error) -> Self {
        Self::Io { kind: error.kind() }
    }
}

impl JournalError {
    pub(crate) const DAMAGED: Self = Self::Corrupt(ResetReason::Damaged);

    pub(crate) const fn label(&self) -> &'static str {
        match self {
            Self::Io { .. } => "io",
            Self::Corrupt(_) => "corrupt",
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum AppendError {
    #[error(transparent)]
    Lost(#[from] JournalError),
    #[error("could not sync a written conversation turn")]
    Sync(#[source] JournalError),
}

impl From<io::Error> for AppendError {
    fn from(error: io::Error) -> Self {
        Self::Lost(error.into())
    }
}

impl AppendError {
    pub(crate) fn report(&self) {
        let (error, lost) = match self {
            Self::Lost(error) => (error, true),
            Self::Sync(error) => (error, false),
        };
        let kind = match error {
            JournalError::Io { kind } => Some(kind),
            JournalError::Corrupt(_) => None,
        };
        dekopon_core::warn_event!(
            event: "gateway_journal_append_failed",
            class: error.label(),
            error: error,
            error.kind = kind.map(tracing::field::debug),
            memory.turn.lost = lost
        );
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct CorruptStem {
    stem: String,
    reason: ResetReason,
}

#[derive(Debug, Error)]
pub(crate) enum RecallFailure {
    #[error("the conversation could not be recalled")]
    Io(#[source] JournalError),
    #[error("the conversation's journal did not parse")]
    Corrupt(CorruptStem),
}

impl RecallFailure {
    pub(crate) const fn label(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Corrupt(_) => "corrupt",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FollowMarker {
    pub at_ms: u64,
    pub until_ms: u64,
}

pub(crate) struct Recalled {
    pub next_notice: Option<dekopon_agent::arrival::PreviousTurn>,
    pub snapshot: Option<Snapshot>,
    pub assets: Vec<AssetRef>,
    pub next_asset_id: u64,
    pub grant_boundary: bool,
}

impl Recalled {
    pub(crate) fn contains_message(&self, incoming: &RoomMessage) -> bool {
        self.snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.records.iter().any(|record| {
                record.header.room_message.as_ref().is_some_and(|stored| {
                    stored.message_id == incoming.message_id && stored.author == incoming.author
                })
            })
        })
    }
}

pub(crate) struct Entry<'a> {
    pub at: SystemTime,
    pub grant: &'a GrantDigest,
    pub captured: &'a CapturedTurn,
    pub room_message: Option<RoomMessage>,
    pub plan: Option<SummaryPlan>,
    pub attachments: AttachmentSummaries,
    pub arrivals: &'a [Vec<u64>],
    pub inventory: &'a [AssetRef],
    pub next_asset_id: u64,
}

impl AssetRow {
    pub(crate) fn of(asset: &AssetRef) -> Self {
        Self {
            id: asset.id,
            at_ms: millis(asset.arrived),
            name: asset.name.clone(),
            mime: asset.mime.clone(),
            size: asset.size,
            source: asset.source.clone(),
        }
    }

    pub(crate) fn registered(self) -> AssetRef {
        PendingAsset {
            name: self.name,
            mime: self.mime,
            size: self.size,
            source: self.source,
        }
        .registered(self.id, UNIX_EPOCH + Duration::from_millis(self.at_ms))
    }
}

impl Entry<'_> {
    fn record(&self, id: RecordId) -> Result<(TurnRecord, Vec<ArrivedAsset>), JournalError> {
        let plan = self.plan.clone();
        let mut record = TurnRecord {
            next_notice: None,
            job_receipts: Vec::new(),
            retirements_told: Vec::new(),
            id,
            turn: TurnId(mint_turn_id()),
            at_ms: millis(self.at),
            grant: self.grant.clone(),
            room_message: self.room_message.clone(),
            model: self.captured.model.clone(),
            original: Vec::new(),
            summaries: plan
                .as_ref()
                .map_or_else(Vec::new, |plan| vec![Slot::Queued; plan.parts.len()]),
            plan,
            assets: Vec::new(),
            next_asset_id: 1,
        };
        let inbound: HashMap<_, _> = self
            .inventory
            .iter()
            .filter(|asset| asset.is_inbound())
            .map(|asset| (asset.id, asset))
            .collect();
        let mut registrations = self.arrivals.iter();
        for item in &self.captured.original {
            let arrivals = match item {
                Item::User(_) | Item::Steer(_) => registrations.next(),
                Item::Instruction(_)
                | Item::Quote(_)
                | Item::Assistant(_)
                | Item::Reasoning(_)
                | Item::Exchange(_)
                | Item::Asset(_)
                | Item::Step => None,
            };
            record.original.push(item.clone());
            for id in arrivals
                .into_iter()
                .flatten()
                .filter(|id| inbound.contains_key(id))
            {
                let number =
                    AssetNumber::try_from(*id).map_err(|_invalid| JournalError::DAMAGED)?;
                record.original.push(Item::Asset(number));
            }
        }
        record.assets = self.inventory.iter().map(AssetRow::of).collect();
        record.next_asset_id = self.next_asset_id;
        let mut arrived = Vec::new();
        for (item, original) in record.original.iter().enumerate() {
            let number = match original {
                Item::Asset(number) => *number,
                Item::Instruction(_)
                | Item::Quote(_)
                | Item::User(_)
                | Item::Steer(_)
                | Item::Assistant(_)
                | Item::Reasoning(_)
                | Item::Exchange(_)
                | Item::Step => continue,
            };
            let Some(asset) = inbound.get(&u64::from(number)) else {
                continue;
            };
            let kind = AssetKind::of(&asset.mime);
            arrived.push(ArrivedAsset {
                item: u32::try_from(item).map_err(|_invalid| JournalError::DAMAGED)?,
                number,
                kind,
                bytes: asset.size,
                summaries: record
                    .plan
                    .as_ref()
                    .filter(|_| self.attachments.summarizes(kind))
                    .map_or_else(Vec::new, |plan| vec![Slot::Queued; plan.parts.len()]),
            });
        }
        Ok((record, arrived))
    }
}

impl records::Header {
    fn spools(&self) -> impl Iterator<Item = (String, u64)> + '_ {
        self.spans
            .iter()
            .filter_map(|span| {
                if let records::Field::Result {
                    receipt: Some(receipt),
                    ..
                } = &span.field
                {
                    Some(receipt.as_ref())
                } else {
                    None
                }
            })
            .chain(&self.job_receipts)
            .filter_map(|receipt| receipt.spool().map(|(id, bytes)| (id.to_owned(), bytes)))
    }

    fn next_asset_id(&self) -> u64 {
        // Older rooms always wrote 1, even when their turns named files starting at 1001.
        if self.room_message.is_some() && self.next_asset_id == 1 {
            1 << 32
        } else {
            self.next_asset_id
        }
    }

    fn chat_files<'a>(&'a self, stem: &'a str) -> impl Iterator<Item = ChatFile> + 'a {
        self.assets.iter().map(move |asset| {
            ChatFile::new(
                stem.to_owned(),
                asset.id,
                Duration::from_millis(asset.at_ms),
            )
        })
    }
}

#[derive(Default)]
pub(crate) struct AssetReferences {
    pub(crate) files: HashSet<ChatFile>,
    pub(crate) lowest_next: Option<u64>,
}

impl AssetReferences {
    fn include(&mut self, stem: &str, header: &records::Header) {
        self.files.extend(header.chat_files(stem));
        // Forgetting a later turn can make any surviving header the newest one.
        let next = header.next_asset_id();
        self.lowest_next = Some(self.lowest_next.map_or(next, |prior| prior.min(next)));
    }
}

const DEFAULT_AGENT_BYTES: u64 = 64 * 1024 * 1024;

pub(crate) struct Limits {
    pub max_age: Duration,
    pub agent_ages: HashMap<String, Duration>,
    pub agent_bytes: HashMap<String, u64>,
    pub max_bytes_per_agent: u64,
}

impl Limits {
    #[cfg(test)]
    pub(crate) fn of_age(max_age: Duration) -> Self {
        Self {
            max_age,
            agent_ages: HashMap::new(),
            agent_bytes: HashMap::new(),
            max_bytes_per_agent: DEFAULT_AGENT_BYTES,
        }
    }
}

// Writers hold `lock`; readers open their own descriptor and never take it, because every rewrite
// renames a new file over the old one and so cannot move bytes under a held inode.
pub(crate) struct Journal {
    dir: PathBuf,
    max_age: Duration,
    pub(crate) agent_ages: HashMap<String, Duration>,
    pub(crate) agent_bytes: HashMap<String, u64>,
    pub(crate) max_bytes_per_agent: u64,
    retention: Duration,
    lock: Mutex<()>,
    reclaimer: OnceLock<Arc<Reclaimer>>,
    markers: Mutex<Option<Markers>>,
    #[cfg(test)]
    fail_next_append: std::sync::atomic::AtomicBool,
    assets: Mutex<Option<std::sync::Weak<Mutex<crate::asset::Retention>>>>,
}

impl Journal {
    #[cfg(test)]
    pub fn open(dir: &Path, retention: Duration) -> Result<Self, JournalError> {
        Self::open_at(dir, retention, SystemTime::now())
    }

    #[cfg(test)]
    pub(crate) fn open_at(
        dir: &Path,
        retention: Duration,
        now: SystemTime,
    ) -> Result<Self, JournalError> {
        Self::boot(
            dir,
            Limits::of_age(retention),
            retention,
            NonZeroUsize::new(64).expect("positive queue"),
            now,
        )
        .map(|(journal, _boot)| journal)
    }

    pub fn boot(
        dir: &Path,
        limits: Limits,
        retention: Duration,
        queue: NonZeroUsize,
        now: SystemTime,
    ) -> Result<(Self, Boot), JournalError> {
        let mut journal = Self::create(dir, limits.max_age, retention)?;
        journal.agent_ages = limits.agent_ages;
        journal.agent_bytes = limits.agent_bytes;
        journal.max_bytes_per_agent = limits.max_bytes_per_agent;
        journal.reset_legacy_files()?;
        let mut boot = Boot {
            reset: journal.expire(now)?,
            ..Boot::default()
        };
        journal.enforce_caps()?;
        journal.load_files(queue, &mut boot)?;
        Ok((journal, boot))
    }

    fn create(dir: &Path, max_age: Duration, retention: Duration) -> Result<Self, JournalError> {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            max_age,
            agent_ages: HashMap::new(),
            agent_bytes: HashMap::new(),
            max_bytes_per_agent: DEFAULT_AGENT_BYTES,
            retention,
            lock: Mutex::new("journal.writer", ()),
            reclaimer: OnceLock::new(),
            markers: Mutex::new("journal.markers", Default::default()),
            #[cfg(test)]
            fail_next_append: Default::default(),
            assets: Mutex::new("journal.assets", None),
        })
    }

    pub(crate) fn attach_spools(&self, client: dekopon_broker_protocol::BrokerClient) {
        self.reclaimer.get_or_init(|| {
            Arc::new(Reclaimer {
                client,
                runtime: tokio::runtime::Handle::current(),
            })
        });
    }

    fn read_markers(&self) -> Result<Markers, JournalError> {
        let mut markers = Markers::default();
        self.visit_headers(|_, header| markers.retain(header.spools()))?;
        Ok(markers)
    }

    pub(crate) fn spools_in_use(&self) -> Result<HashSet<String>, JournalError> {
        let _lock = self.lock.lock();
        let mut ids = self.refresh_markers()?;
        ids.extend(crate::spools::live_ids());
        Ok(ids)
    }

    #[cfg(test)]
    pub(crate) fn marked_spools(&self) -> Result<HashSet<String>, JournalError> {
        let _lock = self.lock.lock();
        self.refresh_markers()
    }

    fn refresh_markers(&self) -> Result<HashSet<String>, JournalError> {
        let markers = self.read_markers()?;
        let ids = markers.ids();
        *self.markers.lock() = Some(markers);
        Ok(ids)
    }

    fn retain_spools(&self, ids: impl Iterator<Item = (String, u64)>) {
        if let Some(markers) = self.markers.lock().as_mut() {
            markers.retain(ids);
        }
    }

    fn retire(&self, ids: &[(String, u64)], reason: Reason, retired: &mut Vec<Stored>) {
        let Some(owner) = self.reclaimer.get() else {
            return;
        };
        if ids.is_empty() {
            return;
        }
        if self.markers.lock().is_none() {
            match self.read_markers() {
                Ok(mut markers) => {
                    markers.retain(ids.iter().cloned());
                    *self.markers.lock() = Some(markers);
                }
                Err(error) => {
                    dekopon_core::warn_event!(event: "gateway_spool_references_failed", class: error.label(), error: &error);
                    return;
                }
            }
        }
        if let Some(markers) = self.markers.lock().as_mut() {
            markers.release(ids, owner, reason, retired);
        }
    }

    pub(crate) fn attach_assets(
        &self,
        assets: &std::sync::Arc<Mutex<crate::asset::Retention>>,
    ) -> Result<(), JournalError> {
        let _lock = self.lock.lock();
        *self.assets.lock() = Some(std::sync::Arc::downgrade(assets));
        let mut conversations = HashMap::<String, AssetReferences>::new();
        self.visit_headers(|stem, header| {
            conversations
                .entry(stem.to_owned())
                .or_default()
                .include(stem, header);
        })?;
        assets.lock().reconcile(conversations).map_err(blob_error)
    }

    fn attached_assets(&self) -> Option<Arc<Mutex<crate::asset::Retention>>> {
        self.assets
            .lock()
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
    }

    fn asset_references(&self, stem: &str) -> Result<AssetReferences, JournalError> {
        let mut references = AssetReferences::default();
        if let Some(snapshot) = self.record_snapshot(stem, true)? {
            for head in snapshot.records {
                references.include(stem, &head.header);
            }
        }
        Ok(references)
    }

    fn finish_pending_assets(&self, stem: &str, next_id: u64) -> Result<(), JournalError> {
        let Some(assets) = self.attached_assets() else {
            return Ok(());
        };
        let references = HashMap::from([(stem.to_owned(), self.asset_references(stem)?)]);
        let mut assets = assets.lock();
        assets
            .reconcile_conversations(references)
            .and_then(|()| assets.finish_pending(stem, next_id))
            .map_err(blob_error)
    }

    fn visit_headers(
        &self,
        mut visit: impl FnMut(&str, &records::Header),
    ) -> Result<(), JournalError> {
        for agent in fs::read_dir(&self.dir)? {
            let agent = agent?.path();
            if !is_agent_directory(&agent)? {
                continue;
            }
            for entry in fs::read_dir(&agent)? {
                let path = entry?.path();
                if !is_journal_file(&path)? {
                    continue;
                }
                let stem = path
                    .strip_prefix(&self.dir)
                    .map_err(|_outside| JournalError::DAMAGED)?
                    .with_extension("")
                    .to_string_lossy()
                    .into_owned();
                let snapshot = self
                    .record_snapshot(&stem, true)?
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
                for head in snapshot.records {
                    visit(&stem, &head.header);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn moved_through(&self, stem: &str) -> Result<Option<String>, JournalError> {
        match fs::read(self.dir.join(format!("{stem}.{MOVED_EXTENSION}"))) {
            Ok(bytes) => match serde_json::from_slice::<MovedThrough>(&bytes) {
                Ok(moved) => Ok(Some(moved.through)),
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_room_lineage_watermark_reset",
                        class: "corrupt",
                        error: &error
                    );
                    Ok(None)
                }
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn carried_through(&self, stem: &str, through: &str) -> Result<(), JournalError> {
        let _lock = self.lock.lock();
        if self
            .moved_through(stem)?
            .is_some_and(|current| current.as_str() > through)
        {
            return Ok(());
        }
        let path = self.dir.join(format!("{stem}.{MOVED_EXTENSION}"));
        if let Some(parent) = path.parent() {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
        }
        let temporary = path.with_extension("moved.tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        serde_json::to_writer(
            &mut file,
            &MovedThrough {
                through: through.to_owned(),
            },
        )
        .map_err(io::Error::from)?;
        fs::rename(&temporary, &path)?;
        Ok(())
    }

    pub fn recall(
        &self,
        stem: &str,
        audience: &Audience,
        window: MemoryWindow,
        now: SystemTime,
    ) -> Result<Recalled, RecallFailure> {
        let failed = |error: JournalError| match error {
            JournalError::Io { .. } => RecallFailure::Io(error),
            JournalError::Corrupt(reason) => RecallFailure::Corrupt(CorruptStem {
                stem: stem.to_owned(),
                reason,
            }),
        };
        let now_ms = millis(now);
        let horizon_ms = now_ms.saturating_sub(duration_millis(window.forget_after));
        let age_horizon_ms = now_ms.saturating_sub(duration_millis(self.age_for(stem)));
        let media_horizon_ms = now_ms.saturating_sub(duration_millis(WHATSAPP_MEDIA_LIFETIME));
        let limit = NonZeroUsize::new(window.limits.max_turns.saturating_mul(2).saturating_add(1))
            .unwrap_or(NonZeroUsize::MIN);
        let mut snapshot = match File::open(self.path(stem)) {
            Ok(file) => walk::window(file, limit).map_err(failed)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Recalled {
                    next_notice: None,
                    snapshot: None,
                    assets: Vec::new(),
                    next_asset_id: 1,
                    grant_boundary: false,
                });
            }
            Err(error) => return Err(failed(error.into())),
        };
        let cutoff = horizon_ms.max(age_horizon_ms);
        let current = |header: &records::Header| audience.admits(header, cutoff);
        let heard = snapshot
            .records
            .iter()
            .rposition(|head| !audience.matches(&head.header))
            .map_or(0, |index| index + 1);
        let grant_boundary = heard > 0
            && snapshot.records[heard..]
                .iter()
                .all(|head| current(&head.header));
        snapshot.records.drain(..heard);
        let next_notice = snapshot.records.last().and_then(|head| {
            let header = &head.header;
            let notice = header.next_notice.as_ref()?;
            current(header).then(|| notice.clone())
        });
        let newest = snapshot.records.last().filter(|head| current(&head.header));
        let (assets, next_asset_id) = newest.map_or((Vec::new(), 1), |newest| {
            let assets = newest
                .header
                .assets
                .iter()
                .filter(|asset| asset.at_ms >= horizon_ms)
                .map(|asset| {
                    let mut asset = asset.clone();
                    if let Some(AssetSourceRef::WhatsApp { .. }) = &asset.source
                        && asset.at_ms < media_horizon_ms
                    {
                        asset.source = None;
                    }
                    asset.registered()
                })
                .collect();
            (assets, newest.header.next_asset_id())
        });
        snapshot.records.retain(|head| current(&head.header));
        for head in &mut snapshot.records {
            audience.filter_reasoning(&mut head.header);
        }
        Ok(Recalled {
            next_notice,
            snapshot: Some(snapshot),
            assets,
            next_asset_id,
            grant_boundary,
        })
    }

    pub(crate) fn reset(&self, corrupt: CorruptStem) {
        let _lock = self.lock.lock();
        let _assets = AssetSync::of(self, &corrupt.stem);
        reset_file(&self.path(&corrupt.stem), corrupt.reason);
        *self.markers.lock() = None;
    }

    #[cfg(test)]
    pub fn append(
        &self,
        stem: &str,
        entry: &Entry<'_>,
    ) -> Result<Option<records::Header>, AppendError> {
        self.append_turn(stem, Vec::new(), None, Vec::new(), entry)
    }

    pub(crate) fn append_turn(
        &self,
        stem: &str,
        job_receipts: Vec<dekopon_core::spool::Receipt>,
        next_notice: Option<dekopon_agent::arrival::PreviousTurn>,
        retirements_told: Vec<RetirementTold>,
        entry: &Entry<'_>,
    ) -> Result<Option<records::Header>, AppendError> {
        let _lock = self.lock.lock();
        let _assets = AssetSync::of(self, stem);
        let path = self.path(stem);
        let next_record_id = match File::open(&path) {
            Ok(file) => match walk::window(file, NonZeroUsize::MIN) {
                Ok(snapshot) => {
                    snapshot.tail.trim(&path)?;
                    snapshot
                        .records
                        .last()
                        .map_or(NonZeroU64::MIN, |head| head.header.next_record_id)
                }
                Err(JournalError::Corrupt(reason)) => {
                    reset_file(&path, reason);
                    NonZeroU64::MIN
                }
                Err(error) => return Err(error.into()),
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => NonZeroU64::MIN,
            Err(error) => return Err(error.into()),
        };
        let (mut record, arrived) = entry.record(RecordId(next_record_id))?;
        record.job_receipts = job_receipts;
        record.next_notice = next_notice;
        record.retirements_told = retirements_told;
        let mut size = records::Counted(0);
        records::encode_record(&mut size, &record, arrived.clone())?;
        let agent = stem.split_once('/').map(|(agent, _)| agent);
        if agent.is_some_and(|agent| size.0 > self.agent_cap(agent)) {
            dekopon_core::warn_event!(
                event: "gateway_memory_retention_failed",
                class: "agent-byte-cap",
                encoded_bytes = size.0
            );
            return Ok(None);
        }
        if let Some(parent) = path.parent() {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&path)?;
        let assets_arrived = arrived.len();
        let slots_queued = record.summaries.len()
            + arrived
                .iter()
                .map(|asset| asset.summaries.len())
                .sum::<usize>();
        let header = records::append_to(&mut file, |file| {
            let mut buffered = io::BufWriter::with_capacity(64 * 1024, file);
            let result =
                records::encode_record(&mut buffered, &record, arrived).and_then(|header| {
                    #[cfg(test)]
                    if self.fail_next_append.swap(false, Ordering::Relaxed) {
                        let bytes = buffered.buffer();
                        let mut out: &File = buffered.get_ref();
                        out.write_all(&bytes[..bytes.len() / 2])?;
                        return Err(io::Error::from(io::ErrorKind::StorageFull).into());
                    }
                    buffered.flush()?;
                    Ok(header)
                });
            // A drop-time flush could publish a complete header just before rollback.
            drop(buffered.into_parts());
            result
        })?;
        self.retain_spools(header.spools());
        if let Some(assets) = self.attached_assets() {
            assets.lock().retain_record(header.chat_files(stem));
        }
        let sync = || {
            file.sync_all()?;
            if let Some(parent) = path.parent() {
                File::open(parent)?.sync_all()?;
            }
            File::open(&self.dir)?.sync_all()
        };
        sync().map_err(|error| AppendError::Sync(error.into()))?;
        tracing::info!(
            name: "gateway.memory.published",
            { memory.record.id = record.id.0.get(),
            memory.generation = record.turn.0,
            memory.record.bytes = size.0,
            memory.record.items = record.original.len(),
            memory.slots.queued = slots_queued,
            memory.assets.arrived = assets_arrived },
            "gateway.memory.published"
        );
        Ok(Some(header))
    }

    pub(crate) fn maintain(
        &self,
        stem: &str,
        now: SystemTime,
        next_asset_id: u64,
        requeue: &mut dyn FnMut(Replacement),
    ) {
        let mut retired = Vec::new();
        let _lock = self.lock.lock();
        let mut assets = AssetSync::of(self, stem);
        let maintained = (|| -> Result<(), JournalError> {
            // File mtimes are wall-clock, so the directory sweep never runs on a caller's clock.
            let _reset = self.sweep(SystemTime::now(), false, &mut assets, &mut retired)?;
            let path = self.path(stem);
            let horizon = millis(now).saturating_sub(duration_millis(self.age_for(stem)));
            match sweep_file(&path, horizon) {
                Ok(rewritten) => {
                    self.retire(&rewritten.spools, Reason::RecordAge, &mut retired);
                    expired(&rewritten.evicted, Expiry::RecordAge);
                    requeue(rewritten.replacement(stem));
                }
                Err(JournalError::Corrupt(reason)) => {
                    reset_file(&path, reason);
                }
                Err(error) => return Err(error),
            }
            if let Some((agent, _)) = stem.split_once('/') {
                self.enforce_agent_cap(agent, requeue, &mut assets, &mut retired)?;
            }
            self.finish_pending_assets(stem, next_asset_id)?;
            assets.changed.remove(stem);
            Ok(())
        })();
        if let Err(error) = maintained {
            dekopon_core::warn_event!(
                event: "gateway_journal_maintain_failed",
                class: error.label(),
                error: &error
            );
        }
    }

    pub(crate) fn forget(
        &self,
        stem: &str,
        turns: &BTreeSet<TurnId>,
        requeue: &mut dyn FnMut(Replacement),
    ) -> Result<BTreeSet<TurnId>, JournalError> {
        let mut retired = Vec::new();
        let _lock = self.lock.lock();
        let _assets = AssetSync::of(self, stem);
        let path = self.path(stem);
        match records::scan_path(&path) {
            Ok(snapshot) => {
                snapshot.tail.trim(&path)?;
            }
            Err(JournalError::Io {
                kind: io::ErrorKind::NotFound,
            }) => return Ok(BTreeSet::new()),
            Err(error) => return Err(error),
        }
        let mut removed = BTreeSet::new();
        let rewritten = records::rewrite_path(&path, |header| {
            let forgotten = turns.contains(&header.turn);
            if forgotten {
                removed.insert(header.turn);
            }
            !forgotten
        })?;
        if rewritten.survivors == 0 {
            remove(&path);
        }
        self.retire(&rewritten.spools, Reason::Forget, &mut retired);
        requeue(rewritten.replacement(stem));
        Ok(removed)
    }

    fn enforce_caps(&self) -> Result<(), JournalError> {
        let mut retired = Vec::new();
        let _lock = self.lock.lock();
        let mut assets = AssetSync::new(self);
        for entry in fs::read_dir(&self.dir)? {
            let path = entry?.path();
            if is_agent_directory(&path)?
                && let Some(agent) = path.file_name().and_then(|name| name.to_str())
            {
                self.enforce_agent_cap(agent, &mut |_replacement| {}, &mut assets, &mut retired)?;
            }
        }
        Ok(())
    }

    fn enforce_agent_cap(
        &self,
        agent: &str,
        requeue: &mut dyn FnMut(Replacement),
        assets: &mut AssetSync<'_>,
        retired: &mut Vec<Stored>,
    ) -> Result<(), JournalError> {
        let limit = self.agent_cap(agent);
        let directory = self.dir.join(agent);
        if !directory.try_exists()? {
            return Ok(());
        }
        let mut files = Vec::new();
        let mut total = 0u64;
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if is_journal_file(&path)? {
                let size = fs::metadata(&path)?.len();
                total = total.saturating_add(size);
                files.push((path, size));
            }
        }
        if total <= limit {
            return Ok(());
        }
        files.sort();
        let mut heads = Vec::new();
        for (index, (path, size)) in files.iter().enumerate() {
            let snapshot = match records::scan_path(path) {
                Ok(snapshot) => snapshot,
                Err(JournalError::Corrupt(reason)) => {
                    assets.changed.insert(agent_stem(agent, path));
                    removed(try_reset_file(path, reason, Some(*size)));
                    total = total.saturating_sub(*size);
                    continue;
                }
                Err(error) => return Err(error),
            };
            total = total.saturating_sub(snapshot.tail.trim(path)?);
            for head in snapshot.records {
                let cost = head
                    .header
                    .body_len
                    .saturating_add(serde_json::to_vec(&head.header).map_or(0, |h| h.len() as u64))
                    .saturating_add(7);
                heads.push((head.header.at_ms, index, head.header.id, cost));
            }
        }
        heads.sort_by(|left, right| (left.0, &files[left.1].0).cmp(&(right.0, &files[right.1].0)));
        let mut cut: BTreeMap<usize, BTreeSet<RecordId>> = BTreeMap::new();
        for (_, index, id, cost) in heads {
            if total <= limit {
                break;
            }
            total = total.saturating_sub(cost);
            cut.entry(index).or_default().insert(id);
        }
        for (index, ids) in cut {
            let path = &files[index].0;
            let stem = agent_stem(agent, path);
            assets.changed.insert(stem.clone());
            let rewritten = records::rewrite_path(path, |header| !ids.contains(&header.id))?;
            self.retire(&rewritten.spools, Reason::AgentCap, retired);
            expired(&rewritten.evicted, Expiry::AgentCap);
            requeue(rewritten.replacement(&stem));
            if rewritten.survivors == 0 {
                remove(path);
            }
        }
        Ok(())
    }

    fn agent_cap(&self, agent: &str) -> u64 {
        self.agent_bytes
            .get(agent)
            .copied()
            .unwrap_or(self.max_bytes_per_agent)
    }

    fn path(&self, stem: &str) -> PathBuf {
        self.dir.join(format!("{stem}.{EXTENSION}"))
    }

    pub(crate) fn age_horizon_ms(&self, stem: &str, now: SystemTime) -> u64 {
        millis(now).saturating_sub(duration_millis(self.age_for(stem)))
    }

    fn age_for(&self, stem: &str) -> Duration {
        stem.split_once('/')
            .and_then(|(agent, _)| self.agent_ages.get(agent))
            .copied()
            .unwrap_or(self.max_age)
    }

    fn reset_legacy_files(&self) -> Result<(), JournalError> {
        for entry in fs::read_dir(&self.dir)? {
            let path = entry?.path();
            if is_journal_file(&path)? {
                remove(&path);
                dekopon_core::warn_event!(event: "gateway_journal_reset", class: "legacy");
            }
        }
        Ok(())
    }

    fn expire(&self, now: SystemTime) -> Result<u32, JournalError> {
        let mut retired = Vec::new();
        let _lock = self.lock.lock();
        self.sweep(now, true, &mut AssetSync::new(self), &mut retired)
    }

    fn sweep(
        &self,
        now: SystemTime,
        records: bool,
        assets: &mut AssetSync<'_>,
        retired: &mut Vec<Stored>,
    ) -> Result<u32, JournalError> {
        let mut reset = 0_u32;
        let cutoff = now.checked_sub(self.retention);
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            if is_agent_directory(&path)? {
                let agent = path.file_name().unwrap_or_default().to_string_lossy();
                for file in fs::read_dir(&path)? {
                    let file = file?;
                    let file_path = file.path();
                    let expired_file = || -> io::Result<bool> {
                        let modified = file.metadata()?.modified()?;
                        Ok(cutoff.is_some_and(|limit| modified < limit))
                    };
                    if file_path
                        .extension()
                        .is_some_and(|extension| extension == MOVED_EXTENSION)
                        && expired_file()?
                    {
                        remove(&file_path);
                    }
                    if !is_journal_file(&file_path)? {
                        continue;
                    }
                    if expired_file()? {
                        assets.changed.insert(agent_stem(&agent, &file_path));
                        let mut evicted = Vec::new();
                        let mut spools = Vec::new();
                        match records::scan_path(&file_path) {
                            Ok(snapshot) => {
                                for head in snapshot.records {
                                    evicted.push(head.header.id);
                                    spools.extend(head.header.spools());
                                }
                            }
                            Err(JournalError::Corrupt(reason)) => {
                                if reset_file(&file_path, reason) {
                                    reset = reset.saturating_add(1);
                                    expired(&[], Expiry::FileAge);
                                }
                                continue;
                            }
                            Err(error) => {
                                dekopon_core::warn_event!(event: "gateway_spool_references_failed", class: error.label(), error: &error)
                            }
                        }
                        if remove(&file_path) {
                            self.retire(&spools, Reason::FileAge, retired);
                            expired(&evicted, Expiry::FileAge);
                        }
                    } else if records {
                        let stem = agent_stem(&agent, &file_path);
                        let horizon =
                            millis(now).saturating_sub(duration_millis(self.age_for(&stem)));
                        assets.changed.insert(stem);
                        match sweep_file(&file_path, horizon) {
                            Ok(rewritten) => {
                                self.retire(&rewritten.spools, Reason::RecordAge, retired);
                                expired(&rewritten.evicted, Expiry::RecordAge);
                            }
                            Err(JournalError::Corrupt(reason)) => {
                                if reset_file(&file_path, reason) {
                                    reset = reset.saturating_add(1);
                                }
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
        }
        Ok(reset)
    }
}

fn blob_error(error: dekopon_model::asset::BlobError) -> JournalError {
    match error {
        dekopon_model::asset::BlobError::Io(kind) => JournalError::Io { kind },
        dekopon_model::asset::BlobError::TooLarge
        | dekopon_model::asset::BlobError::Disabled
        | dekopon_model::asset::BlobError::Capacity
        | dekopon_model::asset::BlobError::Unknown
        | dekopon_model::asset::BlobError::Reclaimed
        | dekopon_model::asset::BlobError::Unauthorized
        | dekopon_model::asset::BlobError::LengthChanged => JournalError::DAMAGED,
    }
}

fn reset_file(path: &Path, reason: ResetReason) -> bool {
    removed(try_reset_file(path, reason, None))
}

fn try_reset_file(path: &Path, reason: ResetReason, size: Option<u64>) -> io::Result<()> {
    let size = size.map_or_else(|| path.metadata().map(|metadata| metadata.len()), Ok);
    fs::remove_file(path)?;
    let (class, kind) = match reason {
        ResetReason::Damaged => ("damaged", None),
        ResetReason::NewerFormat(kind) => ("newer_format", Some(kind)),
    };
    dekopon_core::warn_event!(
        event: "gateway_journal_reset",
        class: class,
        agent = path.parent().and_then(Path::file_name).and_then(|name| name.to_str()),
        file.name = path.file_name().and_then(|name| name.to_str()),
        file.size = size.as_ref().ok().copied(),
        file.metadata_error = size.err().map(|error| tracing::field::debug(error.kind())),
        memory.unknown_kind = kind.as_deref()
    );
    Ok(())
}

// Dropped while its holder still has the writer lock, so nothing else can change these files.
struct AssetSync<'a> {
    journal: &'a Journal,
    changed: BTreeSet<String>,
}

impl<'a> AssetSync<'a> {
    fn new(journal: &'a Journal) -> Self {
        Self {
            journal,
            changed: BTreeSet::new(),
        }
    }

    fn of(journal: &'a Journal, stem: &str) -> Self {
        Self {
            journal,
            changed: BTreeSet::from([stem.to_owned()]),
        }
    }
}

impl Drop for AssetSync<'_> {
    fn drop(&mut self) {
        let failed = |error: JournalError| {
            dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.label(),
                error: &error
            );
        };
        let Some(assets) = self.journal.attached_assets() else {
            return;
        };
        let mut conversations = HashMap::new();
        for stem in std::mem::take(&mut self.changed) {
            match self.journal.asset_references(&stem) {
                Ok(references) => {
                    conversations.insert(stem, references);
                }
                Err(error) => failed(error),
            }
        }
        if conversations.is_empty() {
            return;
        }
        if let Err(error) = assets.lock().reconcile_conversations(conversations) {
            failed(blob_error(error));
        }
    }
}

fn agent_stem(agent: &str, path: &Path) -> String {
    let file = path.file_stem().unwrap_or_default().to_string_lossy();
    format!("{agent}/{file}")
}

fn is_agent_directory(path: &Path) -> io::Result<bool> {
    Ok(path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.parse::<AgentId>().is_ok())
        && path.metadata()?.is_dir())
}

fn is_journal_file(path: &Path) -> io::Result<bool> {
    Ok(path
        .extension()
        .is_some_and(|extension| extension == EXTENSION)
        && path
            .file_stem()
            .and_then(|name| name.to_str())
            .is_some_and(|stem| {
                let digest = stem.strip_prefix(ROOM_JOURNAL_PREFIX).unwrap_or(stem);
                digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        && path.metadata()?.is_file())
}

fn remove(path: &Path) -> bool {
    removed(fs::remove_file(path))
}

fn removed(result: io::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_journal_remove_failed",
                class: error.kind(),
                error: &error
            );
            false
        }
    }
}

pub(crate) fn mint_turn_id() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = millis(SystemTime::now()).saturating_mul(1_000_000);
    let next = |last: u64| now.max(last.saturating_add(1));
    LAST.try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
        Some(next(last))
    })
    .map_or(now, next)
}

pub(crate) fn millis(at: SystemTime) -> u64 {
    duration_millis(at.duration_since(UNIX_EPOCH).unwrap_or_default())
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn sweep_file(path: &Path, horizon: u64) -> Result<records::Rewritten, JournalError> {
    let current = match records::scan_path(path) {
        Ok(snapshot) => {
            snapshot.tail.trim(path)?;
            snapshot
                .records
                .iter()
                .all(|head| head.header.at_ms >= horizon)
        }
        Err(JournalError::Io {
            kind: io::ErrorKind::NotFound,
        }) => true,
        Err(error) => return Err(error),
    };
    if current {
        return Ok(records::Rewritten::default());
    }
    let rewritten = records::rewrite_path(path, |header| header.at_ms >= horizon)?;
    if rewritten.survivors == 0 {
        remove(path);
    }
    Ok(rewritten)
}

#[derive(Clone, Copy)]
enum Expiry {
    FileAge,
    RecordAge,
    AgentCap,
}

fn expired(evicted: &[RecordId], reason: Expiry) {
    let whole_file = match reason {
        Expiry::FileAge => true,
        Expiry::RecordAge | Expiry::AgentCap => false,
    };
    if evicted.is_empty() && !whole_file {
        return;
    }
    let ids: Vec<String> = evicted.iter().map(|id| id.0.to_string()).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    dekopon_telemetry::with_event_string_array("memory.record.ids", &ids, || {
        tracing::info!(
            name: "gateway.journal.expired",
            { memory.records.evicted = evicted.len(),
            memory.expiry.reason = match reason {
                Expiry::FileAge => "file-age",
                Expiry::RecordAge => "record-age",
                Expiry::AgentCap => "agent-cap",
            } },
            "gateway.journal.expired"
        );
    });
}

#[cfg(test)]
impl Journal {
    pub(crate) fn fail_next_append(&self) {
        self.fail_next_append.store(true, Ordering::Relaxed);
    }

    #[track_caller]
    pub(crate) fn hold_io_for_test(&self) -> dekopon_concurrency::MutexGuard<'_, ()> {
        self.lock.lock()
    }
}

#[cfg(test)]
mod tests;
