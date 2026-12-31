use super::*;
use crate::memory::journal::AssetReferences;
use dekopon_core::private_file::{
    Placed, TemporarySweep, place_private_file_with, sweep_stale_temporaries,
};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::sync::mpsc::{Receiver, SyncSender};
use std::{
    collections::HashSet,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Refill {
    Platform,
    None,
}

impl Refill {
    pub(super) fn of(source: &AssetSourceRef) -> Self {
        match source {
            AssetSourceRef::Fauxlack { .. }
            | AssetSourceRef::Slack { .. }
            | AssetSourceRef::Discord { .. }
            | AssetSourceRef::Telegram { .. }
            | AssetSourceRef::WhatsApp { .. } => Self::Platform,
            AssetSourceRef::Generated { .. } => Self::None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum RefetchOutcome {
    Refetched,
    PlatformGone,
    Revoked,
    Unavailable,
}
impl RefetchOutcome {
    fn label(self) -> &'static str {
        match self {
            Self::Refetched => "refetched",
            Self::PlatformGone => "platform-gone",
            Self::Revoked => "revoked",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) enum StoreFailure {
    BudgetTooSmall,
    StoredTooLarge,
    DecodedTooLarge,
    AllPinned,
    Io,
}

impl StoreFailure {
    fn label(self) -> &'static str {
        match self {
            Self::BudgetTooSmall => "budget-too-small",
            Self::StoredTooLarge => "stored-too-large",
            Self::DecodedTooLarge => "decoded-too-large",
            Self::AllPinned => "all-pinned",
            Self::Io => "io",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(crate) struct ChatFile {
    stem: String,
    id: u64,
    at_ms: u64,
}

impl ChatFile {
    fn of(stem: String, asset: &AssetRef) -> Self {
        Self::new(
            stem,
            asset.id,
            asset.arrived.duration_since(UNIX_EPOCH).unwrap_or_default(),
        )
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of::<Self>() + self.stem.len()
    }

    pub(crate) fn new(stem: String, id: u64, arrived: Duration) -> Self {
        Self {
            stem,
            id,
            at_ms: arrived.as_millis() as u64,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
struct StoredKey {
    #[serde(flatten)]
    file: ChatFile,
    grant: String,
}

pub(super) struct Sought {
    key: StoredKey,
    continuity: ContinuityPolicy,
}

impl Sought {
    pub(super) fn of(key: &AssetStateKey, asset: &AssetRef) -> Self {
        Self {
            key: StoredKey {
                file: ChatFile::of(key.conversation.journal_stem(), asset),
                grant: key.grant.as_ref().clone(),
            },
            continuity: key.continuity,
        }
    }

    pub(super) fn file(self) -> ChatFile {
        self.key.file
    }

    fn finds(&self, stored: &StoredKey) -> bool {
        self.key.file == stored.file
            && match self.continuity {
                ContinuityPolicy::Relaxed => true,
                ContinuityPolicy::Paranoid => self.key.grant == stored.grant,
            }
    }
}

#[derive(Deserialize, Serialize)]
struct Binding {
    key: StoredKey,
    digest: Option<String>,
    failure: Option<StoreFailure>,
    class: Refill,
    retained: bool,
    #[serde(default = "identity_encoding", skip_serializing_if = "is_identity")]
    encoding: AssetEncoding,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sent: bool,
}

const fn identity_encoding() -> AssetEncoding {
    AssetEncoding::Identity
}

fn is_identity(encoding: &AssetEncoding) -> bool {
    *encoding == identity_encoding()
}

#[derive(Deserialize, Serialize)]
struct StoredFile {
    len: usize,
    used: u64,
    resident: bool,
    #[serde(skip)]
    data: Option<DiskBlob>,
}

impl StoredFile {
    fn blob(&self, dir: Option<&Path>, digest: &str) -> Result<DiskBlob, BlobError> {
        if let Some(data) = &self.data {
            return Ok(data.clone());
        }
        let dir = dir.ok_or(BlobError::Reclaimed)?;
        DiskBlob::from_descriptor(File::open(dir.join("blobs").join(digest))?.into(), self.len)
    }
}

#[derive(Deserialize, Serialize)]
struct Index {
    version: u8,
    clock: u64,
    bindings: Vec<Binding>,
    #[serde(default, skip_serializing_if = "HashSet::is_empty")]
    removed: HashSet<ChatFile>,
    files: HashMap<String, StoredFile>,
}

struct IndexDigest(Sha256);

impl Write for IndexDigest {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) struct Retention {
    pub(super) budget: usize,
    pub(super) bytes: usize,
    pub(super) released: VecDeque<RetentionKey>,
    dir: Option<PathBuf>,
    index: Index,
    persisted: Option<[u8; 32]>,
    references: HashSet<ChatFile>,
    running: HashMap<Arc<str>, usize>,
    orphans: Vec<DiskBlob>,
    starting: bool,
    publications: Vec<Arc<PublicationRange>>,
    #[cfg(test)]
    pub(super) after_publish_error: Option<io::ErrorKind>,
    #[cfg(test)]
    pub(super) before_recency_save: Option<(SyncSender<()>, Receiver<()>)>,
    #[cfg(test)]
    binding_publications: HashMap<StoredKey, usize>,
}

impl Retention {
    pub(super) fn new(budget: usize) -> Self {
        Self {
            budget,
            bytes: 0,
            released: VecDeque::new(),
            dir: None,
            persisted: None,
            references: HashSet::new(),
            running: HashMap::new(),
            orphans: Vec::new(),
            starting: false,
            publications: Vec::new(),
            #[cfg(test)]
            after_publish_error: None,
            #[cfg(test)]
            before_recency_save: None,
            #[cfg(test)]
            binding_publications: HashMap::new(),
            index: Index {
                version: 2,
                clock: 0,
                bindings: Vec::new(),
                removed: HashSet::new(),
                files: HashMap::new(),
            },
        }
    }

    pub(super) fn open(dir: &Path, budget: usize) -> Result<Self, BlobError> {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir.join("blobs"))?;
        for directory in [dir.to_owned(), dir.join("blobs")] {
            let metadata = fs::symlink_metadata(&directory)?;
            if !metadata.is_dir() || metadata.uid() != crate::current_uid() {
                return Err(BlobError::Io(io::ErrorKind::PermissionDenied));
            }
            fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
        }
        let mut store = Self::new(budget);
        store.dir = Some(dir.to_owned());
        store.starting = true;
        let mut loaded = false;
        store.index = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(dir.join("index.json"))
        {
            Ok(file) => {
                loaded = true;
                if file.metadata()?.uid() != crate::current_uid() {
                    return Err(BlobError::Io(io::ErrorKind::PermissionDenied));
                }
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
                serde_json::from_reader(file).map_err(|error: serde_json::Error| {
                    BlobError::Io(error.io_error_kind().unwrap_or(io::ErrorKind::InvalidData))
                })?
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => store.index,
            Err(error) => return Err(error.into()),
        };
        if store.index.version != 2 {
            return Err(BlobError::Io(io::ErrorKind::InvalidData));
        }
        if loaded {
            store.persisted = Some(store.index_digest()?);
        }
        for (digest, file) in &mut store.index.files {
            if digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            {
                return Err(BlobError::Io(io::ErrorKind::InvalidData));
            }
            match fs::metadata(dir.join("blobs").join(digest)) {
                Ok(metadata)
                    if metadata.is_file() && metadata.len() == file.len as u64 && file.resident =>
                {
                    store.bytes = store
                        .bytes
                        .checked_add(file.len.max(1))
                        .ok_or(BlobError::TooLarge)?;
                }
                Ok(_) => file.resident = false,
                Err(error) if error.kind() == io::ErrorKind::NotFound => file.resident = false,
                Err(error) => return Err(error.into()),
            }
        }
        match fs::remove_file(dir.join("index.pending")) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        for outcome in sweep_stale_temporaries(&dir.join("index.json"), None) {
            if let TemporarySweep::Failed { source, .. } = outcome {
                return Err(source.into());
            }
        }
        store.persist()?;
        Ok(store)
    }

    pub(super) fn report_startup(&self) -> Result<(), BlobError> {
        if let Some(dir) = &self.dir {
            let stats = rustix::fs::statvfs(dir).map_err(io::Error::from)?;
            tracing::info!(name: "gateway.asset.store_started", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.store_started",
                asset.store.path = %dir.display(), asset.store.free_bytes = stats.f_bavail.saturating_mul(stats.f_frsize),
                asset.store.budget_bytes = self.budget }, "gateway.asset.store_started");
        }
        Ok(())
    }

    fn index_digest(&self) -> Result<[u8; 32], BlobError> {
        let mut digest = IndexDigest(Sha256::new());
        serde_json::to_writer(&mut digest, &self.index).map_err(|error| {
            BlobError::Io(error.io_error_kind().unwrap_or(io::ErrorKind::InvalidData))
        })?;
        Ok(digest.0.finalize().into())
    }

    fn persist(&mut self) -> Result<(), BlobError> {
        match self.place_index()? {
            Placed::Synced => Ok(()),
            Placed::Unsynced(error) => {
                self.persisted = None;
                Err(error.source.into())
            }
        }
    }

    fn place_index(&mut self) -> Result<Placed, BlobError> {
        if let Some(dir) = &self.dir {
            let digest = self.index_digest()?;
            if self.persisted == Some(digest) {
                return Ok(Placed::Synced);
            }
            validate_pending_index(&dir.join("index.pending"))?;
            let placed = place_private_file_with(&dir.join("index.json"), |file| {
                if file.metadata()?.uid() != crate::current_uid() {
                    return Err(io::Error::from(io::ErrorKind::PermissionDenied));
                }
                serde_json::to_writer(file, &self.index).map_err(|error| {
                    io::Error::from(error.io_error_kind().unwrap_or(io::ErrorKind::InvalidData))
                })
            })
            .map_err(|error| error.source)?;
            self.persisted = Some(digest);
            return Ok(placed);
        }
        Ok(Placed::Synced)
    }

    pub(super) fn miss(&self, id: u64, bytes: usize, reason: &'static str) {
        tracing::info!(name: "gateway.asset.retention_miss", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.retention_miss",
            asset.id = id, asset.bytes = bytes, asset.budget = self.budget, reason }, "gateway.asset.retention_miss");
    }

    pub(super) fn size_limit(&self) -> usize {
        self.budget
            .min(dekopon_model::asset::MAX_STORED_ATTACHMENT_BYTES)
    }

    pub(super) fn check_size(&self, id: u64, bytes: usize) -> Result<(), BlobError> {
        if self.budget == 0 {
            self.miss(id, bytes, "disabled");
            return Err(BlobError::Disabled);
        }
        if bytes > self.size_limit() {
            self.miss(id, bytes, "oversized");
            return Err(BlobError::TooLarge);
        }
        Ok(())
    }

    pub(super) fn failure(&self, len: usize, error: BlobError) -> StoreFailure {
        match error {
            BlobError::TooLarge if len.max(1) > self.budget => StoreFailure::BudgetTooSmall,
            BlobError::TooLarge if len > dekopon_model::asset::MAX_STORED_ATTACHMENT_BYTES => {
                StoreFailure::StoredTooLarge
            }
            BlobError::TooLarge => StoreFailure::DecodedTooLarge,
            BlobError::Capacity => StoreFailure::AllPinned,
            BlobError::Io(_) => StoreFailure::Io,
            BlobError::LengthChanged => StoreFailure::Io,
            BlobError::Disabled
            | BlobError::Unknown
            | BlobError::Reclaimed
            | BlobError::Unauthorized => StoreFailure::Io,
        }
    }

    pub(super) fn lookup(&self, key: &AssetStateKey, asset: &mut AssetRef) -> Attachment {
        let sought = Sought::of(key, asset);
        let Some(binding) = self
            .index
            .bindings
            .iter()
            .find(|binding| sought.finds(&binding.key))
        else {
            return match asset.source.as_ref().map(Refill::of) {
                Some(Refill::None) => Attachment::Evicted,
                Some(Refill::Platform) | None => Attachment::Registered,
            };
        };
        asset.encoding = binding.encoding;
        asset.sent = binding.sent;
        match (&binding.digest, binding.failure) {
            (_, Some(reason)) => Attachment::NotStored(reason),
            (Some(digest), None) => {
                let Some(file) = self.index.files.get(digest).filter(|file| file.resident) else {
                    return Attachment::Evicted;
                };
                if asset.encoded_media() && self.budget > 0 {
                    match file.blob(self.dir.as_deref(), digest).and_then(|data| {
                        GeneratedImage::new(data, asset.mime.clone(), asset.encoding).decoded_len()
                    }) {
                        Ok(len) => asset.decoded_size = Some(len as u64),
                        Err(error) => dekopon_core::warn_event!(
                            event: "gateway_asset_decoded_size_failed",
                            class: error.category(),
                            error: &error, asset.id = asset.id
                        ),
                    }
                }
                Attachment::Resident(digest.clone())
            }
            (None, None) => Attachment::Registered,
        }
    }

    pub(super) fn record_failure(
        &mut self,
        key: &AssetStateKey,
        asset: &AssetRef,
        error: BlobError,
    ) -> Attachment {
        if error == BlobError::Disabled {
            return Attachment::Registered;
        }
        match error {
            BlobError::Io(_)
            | BlobError::LengthChanged
            | BlobError::Unknown
            | BlobError::Reclaimed
            | BlobError::Unauthorized => {
                tracing::info!(name: "gateway.asset.retention_miss", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.retention_miss",
                    asset.id = asset.id, asset.bytes = asset.size.unwrap_or_default(), asset.budget = self.budget,
                    reason = "storage", error = %error }, "gateway.asset.retention_miss");
            }
            BlobError::TooLarge
                if asset.size.unwrap_or_default() <= self.budget as u64
                    && asset.size.unwrap_or_default()
                        <= dekopon_model::asset::MAX_STORED_ATTACHMENT_BYTES as u64 =>
            {
                self.miss(
                    asset.id,
                    asset.size.unwrap_or_default() as usize,
                    "oversized",
                );
            }
            BlobError::TooLarge | BlobError::Disabled | BlobError::Capacity => (),
        }
        let reason = self.failure(asset.size.unwrap_or_default() as usize, error);
        tracing::info!(name: "gateway.asset.store_failed", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.store_failed",
            reason = reason.label(), asset.bytes = asset.size.unwrap_or_default(),
            asset.store.bytes = self.bytes, asset.store.budget_bytes = self.budget }, "gateway.asset.store_failed");
        let sought = Sought::of(key, asset);
        self.index
            .bindings
            .retain(|binding| !sought.finds(&binding.key));
        self.index.bindings.push(Binding {
            retained: self.references.contains(&sought.key.file),
            key: sought.key,
            digest: None,
            failure: Some(reason),
            encoding: asset.encoding,
            sent: asset.sent,
            class: asset.source.as_ref().map_or(Refill::Platform, Refill::of),
        });
        if let Err(error) = self.persist() {
            dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.category(),
                error: &error
            );
        }
        Attachment::NotStored(reason)
    }

    pub(super) fn is_bound(&self, key: &AssetStateKey, asset: &AssetRef, digest: &str) -> bool {
        let sought = Sought::of(key, asset);
        self.resident(digest)
            && self.index.bindings.iter().any(|binding| {
                sought.finds(&binding.key) && binding.digest.as_deref() == Some(digest)
            })
    }

    pub(super) fn pin(&mut self, digest: &str, recency: Recency) -> Result<DiskBlob, BlobError> {
        let file = self
            .index
            .files
            .get_mut(digest)
            .ok_or(BlobError::Reclaimed)?;
        if !file.resident {
            return Err(BlobError::Reclaimed);
        }
        let data = file.blob(self.dir.as_deref(), digest)?;
        if file.data.is_none() {
            file.data = Some(data.clone());
        }
        match recency {
            Recency::Touch => {
                self.index.clock += 1;
                file.used = self.index.clock;
                #[cfg(test)]
                if let Some((paused, resume)) = self.before_recency_save.take() {
                    paused.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                self.persist()?;
            }
            Recency::Keep => (),
        }
        Ok(data)
    }

    pub(super) fn resident(&self, digest: &str) -> bool {
        self.resident_len(digest).is_some()
    }

    pub(super) fn resident_len(&self, digest: &str) -> Option<usize> {
        self.index
            .files
            .get(digest)
            .filter(|file| file.resident)
            .map(|file| file.len)
    }

    pub(super) fn refetch(&self, outcome: RefetchOutcome) {
        tracing::info!(name: "gateway.asset.refetch", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.refetch",
            outcome = outcome.label(), asset.store.bytes = self.bytes,
            asset.store.budget_bytes = self.budget }, "gateway.asset.refetch");
    }

    pub(super) fn reserve(&mut self, id: u64, len: usize) -> Result<(), BlobError> {
        self.check_size(id, len)?;
        self.sweep();
        let needed = (self.bytes + len.max(1)).saturating_sub(self.budget);
        if needed == 0 {
            return Ok(());
        }
        let mut candidates: Vec<_> = self
            .index
            .files
            .iter()
            .filter_map(|(digest, file)| {
                if !file.resident || file.data.as_ref().is_some_and(DiskBlob::is_pinned) {
                    return None;
                }
                let class = self
                    .index
                    .bindings
                    .iter()
                    .filter(|binding| binding.digest.as_ref() == Some(digest))
                    .map(|binding| binding.class)
                    .max()
                    .unwrap_or(Refill::Platform);
                Some((digest.clone(), class, file.used, file.len.max(1)))
            })
            .collect();
        candidates.sort_by_key(|(_, class, used, _)| (*class, *used));
        if candidates.iter().map(|(_, _, _, len)| *len).sum::<usize>() < needed {
            self.miss(id, len, "all-pinned");
            return Err(BlobError::Capacity);
        }
        for (digest, class, _, _) in candidates {
            if self.bytes + len.max(1) <= self.budget {
                break;
            }
            let bytes = self.index.files.get(&digest).map_or(0, |file| file.len);
            self.evict_digest(&digest)?;
            let origin = match class {
                Refill::Platform => "inbound",
                Refill::None => "generated",
            };
            tracing::info!(name: "gateway.asset.evicted", target: "dekopon_gatewayd::audit", { audit.event = "gateway.asset.evicted",
                asset.origin = origin, asset.bytes = bytes, asset.store.bytes = self.bytes,
                asset.store.budget_bytes = self.budget }, "gateway.asset.evicted");
        }
        self.persist()
    }

    fn evict_digest(&mut self, digest: &str) -> Result<(), BlobError> {
        let file = self
            .index
            .files
            .get_mut(digest)
            .ok_or(BlobError::Reclaimed)?;
        if !file.resident {
            return Ok(());
        }
        if let Some(data) = &file.data {
            data.reclaim()?;
        }
        file.data = None;
        if let Some(dir) = &self.dir {
            match fs::remove_file(dir.join("blobs").join(digest)) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
        }
        file.data = None;
        file.resident = false;
        self.bytes -= file.len.max(1);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn index_snapshot(&self) -> serde_json::Value {
        serde_json::to_value(&self.index).unwrap()
    }

    #[cfg(test)]
    pub(super) fn publication_count(&self, key: &AssetStateKey, asset: &AssetRef) -> usize {
        self.binding_publications
            .get(&Sought::of(key, asset).key)
            .copied()
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(super) fn resident_files(&self) -> usize {
        self.index
            .files
            .values()
            .filter(|file| file.resident)
            .count()
            + self.orphans.len()
    }

    pub(super) fn store_bytes(
        &mut self,
        key: &AssetStateKey,
        asset: &AssetRef,
        bytes: &[u8],
    ) -> Result<String, BlobError> {
        let digest: String = Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        if self.resident(&digest) {
            self.bind(key, asset, digest.clone())?;
            return Ok(digest);
        }
        self.reserve(asset.id, bytes.len())?;
        self.store(key, asset, DiskBlob::from_bytes(bytes)?)
    }

    pub(super) fn store(
        &mut self,
        key: &AssetStateKey,
        asset: &AssetRef,
        data: DiskBlob,
    ) -> Result<String, BlobError> {
        let mut hash = Sha256::new();
        let mut buffer = [0; 65536];
        let mut offset = 0;
        while offset < data.len() {
            let len = buffer.len().min(data.len() - offset);
            data.read_exact_at(&mut buffer[..len], offset as u64)?;
            hash.update(&buffer[..len]);
            offset += len;
        }
        let digest = hash
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        if !self.resident(&digest) {
            self.reserve(asset.id, data.len())?;
            let owned = if let Some(dir) = &self.dir {
                let blobs = dir.join("blobs");
                let mut file = tempfile::NamedTempFile::new_in(&blobs)?;
                let mut offset = 0;
                while offset < data.len() {
                    let len = buffer.len().min(data.len() - offset);
                    data.read_exact_at(&mut buffer[..len], offset as u64)?;
                    file.write_all(&buffer[..len])?;
                    offset += len;
                }
                file.as_file().sync_all()?;
                file.persist(blobs.join(&digest))
                    .map_err(|error| error.error)?;
                self.charge(digest.clone(), data.len(), None);
                #[cfg(test)]
                if let Some(kind) = self.after_publish_error.take() {
                    return Err(BlobError::Io(kind));
                }
                File::open(&blobs)?.sync_all()?;
                DiskBlob::from_descriptor(File::open(blobs.join(&digest))?.into(), data.len())?
            } else {
                data
            };
            if self.dir.is_none() {
                self.charge(digest.clone(), owned.len(), Some(owned));
            } else if let Some(file) = self.index.files.get_mut(&digest) {
                file.data = Some(owned);
            }
        }
        self.bind(key, asset, digest.clone())?;
        Ok(digest)
    }

    fn charge(&mut self, digest: String, len: usize, data: Option<DiskBlob>) {
        self.index.clock += 1;
        self.bytes += len.max(1);
        self.index.files.insert(
            digest,
            StoredFile {
                len,
                used: self.index.clock,
                resident: true,
                data,
            },
        );
    }

    fn bind(
        &mut self,
        key: &AssetStateKey,
        asset: &AssetRef,
        digest: String,
    ) -> Result<(), BlobError> {
        self.index.clock += 1;
        if let Some(file) = self.index.files.get_mut(&digest) {
            file.used = self.index.clock;
        }
        let sought = Sought::of(key, asset);
        let class = asset.source.as_ref().map_or(Refill::Platform, Refill::of);
        self.index
            .bindings
            .retain(|binding| !sought.finds(&binding.key));
        {
            self.index.bindings.push(Binding {
                key: sought.key.clone(),
                digest: Some(digest.clone()),
                failure: None,
                encoding: asset.encoding,
                sent: asset.sent,
                class,
                retained: self.references.contains(&sought.key.file),
            });
        }
        self.persist()?;
        #[cfg(test)]
        {
            *self.binding_publications.entry(sought.key).or_default() += 1;
        }
        Ok(())
    }

    pub(super) fn tombstone(&mut self, key: RetentionKey) {
        self.released.push_back(key);
        while self.released.len() > MAX_RELEASE_TOMBSTONES {
            self.released.pop_front();
        }
    }

    #[cfg(test)]
    pub(super) fn evict(&mut self, key: RetentionKey, row: &mut Row) -> Result<(), BlobError> {
        if let Attachment::Resident(digest) = &row.state {
            self.evict_digest(digest)?;
        }
        row.state = Attachment::Evicted;
        self.tombstone(key);
        self.persist()
    }

    pub(super) fn persist_sent(&mut self, files: &[Sought]) -> Result<(), BlobError> {
        let mut changed = Vec::with_capacity(files.len());
        for file in files {
            let index = self
                .index
                .bindings
                .iter()
                .position(|binding| file.finds(&binding.key))
                .ok_or(BlobError::Reclaimed)?;
            if !self.index.bindings[index].sent {
                changed.push(index);
            }
        }
        for &index in &changed {
            self.index.bindings[index].sent = true;
        }
        if let Err(error) = self.persist() {
            for index in changed {
                self.index.bindings[index].sent = false;
            }
            return Err(error);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn mark_sent(&mut self, key: &AssetStateKey, asset: &AssetRef) {
        self.persist_sent(&[Sought::of(key, asset)]).unwrap();
    }

    pub(super) fn unbind(
        &mut self,
        key: &AssetStateKey,
        asset: &AssetRef,
    ) -> Result<(), BlobError> {
        let sought = Sought::of(key, asset);
        let binding = self
            .index
            .bindings
            .iter()
            .position(|binding| sought.finds(&binding.key))
            .map(|index| (index, self.index.bindings.remove(index)));
        let file = sought.file();
        let added = self.dir.is_some()
            && key.generation.is_some()
            && asset.is_inbound()
            && self.index.removed.insert(file.clone());
        if binding.is_none() && !added {
            return Ok(());
        }
        match self.place_index() {
            Ok(Placed::Synced) => (),
            Ok(Placed::Unsynced(error)) => dekopon_core::warn_event!(
                event: "gateway_asset_removal_unsynced",
                class: "io",
                error: &error.source,
                error.kind = ?error.source.kind(),
                asset.id = asset.id
            ),
            Err(error) => {
                if added {
                    self.index.removed.remove(&file);
                }
                if let Some((index, binding)) = binding {
                    self.index.bindings.insert(index, binding);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    pub(super) fn recover_inventory(
        &self,
        stem: &str,
        inventory: &mut Vec<AssetRef>,
        next_id: u64,
    ) -> u64 {
        let next_id = inventory
            .iter()
            .map(|file| file.id)
            .chain(self.removed_ids(stem))
            .map(|id| id.saturating_add(1))
            .fold(next_id, u64::max);
        self.exclude_removed(stem, inventory);
        next_id
    }

    pub(super) fn removed_ids(&self, stem: &str) -> impl Iterator<Item = u64> {
        self.index
            .removed
            .iter()
            .filter(move |file| file.stem == stem)
            .map(|file| file.id)
    }

    pub(super) fn exclude_removed(&self, stem: &str, inventory: &mut Vec<AssetRef>) {
        if !self.index.removed.is_empty() {
            inventory.retain(|asset| {
                !self
                    .index
                    .removed
                    .contains(&ChatFile::of(stem.to_owned(), asset))
            });
        }
    }

    pub(super) fn release_all(&mut self, key: &AssetStateKey, rows: impl IntoIterator<Item = Row>) {
        for row in rows {
            self.tombstone((key.clone(), row.asset.id));
            match row.state {
                Attachment::Downloading(downloading) => downloading.task.abort(),
                Attachment::Resident(_)
                | Attachment::Registered
                | Attachment::Evicted
                | Attachment::NotStored(_)
                | Attachment::PlatformGone => (),
            }
            let sought = Sought::of(key, &row.asset);
            if self.dir.is_none()
                || (!self.references.contains(&sought.key.file)
                    && !self
                        .publications
                        .iter()
                        .filter(|publication| Arc::strong_count(publication) > 1)
                        .any(|publication| publication.contains(key, row.asset.id)))
            {
                self.index
                    .bindings
                    .retain(|binding| !sought.finds(&binding.key));
            }
        }
        if let Err(error) = self.collect() {
            dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.category(),
                error: &error
            );
        }
    }

    fn collect(&mut self) -> Result<(), BlobError> {
        let named: HashSet<_> = self
            .index
            .bindings
            .iter()
            .filter_map(|binding| binding.digest.clone())
            .collect();
        let gone: Vec<_> = self
            .index
            .files
            .keys()
            .filter(|digest| !named.contains(*digest))
            .cloned()
            .collect();
        for digest in gone {
            let pinned = self
                .index
                .files
                .get(&digest)
                .and_then(|file| file.data.as_ref())
                .is_some_and(DiskBlob::is_pinned);
            if pinned {
                if let Some(dir) = &self.dir {
                    match fs::remove_file(dir.join("blobs").join(&digest)) {
                        Ok(()) => (),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                        Err(error) => return Err(error.into()),
                    }
                }
                if let Some(file) = self.index.files.remove(&digest)
                    && let Some(data) = file.data
                {
                    self.orphans.push(data);
                }
            } else {
                self.evict_digest(&digest)?;
                self.index.files.remove(&digest);
            }
        }
        self.persist()
    }

    pub(super) fn sweep(&mut self) {
        for data in std::mem::take(&mut self.orphans) {
            match data.reclaim() {
                Ok(()) => self.bytes -= data.len().max(1),
                Err(BlobError::Capacity) => self.orphans.push(data),
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_asset_reclaim_failed",
                        class: error.category(),
                        error: &error
                    );
                    self.orphans.push(data);
                }
            }
        }
        if let Err(error) = self.collect() {
            dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.category(),
                error: &error
            );
        }
    }

    pub(super) fn has_finished_publications(&self) -> bool {
        self.publications
            .iter()
            .any(|publication| Arc::strong_count(publication) == 1)
    }

    pub(super) fn finish_publications(&mut self) -> Result<(), BlobError> {
        while let Some(index) = self
            .publications
            .iter()
            .position(|publication| Arc::strong_count(publication) == 1)
        {
            let publication = self.publications.swap_remove(index);
            self.finish_pending(
                &publication.key.conversation.journal_stem(),
                publication.end.load(Ordering::Acquire),
            )?;
        }
        Ok(())
    }

    pub(crate) fn retain_record(&mut self, files: impl IntoIterator<Item = ChatFile>) {
        self.references.extend(files);
        for binding in &mut self.index.bindings {
            if self.references.contains(&binding.key.file) {
                binding.retained = true;
            }
        }
    }

    pub(crate) fn finish_pending(&mut self, stem: &str, next_id: u64) -> Result<(), BlobError> {
        self.index.bindings.retain(|binding| {
            binding.retained
                || binding.class == Refill::None
                || binding.key.file.stem != stem
                || binding.key.file.id >= next_id
                || self
                    .publications
                    .iter()
                    .filter(|publication| Arc::strong_count(publication) > 1)
                    .any(|publication| publication.contains_stored(&binding.key.file))
        });
        self.collect()
    }

    fn prune_removals(&mut self, conversations: &HashMap<String, AssetReferences>, all: bool) {
        let mut highest = HashMap::<String, u64>::new();
        for file in &self.index.removed {
            if let Some(saved) = conversations.get(&file.stem)
                && saved.lowest_next.is_some_and(|next| file.id < next)
            {
                continue;
            }
            let id = highest.entry(file.stem.clone()).or_default();
            *id = (*id).max(file.id);
        }
        self.index.removed.retain(|file| {
            (!all && !conversations.contains_key(&file.stem))
                || self.running.contains_key(file.stem.as_str())
                || highest.get(&file.stem) == Some(&file.id)
                || conversations
                    .get(&file.stem)
                    .is_some_and(|saved| saved.files.contains(file))
        });
    }

    pub(crate) fn reconcile_conversations(
        &mut self,
        conversations: HashMap<String, AssetReferences>,
    ) -> Result<(), BlobError> {
        self.prune_removals(&conversations, false);
        self.index.bindings.retain_mut(|binding| {
            let Some(references) = conversations.get(&binding.key.file.stem) else {
                return true;
            };
            if references.files.contains(&binding.key.file) {
                binding.retained = true;
                true
            } else {
                !binding.retained
            }
        });
        self.references
            .retain(|file| !conversations.contains_key(&file.stem));
        self.references
            .extend(conversations.into_values().flat_map(|saved| saved.files));
        self.collect()
    }

    pub(crate) fn reconcile(
        &mut self,
        conversations: HashMap<String, AssetReferences>,
    ) -> Result<(), BlobError> {
        self.prune_removals(&conversations, true);
        self.references = conversations
            .into_values()
            .flat_map(|saved| saved.files)
            .collect();
        let starting = self.starting;
        self.index.bindings.retain_mut(|binding| {
            if self.references.contains(&binding.key.file) {
                binding.retained = true;
                true
            } else {
                !starting && !binding.retained
            }
        });
        self.collect()?;
        if starting {
            if let Some(dir) = &self.dir {
                for entry in fs::read_dir(dir.join("blobs"))? {
                    let path = entry?.path();
                    let keep = path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .and_then(|digest| self.index.files.get(digest))
                        .is_some_and(|file| file.resident);
                    if !keep {
                        fs::remove_file(path)?;
                    }
                }
            }
            self.starting = false;
        }
        Ok(())
    }
}

pub(crate) struct TurnInventory {
    retention: Arc<Mutex<Retention>>,
    stem: Arc<str>,
}

impl TurnInventory {
    pub(crate) fn open(store: &AssetStore, stem: &str) -> Self {
        let stem: Arc<str> = stem.into();
        let retention = Arc::clone(&store.retention);
        *retention
            .lock()
            .running
            .entry(Arc::clone(&stem))
            .or_default() += 1;
        Self { retention, stem }
    }

    pub(crate) fn close(self) {
        let mut retention = self.retention.lock();
        if let Some(count) = retention.running.get_mut(&self.stem)
            && *count > 1
        {
            *count -= 1;
            return;
        }
        retention.running.remove(&self.stem);
        let highest = retention.removed_ids(&self.stem).max();
        let Retention {
            index, references, ..
        } = &mut *retention;
        index.removed.retain(|file| {
            file.stem != self.stem.as_ref() || Some(file.id) == highest || references.contains(file)
        });
    }
}

struct PublicationRange {
    key: AssetStateKey,
    end: AtomicU64,
}

impl PublicationRange {
    fn contains(&self, key: &AssetStateKey, id: u64) -> bool {
        self.key == *key && id < self.end.load(Ordering::Acquire)
    }

    fn contains_stored(&self, file: &ChatFile) -> bool {
        file.stem == self.key.conversation.journal_stem()
            && file.id < self.end.load(Ordering::Acquire)
    }
}

pub(crate) struct Publication {
    retention: Arc<Mutex<Retention>>,
    access: AssetAccess,
    range: Arc<PublicationRange>,
}

impl Publication {
    pub(super) fn new(retention: &Arc<Mutex<Retention>>, access: &AssetAccess) -> Option<Self> {
        if retention.lock().dir.is_none() || access.key.generation.is_none() {
            return None;
        }
        let range = Arc::new(PublicationRange {
            key: access.key.clone(),
            end: AtomicU64::new(u64::MAX),
        });
        retention.lock().publications.push(Arc::clone(&range));
        Some(Self {
            retention: Arc::clone(retention),
            access: access.clone(),
            range,
        })
    }

    pub(crate) fn finish_blocking(self) {
        let retention = Arc::clone(&self.retention);
        drop(self);
        if let Err(error) = retention.lock().finish_publications() {
            dekopon_core::warn_event!(
                event: "gateway_asset_reclaim_failed",
                class: error.category(),
                error: &error
            );
        }
    }

    pub(crate) fn seal(self) -> Self {
        self.range
            .end
            .store(self.access.next_asset_id(), Ordering::Release);
        self
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        self.range
            .end
            .fetch_min(self.access.next_asset_id(), Ordering::AcqRel);
    }
}

fn validate_pending_index(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            Err(io::Error::from_raw_os_error(libc::ELOOP))
        }
        Ok(metadata) if metadata.uid() != crate::current_uid() => {
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        }
        Ok(metadata) if !metadata.is_file() => Err(io::Error::from(io::ErrorKind::InvalidData)),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn recovery_counts_only_own_removals_and_filters_only_the_original_arrival() {
        let store = AssetStore::new(1, Duration::ZERO);
        store.retention.lock().index.removed.extend([
            ChatFile::new("direct".into(), 5, Duration::ZERO),
            ChatFile::new("room".into(), u64::MAX, Duration::ZERO),
        ]);
        let draft = PendingAsset {
            name: "draft.csv".into(),
            mime: "text/csv".into(),
            size: Some(5),
            source: None,
        };
        let mut files = vec![draft.registered(5, UNIX_EPOCH + Duration::from_secs(1))];
        assert_eq!(store.recover_inventory("direct", &mut files, 1), 6);
        assert_eq!(files.len(), 1);
        assert_eq!(store.recover_inventory("direct", &mut files, 9), 9);
        let mut empty = Vec::new();
        assert_eq!(store.recover_inventory("direct", &mut empty, 1), 6);
        assert_eq!(
            store.recover_inventory("room", &mut empty, FIRST_ROOM_ASSET_ID),
            u64::MAX
        );
        assert_eq!(
            store.recover_inventory("copy", &mut empty, FIRST_ROOM_ASSET_ID),
            FIRST_ROOM_ASSET_ID
        );
    }

    #[test]
    fn index_restart_preserves_the_published_index_and_retries_abandoned_writes() {
        let directory = crate::tests::temporary();
        let path = directory.path().join("index.json");
        let pending = directory.path().join("index.pending");
        let abandoned = directory.path().join("index.json.tmp-private-abandoned");
        let mut store = Retention::open(directory.path(), 8).unwrap();
        store.index.clock = 1;
        store.persist().unwrap();
        let previous = fs::read(&path).unwrap();
        drop(store);

        for stage in [&pending, &abandoned] {
            fs::write(stage, b"{partial").unwrap();
        }
        let mut store = Retention::open(directory.path(), 8).unwrap();
        assert_eq!(fs::read(&path).unwrap(), previous);
        assert_eq!(store.index.clock, 1);
        assert!(!pending.exists());
        assert!(!abandoned.exists());

        symlink(&path, &pending).unwrap();
        store.index.clock = 2;
        assert!(
            matches!(store.persist(), Err(BlobError::Io(kind)) if kind == io::Error::from_raw_os_error(libc::ELOOP).kind())
        );
        assert_eq!(fs::read(&path).unwrap(), previous);
        fs::remove_file(&pending).unwrap();

        store.persist().unwrap();
        let index: Index = serde_json::from_reader(File::open(&path).unwrap()).unwrap();
        assert_eq!(index.clock, 2);
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
    }
}
