use dekopon_concurrency::Mutex;
use sha2::{Digest as _, Sha256};
use std::{
    fmt,
    fs::File,
    io::{self, Write},
    os::{fd::OwnedFd, unix::fs::FileExt},
    sync::{Arc, OnceLock},
    time::Instant,
};

use tempfile::{NamedTempFile, TempDir};
use thiserror::Error;

pub const MAX_ATTACHMENT_BYTES: usize = dekopon_core::asset::MAX_DECODED_DOCUMENT_BYTES;
pub const MAX_STORED_ATTACHMENT_BYTES: usize = MAX_ATTACHMENT_BYTES.div_ceil(3) * 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
pub enum BlobError {
    #[error("attachment exceeds the byte limit")]
    TooLarge,
    #[error("asset retention is disabled (assetRetentionBytes is zero); answer in text")]
    Disabled,
    #[error("attachment scratch capacity exhausted")]
    Capacity,
    #[error("unknown asset in this conversation; choose an ID from the current inventory")]
    Unknown,
    #[error("asset was released; ask the user to resend it or choose another asset")]
    Reclaimed,
    #[error("asset is unavailable in this conversation generation")]
    Unauthorized,
    #[error("attachment scratch IO failed ({0:?})")]
    Io(io::ErrorKind),
    #[error("attachment scratch length changed")]
    LengthChanged,
}

impl BlobError {
    #[must_use]
    pub const fn category(self) -> &'static str {
        match self {
            Self::TooLarge => "too-large",
            Self::Disabled => "disabled",
            Self::Capacity => "capacity",
            Self::Unknown => "unknown-asset",
            Self::Reclaimed => "reclaimed",
            Self::Unauthorized => "unauthorized",
            Self::Io(_) => "io",
            Self::LengthChanged => "length-changed",
        }
    }
}

impl From<io::Error> for BlobError {
    fn from(error: io::Error) -> Self {
        Self::Io(error.kind())
    }
}

enum BlobFile {
    Path(NamedTempFile),
    Fd(File),
}

impl BlobFile {
    fn as_file(&self) -> &File {
        match self {
            Self::Path(file) => file.as_file(),
            Self::Fd(file) => file,
        }
    }
    fn close(self) -> io::Result<()> {
        match self {
            Self::Path(file) => file.close(),
            Self::Fd(file) => {
                drop(file);
                Ok(())
            }
        }
    }
}

struct Owner {
    file: Mutex<Option<BlobFile>>,
    directory: Option<TempDir>,
    len: usize,
}

#[derive(Clone)]
pub struct DiskBlob(Arc<Owner>);

impl fmt::Debug for DiskBlob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiskBlob")
            .field("bytes", &self.len())
            .finish()
    }
}
impl PartialEq for DiskBlob {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for DiskBlob {}

impl DiskBlob {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, BlobError> {
        Self::write_with(bytes, |file, bytes| {
            file.write_all(bytes)?;
            file.flush()
        })
    }

    fn write_with(
        bytes: &[u8],
        write: impl FnOnce(&mut NamedTempFile, &[u8]) -> io::Result<()>,
    ) -> Result<Self, BlobError> {
        operation("write", bytes.len(), || {
            if bytes.len() > MAX_ATTACHMENT_BYTES {
                return Err(BlobError::TooLarge);
            }
            let mut builder = tempfile::Builder::new();
            builder.prefix("dekopon-assets-");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(std::fs::Permissions::from_mode(0o700));
            }
            let directory = builder.tempdir()?;
            let file = NamedTempFile::new_in(directory.path())?;
            let owner = Owner {
                file: Mutex::new("blob.file", Some(BlobFile::Path(file))),
                directory: Some(directory),
                len: bytes.len(),
            };
            {
                let mut guard = owner.file.lock();
                let Some(BlobFile::Path(file)) = guard.as_mut() else {
                    return Err(BlobError::Reclaimed);
                };
                write(file, bytes)?;
                if file.as_file().metadata()?.len() != bytes.len() as u64 {
                    return Err(BlobError::LengthChanged);
                }
            }
            Ok(Self(Arc::new(owner)))
        })
    }

    pub fn from_descriptor(descriptor: OwnedFd, len: usize) -> Result<Self, BlobError> {
        if len > MAX_STORED_ATTACHMENT_BYTES {
            return Err(BlobError::TooLarge);
        }
        let file = File::from(descriptor);
        if file.metadata()?.len() != len as u64 {
            return Err(BlobError::LengthChanged);
        }
        Ok(Self(Arc::new(Owner {
            file: Mutex::new("blob.file", Some(BlobFile::Fd(file))),
            directory: None,
            len,
        })))
    }

    pub fn descriptor(&self) -> Result<OwnedFd, BlobError> {
        let guard = self.0.file.lock();
        let file = guard.as_ref().ok_or(BlobError::Reclaimed)?;
        let descriptor = match file {
            BlobFile::Path(file) => File::open(file.path())?,
            BlobFile::Fd(file) => file.try_clone()?,
        };
        if descriptor.metadata()?.len() != self.len() as u64 {
            return Err(BlobError::LengthChanged);
        }
        Ok(descriptor.into())
    }

    pub fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> Result<(), BlobError> {
        let guard = self.0.file.lock();
        let file = guard.as_ref().ok_or(BlobError::Reclaimed)?.as_file();
        if file.metadata()?.len() != self.len() as u64 {
            return Err(BlobError::LengthChanged);
        }
        file.read_exact_at(bytes, offset)?;
        Ok(())
    }

    #[must_use]
    pub fn is_pinned(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }

    pub fn reclaim(&self) -> Result<(), BlobError> {
        if self.is_pinned() {
            return Err(BlobError::Capacity);
        }
        operation("reclaim", self.len(), || {
            let mut file = self.0.file.lock();
            if let Some(BlobFile::Path(owned)) = file.as_ref() {
                match std::fs::remove_file(owned.path()) {
                    Ok(()) => (),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error.into()),
                }
            }
            // The descriptor closes before accounting is released; unlink alone is not disk reclamation.
            drop(file.take());
            Ok(())
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn read(&self) -> Result<Vec<u8>, BlobError> {
        self.read_prefix(self.len())
    }

    pub fn read_prefix(&self, limit: usize) -> Result<Vec<u8>, BlobError> {
        let len = self.len().min(limit);
        operation("read", len, || {
            let mut bytes = vec![0; len];
            self.read_exact_at(&mut bytes, 0)?;
            Ok(bytes)
        })
    }
}

pub trait BlobSource: Send + Sync {
    fn pin(&self) -> Result<DiskBlob, BlobError>;
    fn read(&self) -> Result<Vec<u8>, BlobError> {
        self.pin()?.read()
    }
    fn read_prefix(&self, limit: usize) -> Result<Vec<u8>, BlobError> {
        self.pin()?.read_prefix(limit)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Preparation {
    Original,
    ReleaseNotice,
}

pub(crate) enum Prepared {
    Original(Vec<u8>),
    ReleaseNotice(String),
}

pub struct BlobReference {
    source: Arc<dyn BlobSource>,
    bytes: usize,
    id: u64,
    sha256: Arc<OnceLock<String>>,
    preparation: Mutex<Preparation>,
}
impl BlobReference {
    pub fn new(source: Arc<dyn BlobSource>, bytes: usize, id: u64) -> Self {
        Self {
            source,
            bytes,
            id,
            sha256: Arc::new(OnceLock::new()),
            preparation: Mutex::new("asset.preparation", Preparation::Original),
        }
    }
    pub fn id(&self) -> u64 {
        self.id
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes == 0
    }
    pub fn read(&self) -> Result<Vec<u8>, BlobError> {
        let bytes = self.source.read()?;
        self.sha256.get_or_init(|| {
            Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect()
        });
        Ok(bytes)
    }
    pub fn read_prefix(&self, limit: usize) -> Result<Vec<u8>, BlobError> {
        self.source.read_prefix(limit)
    }
    pub fn sha256(&self) -> Option<&str> {
        self.sha256.get().map(String::as_str)
    }
    pub(crate) async fn prepare(&self) -> Result<Prepared, crate::error::InferenceError> {
        let reference = self.clone();
        let span = tracing::Span::current();
        match dekopon_concurrency::offload(move || span.in_scope(|| reference.read()))
            .await
            .map_err(|source| {
                crate::error::TransportFailure::Blocking(dekopon_core::TaskOutcome::from(source))
            })? {
            Ok(bytes) => {
                self.record_preparation(Preparation::Original);
                Ok(Prepared::Original(bytes))
            }
            Err(BlobError::Reclaimed | BlobError::Unauthorized) => {
                self.record_preparation(Preparation::ReleaseNotice);
                Ok(Prepared::ReleaseNotice(self.release_notice()))
            }
            Err(error) => Err(error.into()),
        }
    }
    pub(crate) fn record_preparation(&self, preparation: Preparation) {
        *self.preparation.lock() = preparation;
    }
    pub(crate) fn prepared_notice(&self) -> Option<String> {
        match *self.preparation.lock() {
            Preparation::Original => None,
            Preparation::ReleaseNotice => Some(self.release_notice()),
        }
    }
    pub fn pin(&self) -> Result<DiskBlob, BlobError> {
        self.source.pin()
    }
    #[must_use]
    pub fn release_notice(&self) -> String {
        format!(
            "[gateway: chat-asset:{} was released from disk retention and is no longer available. Ask the user to resend it or choose another asset; do not silently reuse an original image.]",
            self.id
        )
    }
}
impl Clone for BlobReference {
    fn clone(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
            bytes: self.bytes,
            id: self.id,
            sha256: Arc::clone(&self.sha256),
            preparation: Mutex::new("asset.preparation", *self.preparation.lock()),
        }
    }
}
impl fmt::Debug for BlobReference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobReference")
            .field("id", &self.id)
            .field("bytes", &self.bytes)
            .finish()
    }
}
impl PartialEq for BlobReference {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source)
    }
}
impl Eq for BlobReference {}
impl BlobSource for DiskBlob {
    fn pin(&self) -> Result<DiskBlob, BlobError> {
        Ok(self.clone())
    }
}
impl From<DiskBlob> for BlobReference {
    fn from(blob: DiskBlob) -> Self {
        Self::new(Arc::new(blob.clone()), blob.len(), 0)
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        operation("cleanup", self.len, || {
            let file = self.file.get_mut().take();
            let file_result = file.map_or(Ok(()), BlobFile::close);
            let directory_result = self.directory.take().map_or(Ok(()), TempDir::close);
            file_result?;
            directory_result?;
            Ok(())
        })
        .unwrap_or(());
    }
}

fn operation<T>(
    operation: &'static str,
    bytes: usize,
    run: impl FnOnce() -> Result<T, BlobError>,
) -> Result<T, BlobError> {
    let span = tracing::info_span!(
        "asset.spool",
        operation,
        bytes,
        duration_ms = tracing::field::Empty,
        outcome = tracing::field::Empty,
        reason = tracing::field::Empty
    );
    span.in_scope(|| {
        let start = Instant::now();
        let result = run();
        span.record("duration_ms", start.elapsed().as_millis() as u64);
        span.record(
            "outcome",
            if result.is_ok() {
                "succeeded"
            } else {
                "refused"
            },
        );
        if let Err(error) = &result {
            span.record("reason", tracing::field::display(error));
            dekopon_core::warn_event!(
                event: "model_attachment_refused",
                class: error.category(),
                error: error
            );
        }
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializing_an_image_uses_the_decoded_read_digest_without_reading_again() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct DecodedSource {
            blob: DiskBlob,
            reads: Arc<AtomicUsize>,
        }
        impl BlobSource for DecodedSource {
            fn pin(&self) -> Result<DiskBlob, BlobError> {
                Ok(self.blob.clone())
            }
            fn read(&self) -> Result<Vec<u8>, BlobError> {
                use base64::Engine as _;
                self.reads.fetch_add(1, Ordering::Relaxed);
                Ok(base64::engine::general_purpose::STANDARD
                    .decode(self.blob.read()?)
                    .unwrap())
            }
        }
        let reads = Arc::new(AtomicUsize::new(0));
        let reference = BlobReference::new(
            Arc::new(DecodedSource {
                blob: DiskBlob::from_bytes(b"YWJj").unwrap(),
                reads: Arc::clone(&reads),
            }),
            3,
            1,
        );
        let part = crate::model::ContentPart::Image {
            mime: "image/png".into(),
            data: reference.clone(),
        };
        let message = crate::model::ModelMessage::user_with_parts(vec![part.clone()]);
        let before = message.prepared_for_trace().into_owned();
        assert_eq!(reference.read().unwrap(), b"abc");
        let expected = "[image/png, 3 bytes] sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(
            serde_json::to_value(before).unwrap()["content"][0],
            "[image/png, 3 bytes]"
        );
        assert_eq!(
            serde_json::to_value(message.prepared_for_trace()).unwrap()["content"][0],
            expected
        );
        assert_eq!(serde_json::to_value(&part).unwrap(), expected);
        assert_eq!(serde_json::to_value(&part).unwrap(), expected);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn decoded_limit_matches_the_shared_contract() {
        assert_eq!(
            MAX_ATTACHMENT_BYTES,
            dekopon_core::asset::MAX_DECODED_DOCUMENT_BYTES
        );
    }

    #[test]
    fn pathless_descriptors_are_reusable_and_positional_across_invocations() {
        let original = DiskBlob::from_bytes(b"0123456789").unwrap();
        let blob = DiskBlob::from_descriptor(original.descriptor().unwrap(), 10).unwrap();
        drop(original);
        for _ in 0..2 {
            let first = File::from(blob.descriptor().unwrap());
            let second = File::from(blob.descriptor().unwrap());
            let mut prefix = [0; 4];
            first.read_exact_at(&mut prefix, 0).unwrap();
            assert_eq!(&prefix, b"0123");
            assert_eq!(blob.read().unwrap(), b"0123456789");
            first.read_exact_at(&mut prefix, 4).unwrap();
            assert_eq!(&prefix, b"4567");
            second.read_exact_at(&mut prefix, 0).unwrap();
            assert_eq!(&prefix, b"0123");
            assert!(first.write_at(b"x", 0).is_err());
        }
        blob.reclaim().unwrap();
        assert_eq!(blob.read(), Err(BlobError::Reclaimed));
        assert!(blob.0.file.lock().is_none());
    }

    #[test]
    fn descriptor_admission_checks_fstat_and_the_exact_ceiling() {
        let file = NamedTempFile::new().unwrap();
        file.as_file()
            .set_len(MAX_STORED_ATTACHMENT_BYTES as u64)
            .unwrap();
        let blob = DiskBlob::from_descriptor(
            File::open(file.path()).unwrap().into(),
            MAX_STORED_ATTACHMENT_BYTES,
        )
        .unwrap();
        assert!(
            DiskBlob::from_descriptor(blob.descriptor().unwrap(), MAX_STORED_ATTACHMENT_BYTES)
                .is_ok()
        );
        assert_eq!(
            DiskBlob::from_descriptor(blob.descriptor().unwrap(), MAX_STORED_ATTACHMENT_BYTES + 1),
            Err(BlobError::TooLarge)
        );
        assert_eq!(
            DiskBlob::from_descriptor(blob.descriptor().unwrap(), MAX_ATTACHMENT_BYTES - 1),
            Err(BlobError::LengthChanged)
        );
    }

    #[test]
    fn clones_and_concurrent_readers_keep_one_file_until_last_drop() {
        let blob = DiskBlob::from_bytes(b"private pixels").unwrap();
        let directory = blob.0.directory.as_ref().unwrap().path().to_owned();
        let clone = blob.clone();
        assert_eq!(blob, clone);
        assert_eq!(
            std::mem::size_of::<DiskBlob>(),
            std::mem::size_of::<usize>()
        );
        let thread = std::thread::spawn(move || clone.read().unwrap());
        assert_eq!(blob.read().unwrap(), b"private pixels");
        assert_eq!(thread.join().unwrap(), b"private pixels");
        assert!(directory.exists());
        assert!(!format!("{blob:?}").contains("private pixels"));
        drop(blob);
        assert!(!directory.exists());
    }

    #[test]
    fn truncated_files_fail_and_unlinked_files_still_read_the_owned_descriptor() {
        let blob = DiskBlob::from_bytes(b"pixels").unwrap();
        {
            let file = blob.0.file.lock();
            let BlobFile::Path(file) = file.as_ref().unwrap() else {
                panic!("path fixture")
            };
            std::fs::remove_file(file.path()).unwrap();
        }
        assert_eq!(blob.read().unwrap(), b"pixels");
        blob.0
            .file
            .lock()
            .as_ref()
            .unwrap()
            .as_file()
            .set_len(1)
            .unwrap();
        assert_eq!(blob.read(), Err(BlobError::LengthChanged));
    }

    #[test]
    fn an_unreadable_descriptor_is_a_sanitized_io_failure() {
        let blob = DiskBlob::from_bytes(b"pixels").unwrap();
        {
            let mut guard = blob.0.file.lock();
            let BlobFile::Path(owned) = guard.take().unwrap() else {
                panic!("path fixture")
            };
            let (file, path) = owned.into_parts();
            let write_only = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            drop(file);
            *guard = Some(BlobFile::Path(NamedTempFile::from_parts(write_only, path)));
        }
        let error = blob.read().unwrap_err();
        assert!(matches!(error, BlobError::Io(_)));
        assert!(!error.to_string().contains("dekopon-assets-"));
    }

    #[cfg(unix)]
    #[test]
    fn replacing_the_name_with_a_symlink_cannot_redirect_a_descriptor_read() {
        let blob = DiskBlob::from_bytes(b"original pixels").unwrap();
        let mut other = NamedTempFile::new().unwrap();
        other.write_all(b"not the image").unwrap();
        {
            let guard = blob.0.file.lock();
            let BlobFile::Path(file) = guard.as_ref().unwrap() else {
                panic!("path fixture")
            };
            std::fs::remove_file(file.path()).unwrap();
            std::os::unix::fs::symlink(other.path(), file.path()).unwrap();
        }
        assert_eq!(blob.read().unwrap(), b"original pixels");
        drop(blob);
        assert_eq!(std::fs::read(other.path()).unwrap(), b"not the image");
    }

    #[test]
    fn oversize_and_partial_write_failure_leave_no_files() {
        assert_eq!(
            DiskBlob::from_bytes(&vec![0; MAX_ATTACHMENT_BYTES + 1]),
            Err(BlobError::TooLarge)
        );
        let mut path = None;
        let error = DiskBlob::write_with(b"pixels", |file, _| {
            path = Some(file.path().parent().unwrap().to_owned());
            file.write_all(b"pi")?;
            Err(io::Error::from(io::ErrorKind::StorageFull))
        })
        .unwrap_err();
        assert_eq!(error, BlobError::Io(io::ErrorKind::StorageFull));
        assert!(!path.unwrap().exists());
    }

    #[test]
    fn reclaim_unlinks_disk_and_failed_unlink_preserves_the_owner() {
        let blob = DiskBlob::from_bytes(b"pixels").unwrap();
        let directory = blob.0.directory.as_ref().unwrap().path().to_owned();
        let path = {
            let guard = blob.0.file.lock();
            let BlobFile::Path(file) = guard.as_ref().unwrap() else {
                panic!("path fixture")
            };
            file.path().to_owned()
        };
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(matches!(blob.reclaim(), Err(BlobError::Io(_))));
        assert_eq!(blob.read().unwrap(), b"pixels");
        std::fs::remove_dir(&path).unwrap();
        blob.reclaim().unwrap();
        assert_eq!(blob.read(), Err(BlobError::Reclaimed));
        drop(blob);
        assert!(!directory.exists());
    }

    #[cfg(unix)]
    #[test]
    fn scratch_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let blob = DiskBlob::from_bytes(b"pixels").unwrap();
        assert_eq!(
            blob.0
                .directory
                .as_ref()
                .unwrap()
                .path()
                .metadata()
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            blob.0
                .file
                .lock()
                .as_ref()
                .unwrap()
                .as_file()
                .metadata()
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}
