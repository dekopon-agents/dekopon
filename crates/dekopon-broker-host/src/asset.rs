use crate::{StoreState, bindings::dekopon::asset::asset as wit};
use dekopon_broker_protocol::{
    AssetEncoding, AssetFilename, AssetRow, AssetSend, MAX_ASSET_DESCRIPTORS, MAX_ASSET_ROWS,
    MAX_DECODED_INPUT_BYTES, NewAsset,
};
use dekopon_capability::AssetConstraints;
use dekopon_concurrency::offload;
use dekopon_core::{
    AssetNumber,
    base64::{self, Validator},
};
#[cfg(not(test))]
use dekopon_http_host::read_decoded;
use dekopon_http_host::{
    CHUNK_BYTES, FilePart, Representation,
    asset::{AssetDirectory, AssetFile, AssetIoError, AssetJobs, AssetReader, DrainTimeout, Spool},
};
use dekopon_provider_sdk::asset::{AssetError, AssetErrorCode};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeSet,
    fs::File,
    os::{fd::OwnedFd, unix::fs::FileExt as _},
    sync::Arc,
    time::Duration,
};
#[cfg(test)]
use tests::counting_read_decoded as read_decoded;
use wasmtime::component::Resource;

dekopon_core::wit_codes!(wit::ErrorCode => AssetErrorCode {
    UnknownReference, Denied, SendsExhausted, AlreadySent, NotSeekable, InvalidEncoding, TooLarge,
    OverBudget, TooManyAssets, Unconfigured, Io, Internal,
});

#[cfg(test)]
const MAX_ASSET_BYTES: u64 = dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64;
const MAX_INVOCATION_BYTES: u64 = dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES as u64;
const MAX_INPUT_BYTES: u64 = MAX_DECODED_INPUT_BYTES as u64;

#[derive(Debug, thiserror::Error)]
pub enum AssetAdmissionError {
    #[error("too many asset rows")]
    TooManyRows,
    #[error("asset descriptor count does not match rows")]
    DescriptorCount,
    #[error("duplicate asset table row")]
    DuplicateRow,
    #[error("asset reference absent from table")]
    UnknownReference,
    #[error("asset descriptor is not a matching read-only file")]
    InvalidDescriptor,
    #[error(
        "asset input totals {size} decoded bytes, over the {MAX_INPUT_BYTES} byte invocation limit. Pass fewer files at a time."
    )]
    TooLarge { size: u64 },
    #[error("asset descriptor inspection failed")]
    Io(#[from] AssetIoError),
}

#[derive(Debug, Default)]
pub struct AssetInputs {
    #[cfg(test)]
    pub(crate) jobs: AssetJobs,
    pub rows: Vec<AssetRow>,
    pub descriptors: Vec<OwnedFd>,
    pub sends_remaining: u8,
    pub streams: Option<dekopon_broker_protocol::Streams>,
    pub cancel: Option<tokio::sync::watch::Receiver<bool>>,
    pub call: crate::OpenCall,
    pub upcalls: Option<
        dekopon_concurrency::Sender<crate::ScriptRequest, dekopon_concurrency::Backpressure>,
    >,
}

#[derive(Debug, Default)]
pub struct AssetOutputs {
    pub attached: Vec<NewAsset>,
    pub removed: Vec<u64>,
    pub sent: Vec<AssetSend>,
    pub files: Vec<Arc<AssetFile>>,
}

impl AssetOutputs {
    fn has_sent(&self, id: u64) -> bool {
        self.sent.iter().any(|send| send.id() == id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct AssetId(u64);

pub struct HandleResource {
    reads: Option<ReadTrace>,
    source: Source,
    info: wit::Info,
}

enum Source {
    File {
        fd: AssetReader,
        cursor: u64,
        len: u64,
    },
}

pub struct WriterResource {
    spool: Option<WriterSink>,
    content_type: String,
    encoding: wit::Encoding,
    validator: Validator,
    trace: WriteTrace,
}

#[derive(Default)]
struct WriteTrace {
    stored: u64,
    failure: Option<Failure>,
    attached: Option<String>,
}

impl Drop for WriterResource {
    fn drop(&mut self) {
        let trace = &self.trace;
        let outcome = match trace.failure {
            Some(_) => "failed",
            None if trace.attached.is_some() => "complete",
            None => "partial",
        };
        macro_rules! record {
            ($name:literal) => {
                tracing::info!(name: $name,
                    { "asset.content_type" = self.content_type,
                    "asset.stored_bytes" = trace.stored,
                    "asset.sha256" = trace
                        .attached
                        .as_deref()
                        .filter(|_| trace.failure.is_none()),
                    "error.code" = trace
                        .failure
                        .map(|failure| tracing::field::debug(failure.code)),
                    "error.kind" = trace
                        .failure
                        .and_then(|failure| failure.kind)
                        .map(tracing::field::debug),
                    "error.offset" = trace.failure.map(|failure| failure.offset),
                    outcome },
                    $name
                )
            };
        }
        if trace.attached.is_some() {
            record!("asset.attached");
        } else {
            record!("asset.write");
        }
    }
}

impl WriterResource {
    fn refuse_guest_list(
        &mut self,
        assets: &mut AssetState,
        size: usize,
    ) -> Result<(), wit::Error> {
        self.refuse(
            assets,
            too_large("asset write chunk", size as u64, CHUNK_BYTES as u64),
        )
    }

    fn io_error(&mut self, cause: AssetIoError) -> wit::Error {
        Failure::io(&mut self.trace.failure, self.trace.stored, cause)
    }

    fn refuse<T>(&mut self, assets: &mut AssetState, failure: wit::Error) -> Result<T, wit::Error> {
        self.record_failure(failure.code);
        assets.refuse(failure)
    }

    fn record_failure(&mut self, code: wit::ErrorCode) {
        self.trace.failure.get_or_insert(Failure {
            code,
            kind: None,
            offset: self.trace.stored,
        });
    }
}

enum WriterSink {
    File(Spool),
    #[cfg(test)]
    Channel {
        sender: tokio::sync::mpsc::Sender<Vec<u8>>,
        bytes: u64,
    },
}

impl WriterSink {
    fn len(&self) -> u64 {
        match self {
            Self::File(spool) => spool.len(),
            #[cfg(test)]
            Self::Channel { bytes, .. } => *bytes,
        }
    }
    async fn write(self, chunk: Vec<u8>) -> Result<Self, AssetIoError> {
        match self {
            Self::File(spool) => spool.write(chunk).await.map(Self::File),
            #[cfg(test)]
            Self::Channel { sender, bytes } => {
                let bytes = bytes + chunk.len() as u64;
                sender
                    .send(chunk)
                    .await
                    .map_err(|_closed| AssetIoError::Io {
                        kind: std::io::ErrorKind::BrokenPipe,
                    })?;
                Ok(Self::Channel { sender, bytes })
            }
        }
    }
    async fn finish(self) -> Result<AssetFile, AssetIoError> {
        match self {
            Self::File(spool) => spool.finish().await,
            #[cfg(test)]
            Self::Channel { .. } => Err(AssetIoError::Io {
                kind: std::io::ErrorKind::Unsupported,
            }),
        }
    }
}

pub(crate) struct AssetState {
    jobs: AssetJobs,
    #[cfg(test)]
    channel_sink: Option<tokio::sync::mpsc::Sender<Vec<u8>>>,
    origin: String,
    violation: Option<AssetError>,
    active: bool,
    attempted: bool,
    directory: Option<AssetDirectory>,
    grant: AssetConstraints,
    rows: Vec<AssetRow>,
    inputs: Vec<(AssetId, AssetReader)>,
    sends_remaining: u8,
    written: u64,
    outputs: AssetOutputs,
}

impl AssetState {
    pub(crate) fn disabled() -> Self {
        Self {
            #[cfg(test)]
            channel_sink: None,
            jobs: AssetJobs::default(),
            origin: String::new(),
            violation: None,
            active: false,
            attempted: false,
            directory: None,
            grant: AssetConstraints::default(),
            rows: vec![],
            inputs: vec![],
            sends_remaining: 0,
            written: 0,
            outputs: AssetOutputs::default(),
        }
    }

    pub(crate) fn reject(&mut self, code: wit::ErrorCode, message: &str) {
        if self.violation.is_none() || matches!(code, wit::ErrorCode::OverBudget) {
            self.violation = Some(AssetError {
                code: code.into(),
                message: message.to_owned(),
            });
        }
    }

    pub(crate) fn violation(&self) -> Option<&AssetError> {
        self.violation.as_ref()
    }

    fn refuse<T>(&mut self, failure: wit::Error) -> Result<T, wit::Error> {
        self.reject(failure.code, &failure.message);
        Err(failure)
    }

    pub(crate) fn charge_stream(&mut self, decoded_bytes: u64) -> Result<(), wit::Error> {
        let total = self.written.saturating_add(decoded_bytes);
        if total > MAX_INVOCATION_BYTES {
            return self.refuse(too_large(
                "streamed asset parts and writes",
                total,
                MAX_INVOCATION_BYTES,
            ));
        }
        self.written = total;
        Ok(())
    }

    pub(crate) fn attempted(&self) -> bool {
        self.attempted
    }

    pub(crate) async fn invoke(
        inputs: AssetInputs,
        grant: AssetConstraints,
        directory: Option<AssetDirectory>,
        origin: String,
    ) -> Result<Self, AssetAdmissionError> {
        #[cfg(not(test))]
        let jobs = AssetJobs::default();
        #[cfg(test)]
        let jobs = inputs.jobs;
        offload(move || {
            if inputs.rows.len() > MAX_ASSET_ROWS {
                return Err(AssetAdmissionError::TooManyRows);
            }
            if (!inputs.descriptors.is_empty() && inputs.rows.len() != inputs.descriptors.len())
                || inputs.descriptors.len() > MAX_ASSET_DESCRIPTORS
            {
                return Err(AssetAdmissionError::DescriptorCount);
            }
            let ids: BTreeSet<_> = inputs.rows.iter().map(|row| row.id).collect();
            if !inputs.descriptors.is_empty() && ids.len() != inputs.rows.len() {
                return Err(AssetAdmissionError::DuplicateRow);
            }
            let mut passed = Vec::with_capacity(inputs.descriptors.len());
            let mut total = 0_u64;
            for (row, fd) in inputs.rows.iter().zip(inputs.descriptors) {
                let id = row.id;
                let file = File::from(fd);
                let metadata = file.metadata().map_err(AssetIoError::from)?;
                let flags = rustix::fs::fcntl_getfl(&file)
                    .map_err(|error| AssetIoError::from(std::io::Error::from(error)))?;
                if !metadata.is_file()
                    || flags & rustix::fs::OFlags::ACCMODE != rustix::fs::OFlags::RDONLY
                    || Some(metadata.len()) != row.bytes
                {
                    return Err(AssetAdmissionError::InvalidDescriptor);
                }
                let decoded = file_decoded_length(&file, encoding(row.encoding), metadata.len())?;
                total = total.saturating_add(decoded);
                if total > MAX_INPUT_BYTES {
                    return Err(AssetAdmissionError::TooLarge { size: total });
                }
                passed.push((AssetId(id), AssetReader::input(file, jobs.clone())));
            }
            Ok(Self {
                #[cfg(test)]
                channel_sink: None,
                origin,
                violation: None,
                active: true,
                attempted: false,
                directory: directory.map(|directory| directory.invocation(jobs.clone())),
                jobs,
                grant,
                rows: inputs.rows,
                inputs: passed,
                sends_remaining: inputs.sends_remaining,
                written: 0,
                outputs: AssetOutputs::default(),
            })
        })
        .await
        .map_err(|_join| AssetAdmissionError::Io(AssetIoError::Worker))?
    }

    fn require_active(&mut self) -> wasmtime::Result<()> {
        self.attempted = true;
        if !self.active {
            wasmtime::bail!("asset imports are available only during invoke");
        }
        Ok(())
    }

    pub(crate) async fn drain(&self, remaining: Duration) -> Result<(), DrainTimeout> {
        self.jobs.drain(remaining).await
    }

    pub(crate) fn finish(&mut self) -> AssetOutputs {
        std::mem::take(&mut self.outputs)
    }

    pub(crate) fn directory(&mut self) -> wasmtime::Result<Option<AssetDirectory>> {
        self.require_active()?;
        Ok(self.directory.clone())
    }
}

fn error(code: wit::ErrorCode, message: &str) -> wit::Error {
    wit::Error {
        code,
        message: message.to_owned(),
    }
}
fn too_large(operation: &str, size: u64, limit: u64) -> wit::Error {
    error(
        wit::ErrorCode::TooLarge,
        &format!(
            "{operation} would require {size} bytes, over the {limit} byte limit. Process the original in smaller parts."
        ),
    )
}

fn io_error(error_value: AssetIoError) -> wit::Error {
    let (failure, kind) = classify_io(error_value);
    if let Some(kind) = kind {
        dekopon_core::warn_event!(event: "asset_io_failed", class: kind);
    }
    failure
}

fn classify_io(error_value: AssetIoError) -> (wit::Error, Option<std::io::ErrorKind>) {
    let failure = match error_value {
        AssetIoError::OverBudget => error(
            wit::ErrorCode::OverBudget,
            "broker asset byte budget is exhausted",
        ),
        failure @ AssetIoError::TooManySpools { .. } => {
            error(wit::ErrorCode::TooManyAssets, &failure.to_string())
        }
        AssetIoError::Io {
            kind: std::io::ErrorKind::InvalidData,
        } => error(wit::ErrorCode::InvalidEncoding, "invalid base64 asset"),
        AssetIoError::Io { kind } => {
            return (error(wit::ErrorCode::Io, "asset I/O failed"), Some(kind));
        }
        AssetIoError::Worker => error(wit::ErrorCode::Internal, "asset worker failed"),
    };
    (failure, None)
}
fn encoding(value: AssetEncoding) -> wit::Encoding {
    match value {
        AssetEncoding::Identity => wit::Encoding::Identity,
        AssetEncoding::Base64 => wit::Encoding::Base64,
    }
}
fn wire_encoding(value: wit::Encoding) -> AssetEncoding {
    match value {
        wit::Encoding::Identity => AssetEncoding::Identity,
        wit::Encoding::Base64 => AssetEncoding::Base64,
    }
}
fn representation(value: wit::Encoding) -> Representation {
    match value {
        wit::Encoding::Identity => Representation::Identity,
        wit::Encoding::Base64 => Representation::Base64,
    }
}
fn row_info(row: &AssetRow) -> wit::Info {
    wit::Info {
        id: Some(row.id),
        content_type: row.content_type.clone(),
        encoding: encoding(row.encoding),
        stored_bytes: row.bytes,
        seekable: true,
        origin: row.origin.clone(),
        sent: row.sent,
    }
}

async fn decoded_length(
    file: AssetReader,
    value: wit::Encoding,
    stored: u64,
) -> Result<u64, wit::Error> {
    if matches!(value, wit::Encoding::Identity) {
        return Ok(stored);
    }
    file.read(move |file| file_decoded_length(file, value, stored))
        .await
        .map_err(io_error)
}

fn file_decoded_length(
    file: &File,
    value: wit::Encoding,
    stored: u64,
) -> Result<u64, AssetIoError> {
    if matches!(value, wit::Encoding::Identity) || stored == 0 {
        return Ok(stored);
    }
    let invalid = || AssetIoError::Io {
        kind: std::io::ErrorKind::InvalidData,
    };
    let mut tail = [0; 2];
    let offset = stored.checked_sub(2).ok_or_else(invalid)?;
    file.read_exact_at(&mut tail, offset)?;
    base64::decoded_len(stored, &tail).map_err(|_invalid| invalid())
}

#[derive(Clone, Copy)]
struct Failure {
    code: wit::ErrorCode,
    kind: Option<std::io::ErrorKind>,
    offset: u64,
}

impl Failure {
    fn io(first: &mut Option<Self>, offset: u64, cause: AssetIoError) -> wit::Error {
        let (failure, kind) = classify_io(cause);
        first.get_or_insert(Self {
            code: failure.code,
            kind,
            offset,
        });
        failure
    }
}

struct ReadTrace {
    hash: Option<Sha256>,
    hashed: u64,
    failure: Option<Failure>,
}

impl Default for ReadTrace {
    fn default() -> Self {
        Self {
            hash: Some(Sha256::new()),
            hashed: 0,
            failure: None,
        }
    }
}

impl Drop for HandleResource {
    fn drop(&mut self) {
        let Some(reads) = &self.reads else {
            return;
        };
        let Source::File { len, .. } = self.source;
        let hash = reads
            .hash
            .clone()
            .filter(|_| reads.hashed == len && reads.failure.is_none());
        let outcome = match (reads.failure, &hash) {
            (Some(_), _) => "failed",
            (None, Some(_)) => "complete",
            (None, None) => "partial",
        };
        tracing::info!(
            name: "asset.consumed",
            { "asset.id" = self.info.id,
            "asset.content_type" = self.info.content_type,
            "asset.stored_bytes" = self.info.stored_bytes,
            "asset.sha256" = hash.map(hex),
            "error.code" = reads
                .failure
                .map(|failure| tracing::field::debug(failure.code)),
            "error.kind" = reads
                .failure
                .and_then(|failure| failure.kind)
                .map(tracing::field::debug),
            "error.offset" = reads.failure.map(|failure| failure.offset),
            outcome },
            "asset.consumed"
        );
    }
}

fn hex(hash: Sha256) -> String {
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl Source {
    async fn digest(&self, encoding: wit::Encoding) -> Result<String, (u64, AssetIoError)> {
        let Self::File { fd, len, .. } = self;
        let len = *len;
        let representation = representation(encoding);
        fd.read(move |file| {
            let mut hash = Sha256::new();
            let mut cursor = 0;
            while cursor < len {
                let bytes = match read_decoded(
                    file,
                    representation,
                    cursor,
                    (len - cursor).min(CHUNK_BYTES as u64) as usize,
                ) {
                    Ok(bytes) => bytes,
                    Err(error) => return Ok(Err((cursor, AssetIoError::from(error)))),
                };
                cursor += bytes.len() as u64;
                hash.update(&bytes);
            }
            Ok(Ok(hex(hash)))
        })
        .await
        .map_err(|failure| (0, failure))?
    }
}

impl HandleResource {
    async fn read_at(&mut self, offset: u64, count: u32) -> Result<Vec<u8>, wit::Error> {
        let Source::File { fd, len, .. } = &self.source;
        let reads = self.reads.get_or_insert_default();
        let count = len
            .saturating_sub(offset)
            .min(u64::from(count))
            .min(CHUNK_BYTES as u64) as usize;
        if count == 0 {
            return Ok(Vec::new());
        }
        let representation = representation(self.info.encoding);
        if offset != reads.hashed {
            reads.hash = None;
        }
        let hash = reads.hash.clone();
        let (bytes, hash) = fd
            .read(move |file| {
                let bytes = read_decoded(file, representation, offset, count)?;
                let hash = hash.map(|hash| hash.chain_update(&bytes));
                Ok((bytes, hash))
            })
            .await
            .map_err(|cause| Failure::io(&mut reads.failure, offset, cause))?;
        reads.hash = hash;
        reads.hashed += bytes.len() as u64;
        Ok(bytes)
    }

    pub(crate) fn http_part(&self, wire: wit::Encoding) -> FilePart {
        let Source::File { fd, len, .. } = &self.source;
        FilePart {
            file: fd.clone(),
            stored: representation(self.info.encoding),
            wire: representation(wire),
            decoded_bytes: *len,
            id: self.info.id,
            content_type: self.info.content_type.clone(),
        }
    }

    pub(crate) async fn from_output(
        file: AssetFile,
        content_type: String,
        value: wit::Encoding,
        origin: String,
    ) -> Result<Self, wit::Error> {
        let stored = file.len();
        let fd = AssetReader::output(Arc::new(file));
        let len = decoded_length(fd.clone(), value, stored).await?;
        Ok(Self {
            reads: None,
            source: Source::File { fd, cursor: 0, len },
            info: wit::Info {
                id: None,
                content_type,
                encoding: value,
                stored_bytes: Some(stored),
                seekable: true,
                origin,
                sent: false,
            },
        })
    }
}

impl wit::HostHandle for StoreState {
    async fn info(&mut self, resource: Resource<HandleResource>) -> wasmtime::Result<wit::Info> {
        self.assets.require_active()?;
        let handle = self.table.get(&resource)?;
        let mut info = handle.info.clone();
        if let Some(id) = info.id {
            info.sent |= self.assets.outputs.has_sent(id);
        }
        Ok(info)
    }
    async fn read(
        &mut self,
        resource: Resource<HandleResource>,
        len: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, wit::Error>> {
        self.assets.require_active()?;
        let handle = self.table.get_mut(&resource)?;
        let Source::File { cursor, .. } = &handle.source;
        let cursor = *cursor;
        let result = handle.read_at(cursor, len).await;
        if let Ok(bytes) = &result {
            let Source::File { cursor, .. } = &mut handle.source;
            *cursor += bytes.len() as u64;
        }
        if let Err(failure) = &result {
            self.assets.reject(failure.code, &failure.message);
        }
        Ok(result)
    }
    async fn read_at(
        &mut self,
        resource: Resource<HandleResource>,
        offset: u64,
        len: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, wit::Error>> {
        self.assets.require_active()?;
        let result = self.table.get_mut(&resource)?.read_at(offset, len).await;
        if let Err(failure) = &result {
            self.assets.reject(failure.code, &failure.message);
        }
        Ok(result)
    }
    async fn drop(&mut self, resource: Resource<HandleResource>) -> wasmtime::Result<()> {
        self.table.delete(resource)?;
        Ok(())
    }
}

// bindgen normally lifts anonymous lists into Vec eagerly; this import uses WasmList instead so the
// length is checked in guest memory before any payload is allocated.
pub(crate) fn link_bounded_writer(
    linker: &mut wasmtime::component::Linker<StoreState>,
) -> wasmtime::Result<()> {
    use wasmtime::component::WasmList;
    linker.allow_shadowing(true);
    linker
        .instance("dekopon:asset/asset@0.1.0")?
        .func_wrap_async(
            "[method]writer.write",
            |mut store, (resource, bytes): (Resource<WriterResource>, WasmList<u8>)| {
                Box::new(async move {
                    let state = store.data_mut().host_call();
                    if bytes.len() > CHUNK_BYTES {
                        state.assets.require_active()?;
                        let writer = state.table.get_mut(&resource)?;
                        return Ok((writer.refuse_guest_list(&mut state.assets, bytes.len()),));
                    }
                    let bytes = bytes.as_le_slice(&store).to_vec();
                    Ok((wit::HostWriter::write(store.data_mut(), resource, bytes).await?,))
                })
            },
        )?;
    linker.allow_shadowing(false);
    Ok(())
}

impl wit::HostWriter for StoreState {
    async fn write(
        &mut self,
        resource: Resource<WriterResource>,
        bytes: Vec<u8>,
    ) -> wasmtime::Result<Result<(), wit::Error>> {
        self.assets.require_active()?;
        let writer = self.table.get_mut(&resource)?;
        let Some(spool) = writer.spool.take() else {
            return Ok(writer.refuse(
                &mut self.assets,
                error(wit::ErrorCode::Io, "asset writer is closed"),
            ));
        };
        if bytes.len() > CHUNK_BYTES {
            return Ok(writer.refuse(
                &mut self.assets,
                too_large("asset write chunk", bytes.len() as u64, CHUNK_BYTES as u64),
            ));
        }
        let next = spool.len().saturating_add(bytes.len() as u64);
        let limit = self.assets.grant.max_file_bytes.get();
        let stored_limit = match writer.encoding {
            wit::Encoding::Identity => limit,
            wit::Encoding::Base64 => base64::encoded_len(limit)?,
        };
        if next > stored_limit {
            return Ok(writer.refuse(
                &mut self.assets,
                too_large("stored asset write", next, stored_limit),
            ));
        }
        let (decoded, added) = match writer.encoding {
            wit::Encoding::Identity => (next, bytes.len() as u64),
            wit::Encoding::Base64 => {
                let previous = writer.validator.decoded_len();
                if writer.validator.write(&bytes).is_err() {
                    return Ok(writer.refuse(
                        &mut self.assets,
                        error(
                            wit::ErrorCode::InvalidEncoding,
                            "asset writer is not canonical base64",
                        ),
                    ));
                }
                let decoded = writer.validator.decoded_len();
                (decoded, decoded - previous)
            }
        };
        if decoded > limit {
            return Ok(writer.refuse(
                &mut self.assets,
                too_large("decoded asset write", decoded, limit),
            ));
        }
        if let Err(failure) = self.assets.charge_stream(added) {
            writer.record_failure(failure.code);
            return Ok(Err(failure));
        }
        match spool.write(bytes).await {
            Ok(spool) => {
                writer.trace.stored = next;
                writer.spool = Some(spool);
                Ok(Ok(()))
            }
            Err(failure) => Ok(self.assets.refuse(writer.io_error(failure))),
        }
    }
    async fn drop(&mut self, resource: Resource<WriterResource>) -> wasmtime::Result<()> {
        self.table.delete(resource)?;
        Ok(())
    }
}

impl wit::Host for StoreState {
    async fn open(
        &mut self,
        text: String,
    ) -> wasmtime::Result<Result<Resource<HandleResource>, wit::Error>> {
        self.assets.require_active()?;
        let Some(id) = AssetNumber::parse(&text).map(AssetNumber::get) else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "asset.open requires a chat-asset:<N> reference as its own unquoted word",
            )));
        };
        let Some((_, file)) = self.assets.inputs.iter().find(|(key, _)| key.0 == id) else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                &format!(
                    "chat-asset:{id} was not handed to this command; write it as its own unquoted word"
                ),
            )));
        };
        if self.assets.outputs.removed.contains(&id) {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "asset.open failed because the asset was removed",
            )));
        }
        let Some(row) = self.assets.rows.iter().find(|row| row.id == id) else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "reference has no table row",
            )));
        };
        let info = row_info(row);
        let fd = file.clone();
        let Some(bytes) = row.bytes else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::Internal,
                "passed descriptor has no stored length",
            )));
        };
        let len = match decoded_length(fd.clone(), info.encoding, bytes).await {
            Ok(len) => len,
            Err(failure) => return Ok(self.assets.refuse(failure)),
        };
        tracing::info!(
            name: "asset.opened",
            { "asset.id" = id,
            "asset.content_type" = info.content_type,
            "asset.bytes" = row.bytes },
            "asset.opened"
        );
        Ok(Ok(self.table.push(HandleResource {
            reads: None,
            source: Source::File { fd, cursor: 0, len },
            info,
        })?))
    }
    async fn allocate(
        &mut self,
        content_type: String,
        encoding: wit::Encoding,
    ) -> wasmtime::Result<Result<Resource<WriterResource>, wit::Error>> {
        self.assets.require_active()?;
        let Some(directory) = &self.assets.directory else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::Unconfigured,
                "configure assets.rootPath before allocating assets",
            )));
        };
        let spool = match directory.allocate().await {
            Ok(spool) => spool,
            Err(failure) => return Ok(self.assets.refuse(io_error(failure))),
        };
        let sink = WriterSink::File(spool);
        #[cfg(test)]
        let sink = match &self.assets.channel_sink {
            Some(sender) => WriterSink::Channel {
                sender: sender.clone(),
                bytes: 0,
            },
            None => sink,
        };
        Ok(Ok(self.table.push(WriterResource {
            spool: Some(sink),
            content_type,
            encoding,
            validator: Validator::default(),
            trace: WriteTrace::default(),
        })?))
    }
    async fn attach(
        &mut self,
        resource: Resource<WriterResource>,
    ) -> wasmtime::Result<Result<Resource<HandleResource>, wit::Error>> {
        self.assets.require_active()?;
        let mut writer = self.table.delete(resource)?;
        if !self.assets.grant.attach {
            return Ok(writer.refuse(
                &mut self.assets,
                error(wit::ErrorCode::Denied, "asset.attach is not granted"),
            ));
        }
        if self.assets.outputs.attached.len() >= MAX_ASSET_DESCRIPTORS {
            return Ok(writer.refuse(
                &mut self.assets,
                error(
                    wit::ErrorCode::TooManyAssets,
                    "at most five assets may be attached",
                ),
            ));
        }
        if matches!(writer.encoding, wit::Encoding::Base64) && writer.validator.finish().is_err() {
            return Ok(writer.refuse(
                &mut self.assets,
                error(
                    wit::ErrorCode::InvalidEncoding,
                    "asset writer has an invalid final quantum",
                ),
            ));
        }
        let Some(spool) = writer.spool.take() else {
            return Ok(writer.refuse(
                &mut self.assets,
                error(wit::ErrorCode::Io, "asset writer is closed"),
            ));
        };
        let bytes = spool.len();
        let file = match spool.finish().await {
            Ok(file) => file,
            Err(failure) => return Ok(self.assets.refuse(writer.io_error(failure))),
        };
        let handle = match HandleResource::from_output(
            file,
            writer.content_type.clone(),
            writer.encoding,
            self.assets.origin.clone(),
        )
        .await
        {
            Ok(handle) => handle,
            Err(failure) => return Ok(writer.refuse(&mut self.assets, failure)),
        };
        let digest = match handle.source.digest(handle.info.encoding).await {
            Ok(digest) => digest,
            Err((offset, failure)) => {
                let failure = Failure::io(&mut writer.trace.failure, offset, failure);
                return Ok(self.assets.refuse(failure));
            }
        };
        writer.trace.attached = Some(digest.clone());
        let Source::File { fd, .. } = &handle.source;
        if let Some(owner) = fd.output_file() {
            self.assets.outputs.files.push(owner);
        }
        self.assets.outputs.attached.push(NewAsset {
            descriptor: self.assets.outputs.attached.len() as u32,
            content_type: writer.content_type.clone(),
            encoding: wire_encoding(writer.encoding),
            bytes,
            sha256: digest,
            derivation: None,
        });
        Ok(Ok(self.table.push(handle)?))
    }
    async fn list(&mut self) -> wasmtime::Result<Vec<wit::Info>> {
        self.assets.require_active()?;
        Ok(self
            .assets
            .rows
            .iter()
            .filter(|row| !self.assets.outputs.removed.contains(&row.id))
            .map(|row| {
                let mut info = row_info(row);
                info.sent |= self.assets.outputs.has_sent(row.id);
                info
            })
            .collect())
    }
    async fn remove(
        &mut self,
        resource: Resource<HandleResource>,
    ) -> wasmtime::Result<Result<(), wit::Error>> {
        self.assets.require_active()?;
        if !self.assets.grant.remove {
            return Ok(self
                .assets
                .refuse(error(wit::ErrorCode::Denied, "asset.remove is not granted")));
        }
        let info = &self.table.get(&resource)?.info;
        let Some(id) = info.id else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "asset.remove requires an asset in the conversation table",
            )));
        };
        if info.sent || self.assets.outputs.has_sent(id) {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::AlreadySent,
                "sent assets cannot be removed",
            )));
        }
        if !self.assets.outputs.removed.contains(&id) {
            self.assets.outputs.removed.push(id);
        }
        Ok(Ok(()))
    }
    async fn send(
        &mut self,
        resource: Resource<HandleResource>,
    ) -> wasmtime::Result<Result<(), wit::Error>> {
        self.send_asset(resource, None)
    }
}

impl crate::bindings::dekopon::asset_send::named::Host for StoreState {
    async fn send_as(
        &mut self,
        resource: Resource<HandleResource>,
        name: String,
    ) -> wasmtime::Result<Result<(), wit::Error>> {
        self.send_asset(resource, Some(name))
    }
}

impl StoreState {
    fn send_asset(
        &mut self,
        resource: Resource<HandleResource>,
        name: Option<String>,
    ) -> wasmtime::Result<Result<(), wit::Error>> {
        self.assets.require_active()?;
        if !self.assets.grant.send {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::Denied,
                "asset.send is not granted. The original is unchanged. Use a command with send permission or reply in text.",
            )));
        }
        let info = &self.table.get(&resource)?.info;
        let Some(id) = info.id else {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "asset.send requires an asset in the conversation table",
            )));
        };
        if self.assets.outputs.removed.contains(&id) {
            return Ok(self.assets.refuse(error(
                wit::ErrorCode::UnknownReference,
                "asset.send failed because the asset was removed",
            )));
        }
        let send = match name {
            Some(name) => match AssetFilename::try_from(name) {
                Ok(name) => AssetSend::Named { id, name },
                Err(reason) => {
                    return Ok(self
                        .assets
                        .refuse(error(wit::ErrorCode::Denied, &reason.to_string())));
                }
            },
            None => AssetSend::Unnamed(id),
        };
        if self.assets.outputs.has_sent(id) {
            return Ok(Ok(()));
        }
        if !info.sent {
            if self.assets.sends_remaining == 0 {
                return Ok(self.assets.refuse(error(
                    wit::ErrorCode::SendsExhausted,
                    "asset send allowance is exhausted for this reply. Keep the original for a later reply.",
                )));
            }
            self.assets.sends_remaining -= 1;
        }
        self.assets.outputs.sent.push(send);
        Ok(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_limits_match_the_shared_contract() {
        assert_eq!(
            MAX_ASSET_BYTES,
            dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64
        );
        assert_eq!(
            MAX_INVOCATION_BYTES,
            dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES as u64
        );
    }

    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, clock::ClockState, http::HttpState,
        settings::SettingsState, storage::StorageState,
    };
    use std::time::Duration;
    use wit::{Host as _, HostHandle as _, HostWriter as _};

    static FILE_READS: parking_lot::Mutex<Vec<(u64, u64, usize)>> =
        parking_lot::Mutex::new(Vec::new());

    pub(super) fn counting_read_decoded(
        file: &File,
        representation: Representation,
        offset: u64,
        count: usize,
    ) -> std::io::Result<Vec<u8>> {
        FILE_READS.lock().push((inode(file), offset, count));
        dekopon_http_host::read_decoded(file, representation, offset, count)
    }

    fn inode(file: &File) -> u64 {
        std::os::unix::fs::MetadataExt::ino(&file.metadata().unwrap())
    }

    fn field_names(record: &dekopon_test_support::Record) -> Vec<String> {
        let dekopon_test_support::Record::Event { fields, .. } = record else {
            panic!("expected an event, got {record:?}");
        };
        let mut names: Vec<_> = fields
            .to_string()
            .split_whitespace()
            .map(|field| field.split_once('=').unwrap().0.to_owned())
            .collect();
        names.sort_unstable();
        names
    }

    async fn state(
        directory: Option<AssetDirectory>,
        grant: AssetConstraints,
        inputs: AssetInputs,
        _refs: Vec<u64>,
    ) -> StoreState {
        let runtime =
            Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default()).unwrap();
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        let mut state = runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::invoke(None),
            )
            .unwrap()
            .into_data();
        state.assets =
            AssetState::invoke(inputs, grant, directory, "provider:probe.attach".to_owned())
                .await
                .unwrap();
        state
    }

    fn input(file: File, bytes: u64, sent: bool) -> AssetInputs {
        AssetInputs {
            rows: vec![AssetRow {
                id: 1,
                content_type: "text/plain".to_owned(),
                encoding: AssetEncoding::Identity,
                bytes: Some(bytes),
                origin: "chat".to_owned(),
                sent,
                derived: None,
            }],
            descriptors: vec![file.into()],
            sends_remaining: 1,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn an_unhanded_reference_names_the_unquoted_word_remedy() {
        let mut state = state(
            None,
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let failure = state
            .open("chat-asset:9".to_owned())
            .await
            .unwrap()
            .err()
            .unwrap();
        assert_eq!(failure.code, wit::ErrorCode::UnknownReference);
        assert_eq!(
            failure.message,
            "chat-asset:9 was not handed to this command; write it as its own unquoted word"
        );
    }

    #[tokio::test]
    async fn the_first_refusal_does_not_echo_an_invalid_guest_reference() {
        let mut state = state(
            None,
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        for reference in ["untrusted guest text", "chat-asset:9"] {
            let failure = state.open(reference.to_owned()).await.unwrap().unwrap_err();
            assert_eq!(failure.code, wit::ErrorCode::UnknownReference);
        }
        assert_eq!(
            state.assets.violation(),
            Some(&AssetError {
                code: AssetErrorCode::UnknownReference,
                message: "asset.open requires a chat-asset:<N> reference as its own unquoted word"
                    .into()
            })
        );
    }

    #[tokio::test]
    async fn listing_preserves_unknown_zero_and_known_lengths_without_descriptors() {
        let mut state = state(
            None,
            AssetConstraints::default(),
            AssetInputs {
                rows: [None, Some(0), Some(1234)]
                    .into_iter()
                    .enumerate()
                    .map(|(index, bytes)| AssetRow {
                        id: index as u64 + 1,
                        content_type: "image/jpeg".into(),
                        encoding: AssetEncoding::Identity,
                        bytes,
                        origin: "chat".into(),
                        sent: false,
                        derived: None,
                    })
                    .collect(),
                ..Default::default()
            },
            vec![],
        )
        .await;
        let rows = state.list().await.unwrap();
        assert_eq!(
            rows.iter().map(|row| row.stored_bytes).collect::<Vec<_>>(),
            [None, Some(0), Some(1234)]
        );
    }

    #[tokio::test]
    async fn referenced_descriptor_requires_a_known_exact_length_even_for_empty_files() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for bytes in [None, Some(1), Some(0)] {
            let mut inputs = input(File::open(file.path()).unwrap(), 0, false);
            inputs.rows[0].bytes = bytes;
            let result =
                AssetState::invoke(inputs, AssetConstraints::default(), None, "chat".into()).await;
            if bytes == Some(0) {
                assert!(result.is_ok());
            } else {
                assert!(matches!(
                    result,
                    Err(AssetAdmissionError::InvalidDescriptor)
                ));
            }
        }
    }

    #[tokio::test]
    async fn duplicated_descriptors_and_reopened_handles_have_independent_positional_cursors() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"abcdef").unwrap();
        let reader = File::open(file.path()).unwrap();
        let gateway = reader.try_clone().unwrap();
        file.close().unwrap();
        let mut state = state(
            None,
            AssetConstraints::default(),
            input(reader, 6, false),
            vec![1],
        )
        .await;
        let first = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        let second = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .read(Resource::new_borrow(first.rep()), 2)
                .await
                .unwrap()
                .unwrap(),
            b"ab"
        );
        let mut gateway_bytes = [0; 6];
        gateway.read_exact_at(&mut gateway_bytes, 0).unwrap();
        assert_eq!(&gateway_bytes, b"abcdef");
        assert_eq!(
            state
                .read(Resource::new_borrow(first.rep()), 2)
                .await
                .unwrap()
                .unwrap(),
            b"cd"
        );
        assert_eq!(
            state
                .read(Resource::new_borrow(second.rep()), 6)
                .await
                .unwrap()
                .unwrap(),
            b"abcdef"
        );
        assert_eq!(
            state
                .read_at(Resource::new_borrow(first.rep()), 1, 3)
                .await
                .unwrap()
                .unwrap(),
            b"bcd"
        );
        assert_eq!(
            state
                .read(Resource::new_borrow(first.rep()), 6)
                .await
                .unwrap()
                .unwrap(),
            b"ef"
        );
        drop(state);
        let mut later = self::state(
            None,
            AssetConstraints::default(),
            input(gateway.try_clone().unwrap(), 6, false),
            vec![1],
        )
        .await;
        let handle = later
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(later.read(handle, 6).await.unwrap().unwrap(), b"abcdef");
    }

    #[tokio::test]
    async fn streamed_assets_share_the_invocation_budget_and_response_replay_refuses_before_dispatch()
     {
        use crate::bindings::dekopon::http1_1_0::client as http;
        use http::Host as _;
        let root = tempfile::tempdir().unwrap();
        let input_file = tempfile::NamedTempFile::new().unwrap();
        input_file.as_file().set_len(MAX_ASSET_BYTES).unwrap();
        let mut state = state(
            Some(AssetDirectory::new(root.path().to_owned(), 1024)),
            AssetConstraints::default(),
            input(
                File::open(input_file.path()).unwrap(),
                MAX_ASSET_BYTES,
                false,
            ),
            vec![1],
        )
        .await;
        let server = dekopon_test_support::LoopbackServer::serving(
            b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx",
            2,
        );
        state.http = HttpState::invoke(
            Some(dekopon_capability::HttpConstraints {
                allowed_hosts: vec![server.authority().to_owned()],
                allowed_methods: vec!["POST".to_owned()],
                max_requests: 3,
                max_request_bytes: 1024,
                max_response_bytes: 1024,
                allow_plaintext_loopback: true,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            }),
            None,
            None,
            Default::default(),
            Default::default(),
            Duration::from_secs(30),
        )
        .unwrap();
        let handle = wit::Host::open(&mut state, "chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        let request = |handle, count| http::StreamedRequest {
            method: "POST".to_owned(),
            uri: server.url(),
            headers: vec![],
            body: (0..count)
                .map(|_| {
                    http::Part::Asset(http::AssetPart {
                        handle: Resource::new_borrow(handle),
                        encoding: wit::Encoding::Base64,
                    })
                })
                .collect(),
        };
        state
            .stream(request(handle.rep(), 4))
            .await
            .unwrap()
            .unwrap();
        drop(server.request());
        let response = state
            .stream(request(handle.rep(), 1))
            .await
            .unwrap()
            .unwrap();
        drop(server.request());
        assert_eq!(state.assets.written, MAX_INVOCATION_BYTES);
        let error = state
            .stream(request(response.body.rep(), 1))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, http::ErrorCode::RequestTooLarge);
        assert_eq!(
            state.assets.violation().unwrap().code,
            AssetErrorCode::TooLarge
        );
        assert_eq!(state.assets.written, MAX_INVOCATION_BYTES);
        assert_eq!(state.http.into_evidence().len(), 2);
        assert!(server.recorded().is_empty());
        server.join();
    }

    #[tokio::test]
    async fn streamed_assets_and_writers_charge_the_same_decoded_counter() {
        let root = tempfile::tempdir().unwrap();
        let mut state = state(
            Some(AssetDirectory::new(root.path().to_owned(), 1024)),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        state
            .assets
            .charge_stream(MAX_INVOCATION_BYTES - 1)
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), vec![b'x'])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.assets.written, MAX_INVOCATION_BYTES);
        assert_eq!(
            state.assets.charge_stream(1).unwrap_err().code,
            wit::ErrorCode::TooLarge
        );
        assert_eq!(
            state
                .write(Resource::new_borrow(writer.rep()), vec![b'x'])
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::TooLarge
        );
    }

    #[tokio::test]
    async fn allocation_requires_configuration_and_pure_contexts_trap() {
        let mut state = state(
            None,
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let error = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, wit::ErrorCode::Unconfigured);
        assert!(error.message.contains("assets.rootPath"));
        state.assets = AssetState::disabled();
        assert!(state.list().await.is_err());
        assert!(state.assets.attempted());
    }

    #[tokio::test]
    async fn allocation_refuses_with_actionable_error_at_the_invocation_limit() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 0).with_max_live_spools(2);
        let mut state = state(
            Some(directory),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let first = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        let refused = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(refused.code, wit::ErrorCode::TooManyAssets);
        assert_eq!(
            refused.message,
            "asset limit reached: 2 live files are open in this call (maxLiveSpoolsPerInvocation); produce fewer outputs at once"
        );
        wit::HostWriter::drop(&mut state, first).await.unwrap();
        state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_writer_is_bounded_at_64_kib_per_call_and_eight_mib_total() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), MAX_INVOCATION_BYTES);
        let mut state = state(
            Some(directory),
            AssetConstraints {
                attach: true,
                ..Default::default()
            },
            AssetInputs::default(),
            vec![],
        )
        .await;
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        for _ in 0..MAX_ASSET_BYTES / CHUNK_BYTES as u64 {
            state
                .write(Resource::new_borrow(writer.rep()), vec![b'a'; CHUNK_BYTES])
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(
            state
                .table
                .get(&writer)
                .unwrap()
                .spool
                .as_ref()
                .unwrap()
                .len(),
            MAX_ASSET_BYTES
        );
        assert_eq!(
            state
                .write(Resource::new_borrow(writer.rep()), vec![b'!'])
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::TooLarge
        );
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .write(Resource::new_borrow(writer.rep()), vec![0; CHUNK_BYTES + 1])
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::TooLarge
        );
    }

    #[tokio::test]
    async fn a_grant_sets_how_large_one_file_may_be() {
        for encoding in [wit::Encoding::Identity, wit::Encoding::Base64] {
            for limit in [MAX_ASSET_BYTES - 48 * 1024, MAX_ASSET_BYTES + 48 * 1024] {
                let root = tempfile::tempdir().unwrap();
                let mut state = state(
                    Some(AssetDirectory::new(root.path().to_owned(), u64::MAX)),
                    serde_json::from_value(
                        serde_json::json!({"attach": true, "maxFileBytes": limit}),
                    )
                    .unwrap(),
                    AssetInputs::default(),
                    vec![],
                )
                .await;
                for size in [limit, limit + 1] {
                    let writer = state
                        .allocate("video/mp4".to_owned(), encoding)
                        .await
                        .unwrap()
                        .unwrap();
                    let raw = vec![0; size as usize];
                    let stored = match encoding {
                        wit::Encoding::Identity => raw,
                        wit::Encoding::Base64 => {
                            base64::Engine::encode(&base64::STANDARD, raw).into_bytes()
                        }
                    };
                    let mut chunks = stored.chunks(CHUNK_BYTES).peekable();
                    while let Some(chunk) = chunks.next() {
                        let result = state
                            .write(Resource::new_borrow(writer.rep()), chunk.to_vec())
                            .await
                            .unwrap();
                        if size > limit && chunks.peek().is_none() {
                            assert_eq!(result.unwrap_err().code, wit::ErrorCode::TooLarge);
                        } else {
                            result.unwrap();
                        }
                    }
                    if size == limit {
                        assert_eq!(state.assets.written, limit);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn base64_writer_limits_count_decoded_bytes_including_padding() {
        let stored_limit = base64::encoded_len(MAX_ASSET_BYTES).unwrap();
        assert_eq!(stored_limit, 11_184_812);
        for extra in [0, 1] {
            let root = tempfile::tempdir().unwrap();
            let directory = AssetDirectory::new(root.path().to_owned(), stored_limit + 1);
            let mut state = state(
                Some(directory),
                AssetConstraints {
                    attach: true,
                    ..Default::default()
                },
                AssetInputs::default(),
                vec![],
            )
            .await;
            let writer = state
                .allocate("image/png".to_owned(), wit::Encoding::Base64)
                .await
                .unwrap()
                .unwrap();
            let encoded = base64::Engine::encode(
                &base64::STANDARD,
                vec![0; MAX_ASSET_BYTES as usize + extra],
            );
            assert_eq!(encoded.len() as u64, stored_limit);
            let mut result = Ok(());
            for chunk in encoded.as_bytes().chunks(CHUNK_BYTES - 1) {
                result = state
                    .write(Resource::new_borrow(writer.rep()), chunk.to_vec())
                    .await
                    .unwrap();
                if result.is_err() {
                    break;
                }
            }
            if extra == 0 {
                result.unwrap();
                assert_eq!(state.assets.written, MAX_ASSET_BYTES);
                assert_eq!(
                    state
                        .write(Resource::new_borrow(writer.rep()), vec![b'A'])
                        .await
                        .unwrap()
                        .unwrap_err()
                        .code,
                    wit::ErrorCode::TooLarge
                );
            } else {
                assert_eq!(result.unwrap_err().code, wit::ErrorCode::TooLarge);
            }
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        }
    }

    #[tokio::test]
    async fn base64_invocation_decoded_sum_accepts_forty_mib_then_refuses_one_byte() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 64 * 1024 * 1024);
        let mut state = state(
            Some(directory),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let encoded = base64::Engine::encode(&base64::STANDARD, vec![0; MAX_ASSET_BYTES as usize]);
        for _ in 0..5 {
            let writer = state
                .allocate("image/png".to_owned(), wit::Encoding::Base64)
                .await
                .unwrap()
                .unwrap();
            for chunk in encoded.as_bytes().chunks(CHUNK_BYTES - 1) {
                state
                    .write(Resource::new_borrow(writer.rep()), chunk.to_vec())
                    .await
                    .unwrap()
                    .unwrap();
            }
            wit::HostWriter::drop(&mut state, writer).await.unwrap();
        }
        assert_eq!(state.assets.written, MAX_INVOCATION_BYTES);
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Base64)
            .await
            .unwrap()
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), b"AA=".to_vec())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .write(Resource::new_borrow(writer.rep()), b"=".to_vec())
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::TooLarge
        );
    }

    #[tokio::test]
    async fn base64_input_sum_accepts_five_decoded_documents_and_refuses_one_more_byte() {
        let document = dekopon_core::asset::MAX_DECODED_DOCUMENT_BYTES as u64;
        let stored = base64::encoded_len(document).unwrap();
        for extra in [0, 1] {
            let mut inputs = AssetInputs::default();
            for id in 1..=5 {
                let tail: &[u8] = if id == 5 && extra == 1 { b"A=" } else { b"==" };
                let file = tempfile::NamedTempFile::new().unwrap();
                file.as_file().set_len(stored).unwrap();
                file.as_file().write_all_at(tail, stored - 2).unwrap();
                inputs.rows.push(AssetRow {
                    id,
                    content_type: "application/pdf".to_owned(),
                    encoding: AssetEncoding::Base64,
                    bytes: Some(stored),
                    origin: "test".to_owned(),
                    sent: false,
                    derived: None,
                });
                inputs
                    .descriptors
                    .push(File::open(file.path()).unwrap().into());
            }
            let result =
                AssetState::invoke(inputs, AssetConstraints::default(), None, "test".to_owned())
                    .await;
            if extra == 0 {
                assert!(result.is_ok());
            } else {
                assert!(
                    matches!(result, Err(AssetAdmissionError::TooLarge { size }) if size == MAX_INPUT_BYTES + 1)
                );
            }
        }
    }

    #[tokio::test]
    async fn five_attachments_fit_the_frame_and_the_sixth_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), MAX_INVOCATION_BYTES);
        let mut state = state(
            Some(directory),
            AssetConstraints {
                attach: true,
                ..Default::default()
            },
            AssetInputs::default(),
            vec![],
        )
        .await;
        for index in 0..=MAX_ASSET_DESCRIPTORS {
            let writer = state
                .allocate("text/plain".to_owned(), wit::Encoding::Identity)
                .await
                .unwrap()
                .unwrap();
            let attached = state.attach(writer).await.unwrap();
            if index == MAX_ASSET_DESCRIPTORS {
                assert_eq!(attached.unwrap_err().code, wit::ErrorCode::TooManyAssets);
            } else {
                let handle = attached.unwrap();
                assert_eq!(
                    state.info(handle).await.unwrap().origin,
                    "provider:probe.attach"
                );
                assert_eq!(
                    state.assets.outputs.attached[index].descriptor,
                    index as u32
                );
            }
        }
        assert_eq!(state.assets.outputs.files.len(), MAX_ASSET_DESCRIPTORS);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn total_writer_bytes_accept_forty_mib_and_refuse_one_more() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), MAX_INVOCATION_BYTES + 1);
        let mut state = state(
            Some(directory),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        for _ in 0..5 {
            let writer = state
                .allocate("text/plain".to_owned(), wit::Encoding::Identity)
                .await
                .unwrap()
                .unwrap();
            for _ in 0..MAX_ASSET_BYTES / CHUNK_BYTES as u64 {
                state
                    .write(Resource::new_borrow(writer.rep()), vec![0; CHUNK_BYTES])
                    .await
                    .unwrap()
                    .unwrap();
            }
            wit::HostWriter::drop(&mut state, writer).await.unwrap();
        }
        assert_eq!(state.assets.written, MAX_INVOCATION_BYTES);
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .write(Resource::new_borrow(writer.rep()), vec![0])
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::TooLarge
        );
    }

    fn trace_assets() -> (
        dekopon_test_support::CaptureLayer,
        tracing::subscriber::DefaultGuard,
    ) {
        use tracing_subscriber::layer::SubscriberExt as _;
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        (capture, guard)
    }

    #[tokio::test]
    async fn a_file_read_from_start_to_end_is_read_once() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let payload: Vec<u8> = (0..150_000_u32).map(|index| index as u8).collect();
        std::fs::write(file.path(), &payload).unwrap();
        let ours = inode(file.as_file());
        let earlier = FILE_READS.lock().len();
        let inputs = input(
            File::open(file.path()).unwrap(),
            payload.len() as u64,
            false,
        );
        let mut state = state(None, AssetConstraints::default(), inputs, vec![1]).await;
        let handle = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        let (capture, _guard) = trace_assets();
        let mut returned = Vec::new();
        loop {
            let bytes = state
                .read(Resource::new_borrow(handle.rep()), u32::MAX)
                .await
                .unwrap()
                .unwrap();
            if bytes.is_empty() {
                break;
            }
            returned.extend(bytes);
        }
        wit::HostHandle::drop(&mut state, handle).await.unwrap();
        assert!(returned == payload);
        let reads: Vec<_> = FILE_READS.lock()[earlier..]
            .iter()
            .filter(|(inode, ..)| *inode == ours)
            .map(|(_, offset, count)| (*offset, *count))
            .collect();
        assert_eq!(reads, [(0, 65_536), (65_536, 65_536), (131_072, 18_928)]);
        let records = capture.records();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].field("asset.sha256"),
            Some(hex(Sha256::new_with_prefix(&payload)).as_str())
        );
    }

    #[tokio::test]
    async fn read_trace_separates_digest_scans_and_repeated_ranges_from_consumption() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"YWJjZGVm").unwrap();
        let mut inputs = input(File::open(file.path()).unwrap(), 8, false);
        inputs.rows[0].encoding = AssetEncoding::Base64;
        let mut state = state(None, AssetConstraints::default(), inputs, vec![1]).await;
        for (offsets, outcome) in [
            (&[0, 3][..], "complete"),
            (&[0, 0], "partial"),
            (&[0, 2], "partial"),
            (&[3, 0], "partial"),
            (&[3, 0, 3], "partial"),
            (&[0, 0, 3], "partial"),
            (&[0, 3, 0], "partial"),
        ] {
            let handle = state
                .open("chat-asset:1".to_owned())
                .await
                .unwrap()
                .unwrap();
            let (capture, _guard) = trace_assets();
            for offset in offsets {
                state
                    .read_at(Resource::new_borrow(handle.rep()), *offset, 3)
                    .await
                    .unwrap()
                    .unwrap();
            }
            wit::HostHandle::drop(&mut state, handle).await.unwrap();
            let records = capture.records();
            assert_eq!(records.len(), 1);
            let read = &records[0];
            assert_eq!(read.field("message"), Some("asset.consumed"));
            assert_eq!(read.field("asset.stored_bytes"), Some("8"));
            assert_eq!(read.field("outcome"), Some(outcome), "{offsets:?}");
            let digest = hex(Sha256::new_with_prefix(b"abcdef"));
            assert_eq!(
                read.field("asset.sha256"),
                (outcome == "complete").then_some(digest.as_str())
            );
        }
        let handle = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        let (capture, _guard) = trace_assets();
        state
            .read(Resource::new_borrow(handle.rep()), 2)
            .await
            .unwrap()
            .unwrap();
        file.as_file().set_len(0).unwrap();
        for offset in [2, 4] {
            assert_eq!(
                state
                    .read_at(Resource::new_borrow(handle.rep()), offset, 2)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .code,
                wit::ErrorCode::Io
            );
        }
        drop(state);
        let reads = capture.events_where("dekopon_broker_host::asset", &[]);
        assert_eq!(reads.len(), 1);
        let read = &reads[0];
        assert_eq!(
            field_names(read),
            [
                "asset.content_type",
                "asset.id",
                "asset.stored_bytes",
                "error.code",
                "error.kind",
                "error.offset",
                "message",
                "outcome",
            ]
        );
        assert_eq!(read.field("outcome"), Some("failed"));
        assert_eq!(read.field("error.offset"), Some("2"));
        assert_eq!(read.field("error.kind"), Some("UnexpectedEof"));
    }

    #[tokio::test]
    async fn writer_trace_counts_accepted_bytes_once_and_keeps_the_first_refusal() {
        let root = tempfile::tempdir().unwrap();
        let mut state = state(
            Some(AssetDirectory::new(root.path().to_owned(), 1024)),
            AssetConstraints {
                attach: true,
                ..Default::default()
            },
            AssetInputs::default(),
            vec![],
        )
        .await;
        for chunk in [40, 4] {
            let (capture, _guard) = trace_assets();
            let writer = state
                .allocate("text/plain".to_owned(), wit::Encoding::Base64)
                .await
                .unwrap()
                .unwrap();
            for bytes in b"YWJj".repeat(10).chunks(chunk) {
                state
                    .write(Resource::new_borrow(writer.rep()), bytes.to_vec())
                    .await
                    .unwrap()
                    .unwrap();
            }
            state.attach(writer).await.unwrap().unwrap();
            let records = capture.records();
            assert_eq!(records.len(), 1);
            let event = &records[0];
            assert_eq!(event.field("message"), Some("asset.attached"));
            assert_eq!(
                field_names(event),
                [
                    "asset.content_type",
                    "asset.sha256",
                    "asset.stored_bytes",
                    "message",
                    "outcome",
                ]
            );
            assert_eq!(event.field("asset.stored_bytes"), Some("40"));
            assert_eq!(event.field("outcome"), Some("complete"));
            assert_eq!(
                event.field("asset.sha256"),
                Some(state.assets.outputs.attached[0].sha256.as_str())
            );
        }
        let (capture, _guard) = trace_assets();
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Base64)
            .await
            .unwrap()
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), b"YWJj".to_vec())
            .await
            .unwrap()
            .unwrap();
        for code in [wit::ErrorCode::InvalidEncoding, wit::ErrorCode::Io] {
            assert_eq!(
                state
                    .write(Resource::new_borrow(writer.rep()), b"!!!!".to_vec())
                    .await
                    .unwrap()
                    .unwrap_err()
                    .code,
                code
            );
        }
        wit::HostWriter::drop(&mut state, writer).await.unwrap();
        let records = capture.records();
        assert_eq!(records.len(), 1, "{records:?}");
        let event = &records[0];
        assert_eq!(event.field("outcome"), Some("failed"));
        assert_eq!(event.field("asset.stored_bytes"), Some("4"));
        assert_eq!(event.field("error.offset"), Some("4"));
        assert_eq!(
            event.field("error.code"),
            Some("ErrorCode::InvalidEncoding")
        );
        assert_eq!(event.field("asset.sha256"), None);
    }

    #[tokio::test]
    async fn attaching_after_a_refused_guest_list_does_not_trace_a_complete_digest() {
        let root = tempfile::tempdir().unwrap();
        let mut state = state(
            Some(AssetDirectory::new(root.path().to_owned(), 1024)),
            AssetConstraints {
                attach: true,
                ..Default::default()
            },
            AssetInputs::default(),
            vec![],
        )
        .await;
        let (capture, _guard) = trace_assets();
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), vec![1])
            .await
            .unwrap()
            .unwrap();
        let resource = state.table.get_mut(&writer).unwrap();
        resource
            .refuse_guest_list(&mut state.assets, CHUNK_BYTES + 1)
            .unwrap_err();
        state.attach(writer).await.unwrap().unwrap();
        let records = capture.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].field("message"), Some("asset.attached"));
        assert_eq!(records[0].field("outcome"), Some("failed"));
        assert_eq!(records[0].field("error.offset"), Some("1"));
        assert_eq!(records[0].field("asset.sha256"), None);
    }

    #[tokio::test]
    async fn attach_hashes_decoded_bytes_and_reads_at_decoded_offsets() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 100);
        let mut state = state(
            Some(directory),
            AssetConstraints {
                attach: true,
                ..Default::default()
            },
            AssetInputs::default(),
            vec![],
        )
        .await;
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Base64)
            .await
            .unwrap()
            .unwrap();
        for bytes in [b"YWJ".as_slice(), b"jZGVm"] {
            state
                .write(Resource::new_borrow(writer.rep()), bytes.to_vec())
                .await
                .unwrap()
                .unwrap();
        }
        let handle = state.attach(writer).await.unwrap().unwrap();
        assert_eq!(
            state
                .read_at(Resource::new_borrow(handle.rep()), 1, 4)
                .await
                .unwrap()
                .unwrap(),
            b"bcde"
        );
        assert_eq!(
            state.assets.outputs.attached[0].sha256,
            Sha256::digest(b"abcdef")
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        assert!(
            state.assets.outputs.files[0]
                .file()
                .write_at(b"x", 0)
                .is_err()
        );
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Base64)
            .await
            .unwrap()
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), b"Zg=".to_vec())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state.attach(writer).await.unwrap().unwrap_err().code,
            wit::ErrorCode::InvalidEncoding
        );
    }

    #[tokio::test]
    async fn grants_send_allowance_duplicate_send_and_sent_removal_are_enforced() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut state = state(
            None,
            AssetConstraints::default(),
            input(File::open(file.path()).unwrap(), 0, false),
            vec![1],
        )
        .await;
        let handle = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .send(Resource::new_borrow(handle.rep()))
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::Denied
        );
        state.assets.grant.send = true;
        state.assets.sends_remaining = 0;
        assert_eq!(
            state
                .send(Resource::new_borrow(handle.rep()))
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::SendsExhausted
        );
        state.assets.sends_remaining = 1;
        state
            .send(Resource::new_borrow(handle.rep()))
            .await
            .unwrap()
            .unwrap();
        state
            .send(Resource::new_borrow(handle.rep()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.assets.outputs.sent, [AssetSend::Unnamed(1)]);
        assert_eq!(state.assets.sends_remaining, 0);
        state.assets.grant.remove = true;
        assert_eq!(
            state
                .remove(Resource::new_borrow(handle.rep()))
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::AlreadySent
        );
    }

    #[tokio::test]
    async fn a_bad_name_refuses_the_send_without_marking_the_asset_or_spending_a_slot() {
        use crate::bindings::dekopon::asset_send::named::Host as _;
        let file = tempfile::NamedTempFile::new().unwrap();
        let separator = "Remove slashes and backslashes from the file name.";
        let control = "Remove control characters from the file name.";
        let size = "Shorten the file name to at most 255 bytes.";
        let missing = "Use a nonempty file name other than '.' or '..'.";
        for (name, reason) in [
            ("".to_owned(), missing),
            (".".to_owned(), missing),
            ("..".to_owned(), missing),
            ("dir/days.txt".to_owned(), separator),
            ("dir\\days.txt".to_owned(), separator),
            ("days\n.txt".to_owned(), control),
            ("days\u{85}.txt".to_owned(), control),
            ("é".repeat(128), size),
            (
                "dir/\0".to_owned(),
                "Remove slashes and backslashes from the file name. Remove control characters from the file name.",
            ),
        ] {
            let mut state = state(
                None,
                AssetConstraints {
                    send: true,
                    ..Default::default()
                },
                input(File::open(file.path()).unwrap(), 0, false),
                vec![1],
            )
            .await;
            let handle = state
                .open("chat-asset:1".to_owned())
                .await
                .unwrap()
                .unwrap();
            let refusal = state
                .send_as(Resource::new_borrow(handle.rep()), name)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(refusal.code, wit::ErrorCode::Denied);
            assert_eq!(refusal.message, reason);
            assert_eq!(state.assets.violation().unwrap().message, reason);
            assert!(state.assets.outputs.sent.is_empty());
            assert_eq!(state.assets.sends_remaining, 1);
            assert!(!state.list().await.unwrap()[0].sent);
        }
    }

    #[tokio::test]
    async fn named_and_unnamed_sends_share_the_grant_and_only_the_first_name_is_queued() {
        use crate::bindings::dekopon::asset_send::named::Host as _;
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut state = state(
            None,
            AssetConstraints::default(),
            input(File::open(file.path()).unwrap(), 0, false),
            vec![1],
        )
        .await;
        let handle = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        let borrow = || Resource::new_borrow(handle.rep());
        assert_eq!(
            state
                .send_as(borrow(), "days.txt".into())
                .await
                .unwrap()
                .unwrap_err()
                .code,
            wit::ErrorCode::Denied
        );
        assert!(state.assets.outputs.sent.is_empty());
        state.assets.grant.send = true;
        let name = format!("{}x", "é".repeat(127));
        state
            .send_as(borrow(), name.clone())
            .await
            .unwrap()
            .unwrap();
        state
            .send_as(borrow(), "other.txt".into())
            .await
            .unwrap()
            .unwrap();
        state.send(borrow()).await.unwrap().unwrap();
        assert_eq!(
            state.assets.outputs.sent,
            [AssetSend::Named {
                id: 1,
                name: name.try_into().unwrap()
            }]
        );
        assert_eq!(state.assets.sends_remaining, 0);
        assert!(state.list().await.unwrap()[0].sent);
    }

    #[tokio::test]
    async fn a_previously_marked_send_reports_the_id_once_without_spending_allowance() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for remaining in [0, 1] {
            let mut inputs = input(File::open(file.path()).unwrap(), 0, true);
            inputs.sends_remaining = remaining;
            let mut state = state(
                None,
                AssetConstraints {
                    send: true,
                    ..Default::default()
                },
                inputs,
                vec![1],
            )
            .await;
            let handle = state
                .open("chat-asset:1".to_owned())
                .await
                .unwrap()
                .unwrap();
            for _ in 0..2 {
                state
                    .send(Resource::new_borrow(handle.rep()))
                    .await
                    .unwrap()
                    .unwrap();
            }
            assert_eq!(state.assets.outputs.sent, [AssetSend::Unnamed(1)]);
            assert_eq!(state.assets.sends_remaining, remaining);
        }
    }

    #[tokio::test]
    async fn dropping_invocation_resources_removes_unattached_files_and_releases_budget() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let mut state = state(
            Some(directory.clone()),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        state
            .write(Resource::new_borrow(writer.rep()), b"four".to_vec())
            .await
            .unwrap()
            .unwrap();
        drop(state);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        directory
            .allocate()
            .await
            .unwrap()
            .write(b"four".to_vec())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn writable_descriptors_are_refused_before_guest_execution() {
        let file = tempfile::NamedTempFile::new().unwrap();
        assert!(
            AssetState::invoke(
                input(file.reopen().unwrap(), 0, false),
                AssetConstraints::default(),
                None,
                "provider:probe".to_owned()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn a_pending_asset_job_times_out_the_invocation_after_guest_success() {
        use dekopon_test_support::{CaptureLayer, Record, provider_fixture};
        use tokio::{io::AsyncReadExt as _, sync::oneshot};
        use tracing_subscriber::prelude::*;

        let registry = crate::BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 11);
        let (stdout, peer) = std::os::unix::net::UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let mut peer = tokio::net::UnixStream::from_std(peer).unwrap();
        let inputs = AssetInputs {
            streams: Some(crate::Streams {
                stdin: None,
                stdout: stdout.into(),
            }),
            ..Default::default()
        };
        let jobs = inputs.jobs.clone();
        let (release, held) = oneshot::channel();
        let (started, running) = oneshot::channel();
        let job = jobs.run(move || {
            started.send(()).unwrap();
            held.blocking_recv().unwrap();
            Ok(())
        });
        tokio::pin!(job);
        tokio::select! {
            _ = &mut job => panic!("job finished before release"),
            result = running => result.unwrap(),
        }

        let capture = CaptureLayer::new();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let constraints = dekopon_capability::ExecutionConstraints {
            timeout_ms: 30_000,
            asset: Some(AssetConstraints {
                attach: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let capability = "http-probe.fetch".parse().unwrap();
        let arguments = serde_json::json!({"assetMode":"attach"});
        let invocation = tokio::time::timeout(
            Duration::from_secs(90),
            registry.providers[0].invoke(
                None,
                &capability,
                &arguments,
                &constraints,
                None,
                Default::default(),
                None,
                inputs,
                Some(directory.clone()),
            ),
        );
        // Stdout closes only once the guest is done, so the budget is spent on the held job alone.
        let spend_budget_after_guest = async {
            let mut output = String::new();
            peer.read_to_string(&mut output).await.unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(constraints.timeout_ms)).await;
            tokio::time::resume();
            output
        };
        let (failure, output) = tokio::join!(invocation, spend_budget_after_guest);
        let failure = failure
            .expect("invocation waited for the held job")
            .unwrap_err();
        release.send(()).unwrap();
        job.await.unwrap();
        assert_eq!(output, "{\"ok\":true}\n");
        assert!(matches!(
            *failure.error,
            crate::BrokerHostError::Timeout {
                timeout_ms: 30_000,
                ..
            }
        ));
        let records = capture.records();
        assert!(records.iter().any(|r| {
            matches!(
                r,
                Record::Span {
                    name: "sync.wait",
                    ..
                }
            ) && r.field("sync.name") == Some("asset.jobs")
                && r.field("sync.kind") == Some("wait")
        }));
        assert_eq!(
            records.iter().find_map(|r| r.field("sync.outcome")),
            Some("cancelled")
        );
        directory
            .allocate()
            .await
            .unwrap()
            .write(vec![0; 11])
            .await
            .unwrap();
    }

    async fn channel_provider() -> crate::BrokerWasmProvider {
        crate::BrokerProviderRegistry::load(
            [dekopon_test_support::provider_fixture(
                "http-probe-provider.wasm",
            )],
            BrokerHostLimits::default(),
        )
        .await
        .unwrap()
        .providers
        .remove(0)
    }

    async fn channel_store(
        provider: &crate::BrokerWasmProvider,
        root: &std::path::Path,
        sender: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> (
        wasmtime::Store<StoreState>,
        std::thread::JoinHandle<Vec<u8>>,
    ) {
        let http =
            HttpState::describe(provider.runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        let mut store = provider
            .runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::invoke(None),
            )
            .unwrap();
        let (host, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        let captured = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut peer, &mut bytes).unwrap();
            bytes
        });
        store.data_mut().stdio = crate::stdio::StdioState::invoke(Some(crate::Streams {
            stdin: None,
            stdout: host.into(),
        }))
        .unwrap();
        store.data_mut().assets = AssetState::invoke(
            AssetInputs::default(),
            AssetConstraints::default(),
            Some(AssetDirectory::new(root.to_owned(), 100)),
            "provider:http-probe.fetch".to_owned(),
        )
        .await
        .unwrap();
        store.data_mut().assets.channel_sink = Some(sender);
        (store, captured)
    }

    #[tokio::test]
    async fn a_capacity_one_channel_sink_suspends_and_resumes_the_real_guest_without_changing_wit()
    {
        let root = tempfile::tempdir().unwrap();
        let provider = channel_provider().await;
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let (mut store, captured) = channel_store(&provider, root.path(), sender).await;
        let capability = "http-probe.fetch".parse().unwrap();
        let constraints = dekopon_capability::ExecutionConstraints::default();
        let (capture, _guard) = trace_assets();
        {
            let call = provider.execute_in_store(
                &mut store,
                &capability,
                r#"{"assetMode":"channel"}"#,
                None,
                &constraints,
                Duration::from_secs(5),
                crate::CallEnd::default(),
            );
            tokio::pin!(call);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut call)
                    .await
                    .is_err()
            );
            assert_eq!(receiver.recv().await.unwrap(), b"asset ");
            assert_eq!(call.await.unwrap(), 0);
            assert_eq!(receiver.recv().await.unwrap(), b"probe");
        }
        drop(store);
        let events = capture.events_where("dekopon_broker_host::asset", &[]);
        assert_eq!(events.len(), 1);
        let trace = &events[0];
        assert_eq!(trace.field("asset.stored_bytes"), Some("11"));
        assert_eq!(trace.field("outcome"), Some("partial"));
        assert_eq!(trace.field("asset.sha256"), None);
        assert_eq!(captured.join().unwrap(), b"{\"ok\":true}\n");
    }

    #[tokio::test]
    async fn an_asset_write_gives_back_the_response_the_component_already_copied() {
        const RESPONSE: usize = 200 * 1024 * 1024;
        let root = tempfile::tempdir().unwrap();
        let provider = channel_provider().await;
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.try_send(b"held".to_vec()).unwrap();
        let (mut store, captured) = channel_store(&provider, root.path(), sender).await;
        let reserve = store.data().limits.body_reserve().unwrap();
        let capability = "http-probe.fetch".parse().unwrap();
        let constraints = dekopon_capability::ExecutionConstraints::default();
        {
            let call = provider.execute_in_store(
                &mut store,
                &capability,
                r#"{"assetMode":"channel"}"#,
                None,
                &constraints,
                Duration::from_secs(5),
                crate::CallEnd::default(),
            );
            tokio::pin!(call);
            let pause = Duration::from_millis(50);
            assert!(tokio::time::timeout(pause, &mut call).await.is_err());
            reserve(RESPONSE).unwrap();
            reserve(RESPONSE).unwrap_err();
            assert_eq!(receiver.recv().await.unwrap(), b"held");
            while reserve(RESPONSE).is_err() {
                assert!(tokio::time::timeout(pause, &mut call).await.is_err());
            }
            assert_eq!(receiver.recv().await.unwrap(), b"asset ");
            assert_eq!(call.await.unwrap(), 0);
        }
        drop(store);
        assert_eq!(captured.join().unwrap(), b"{\"ok\":true}\n");
    }

    #[tokio::test]
    async fn input_rows_over_the_invocation_bound_are_refused() {
        let count = MAX_ASSET_DESCRIPTORS + 1;
        let inputs = AssetInputs {
            rows: (1..=count as u64)
                .map(|id| AssetRow {
                    id,
                    content_type: "text/plain".to_owned(),
                    encoding: AssetEncoding::Identity,
                    bytes: Some(0),
                    origin: "chat".to_owned(),
                    sent: false,
                    derived: None,
                })
                .collect(),
            ..Default::default()
        };
        let admitted = AssetState::invoke(
            inputs,
            AssetConstraints::default(),
            None,
            "provider:probe".to_owned(),
        )
        .await;
        assert!(matches!(admitted, Err(AssetAdmissionError::TooManyRows)));
    }

    #[tokio::test]
    async fn input_descriptor_lengths_accept_the_input_ceiling_and_refuse_one_more() {
        for bytes in [MAX_INPUT_BYTES, MAX_INPUT_BYTES + 1] {
            let file = tempfile::NamedTempFile::new().unwrap();
            file.as_file().set_len(bytes).unwrap();
            let admitted = AssetState::invoke(
                input(File::open(file.path()).unwrap(), bytes, false),
                AssetConstraints::default(),
                None,
                "provider:probe".to_owned(),
            )
            .await;
            if bytes == MAX_INPUT_BYTES {
                assert!(admitted.is_ok());
            } else {
                assert!(
                    matches!(admitted, Err(AssetAdmissionError::TooLarge { size }) if size == MAX_INPUT_BYTES + 1)
                );
            }
        }
    }

    #[tokio::test]
    async fn attach_without_a_grant_is_denied_and_destroys_the_consumed_writer() {
        let root = tempfile::tempdir().unwrap();
        let mut state = state(
            Some(AssetDirectory::new(root.path().to_owned(), 1)),
            AssetConstraints::default(),
            AssetInputs::default(),
            vec![],
        )
        .await;
        let writer = state
            .allocate("text/plain".to_owned(), wit::Encoding::Identity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state.attach(writer).await.unwrap().unwrap_err().code,
            wit::ErrorCode::Denied
        );
        assert!(state.assets.outputs.attached.is_empty());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }
    #[tokio::test]
    async fn host_reads_clamp_one_past_64_kib_and_preserve_the_remaining_byte() {
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file().set_len((CHUNK_BYTES + 1) as u64).unwrap();
        let mut state = state(
            None,
            AssetConstraints::default(),
            input(
                File::open(file.path()).unwrap(),
                (CHUNK_BYTES + 1) as u64,
                false,
            ),
            vec![1],
        )
        .await;
        let handle = state
            .open("chat-asset:1".to_owned())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .read(Resource::new_borrow(handle.rep()), (CHUNK_BYTES + 1) as u32)
                .await
                .unwrap()
                .unwrap()
                .len(),
            CHUNK_BYTES
        );
        assert_eq!(
            state
                .read(Resource::new_borrow(handle.rep()), 1)
                .await
                .unwrap()
                .unwrap()
                .len(),
            1
        );
    }
}
