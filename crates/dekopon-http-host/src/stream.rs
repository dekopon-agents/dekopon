use super::asset::{AssetDirectory, AssetFile, AssetIoError, AssetReader, Completed};
use super::{
    BufferedHttpClient, ErrorCode, Header, HttpError, Request, Response, http_error,
    is_forbidden_response_header, map_reqwest_error,
};
use bytes::{Buf as _, Bytes};
use dekopon_capability::HttpConstraints;
use dekopon_core::base64::{self, Engine as _};
use flate2::bufread::{GzDecoder, ZlibDecoder};
use http_body::{Body, Frame, SizeHint};
use reqwest::{Method, StatusCode};
use sha2::{Digest as _, Sha256};
use std::{
    collections::VecDeque,
    fs::File,
    io::{self, BufRead, Read},
    os::unix::fs::FileExt as _,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};
use tokio::time::{Instant, timeout, timeout_at};
use tracing::Instrument as _;

pub const CHUNK_BYTES: usize = dekopon_core::asset::MAX_ASSET_CHUNK_BYTES;
const RAW_ENCODE_CHUNK: usize = CHUNK_BYTES / 4 * 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Representation {
    Identity,
    Base64,
}

pub struct FilePart {
    pub file: AssetReader,
    pub stored: Representation,
    pub wire: Representation,
    pub decoded_bytes: u64,
    pub id: Option<u64>,
    pub content_type: String,
}

pub enum Part {
    Literal(Vec<u8>),
    Asset(FilePart),
}

pub struct StreamedRequest {
    pub method: String,
    pub uri: String,
    pub headers: Vec<Header>,
    pub body: Vec<Part>,
}

pub struct StreamedResponse {
    pub status: u16,
    pub headers: Vec<Header>,
    pub body: AssetFile,
}

#[derive(Clone, Copy)]
pub(super) struct RequestLengths {
    pub literal: u64,
    pub decoded_assets: u64,
    pub total: u64,
}

struct ActiveFile {
    part: FilePart,
    cursor: u64,
    digest: Sha256,
    wire_bytes: u64,
    read_time: std::time::Duration,
    encode_time: std::time::Duration,
    failure: Option<io::ErrorKind>,
    span: tracing::Span,
    dispatch: tracing::Dispatch,
}
struct Chunk {
    active: ActiveFile,
    decoded: usize,
    bytes: Bytes,
}
struct StreamBody {
    span: tracing::Span,
    dispatch: tracing::Dispatch,
    parts: VecDeque<Part>,
    active: Option<ActiveFile>,
    pending: Option<dekopon_concurrency::Offload<Completed<Result<Chunk, AssetIoError>>>>,
    remaining: u64,
    upload: Arc<Upload>,
}

enum UploadState {
    Open,
    Reading,
    Draining,
    Failed(AssetIoError),
    Closed(Option<AssetIoError>),
}

struct Upload(tokio::sync::watch::Sender<UploadState>);

impl Default for Upload {
    fn default() -> Self {
        Self(tokio::sync::watch::Sender::new(UploadState::Open))
    }
}

impl Upload {
    fn start(self: &Arc<Self>) -> Option<Reading> {
        self.0
            .send_if_modified(|state| match state {
                UploadState::Open => {
                    *state = UploadState::Reading;
                    true
                }
                UploadState::Reading
                | UploadState::Draining
                | UploadState::Failed(_)
                | UploadState::Closed(_) => false,
            })
            .then(|| Reading(Some(Arc::clone(self))))
    }

    fn finish(&self, failure: Option<AssetIoError>) {
        self.0.send_modify(|state| {
            *state = match (std::mem::replace(state, UploadState::Closed(None)), failure) {
                (UploadState::Reading, None) => UploadState::Open,
                (UploadState::Reading, Some(failure)) => UploadState::Failed(failure),
                (UploadState::Draining, failure) => UploadState::Closed(failure),
                (
                    unchanged @ (UploadState::Open
                    | UploadState::Failed(_)
                    | UploadState::Closed(_)),
                    _,
                ) => unchanged,
            };
        });
    }

    async fn close(&self) -> Option<AssetIoError> {
        self.0.send_modify(|state| {
            *state = match std::mem::replace(state, UploadState::Closed(None)) {
                UploadState::Open => UploadState::Closed(None),
                UploadState::Reading => UploadState::Draining,
                UploadState::Failed(failure) => UploadState::Closed(Some(failure)),
                unchanged @ (UploadState::Draining | UploadState::Closed(_)) => unchanged,
            };
        });
        let mut closed = self.0.subscribe();
        let state = closed
            .wait_for(|state| match state {
                UploadState::Closed(_) => true,
                UploadState::Open
                | UploadState::Reading
                | UploadState::Draining
                | UploadState::Failed(_) => false,
            })
            .await
            .ok()?;
        match &*state {
            UploadState::Closed(outcome) => outcome.clone(),
            UploadState::Open
            | UploadState::Reading
            | UploadState::Draining
            | UploadState::Failed(_) => None,
        }
    }
}

struct Reading(Option<Arc<Upload>>);

impl Reading {
    fn finish<T>(mut self, result: io::Result<T>) -> Result<T, AssetIoError> {
        let result = result.map_err(AssetIoError::from);
        if let Some(upload) = self.0.take() {
            upload.finish(result.as_ref().err().cloned());
        }
        result
    }
}

// close waits on this finish to leave Draining, so an unfinished read must still settle.
impl Drop for Reading {
    fn drop(&mut self) {
        if let Some(upload) = self.0.take() {
            upload.finish(Some(AssetIoError::Worker));
        }
    }
}

impl StreamBody {
    fn new(parts: Vec<Part>) -> Result<(Self, RequestLengths), HttpError> {
        let mut lengths = RequestLengths {
            literal: 0,
            decoded_assets: 0,
            total: 0,
        };
        for part in &parts {
            let bytes = match part {
                Part::Literal(bytes) => {
                    lengths.literal =
                        lengths
                            .literal
                            .checked_add(bytes.len() as u64)
                            .ok_or_else(|| {
                                http_error(ErrorCode::RequestTooLarge, "literal length overflow")
                            })?;
                    bytes.len() as u64
                }
                Part::Asset(asset) => {
                    lengths.decoded_assets = lengths
                        .decoded_assets
                        .checked_add(asset.decoded_bytes)
                        .filter(|bytes| {
                            *bytes <= dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES as u64
                        })
                        .ok_or_else(|| {
                            http_error(
                                ErrorCode::RequestTooLarge,
                                "asset parts exceed the decoded invocation byte ceiling",
                            )
                        })?;
                    match asset.wire {
                        Representation::Identity => asset.decoded_bytes,
                        Representation::Base64 => base64::encoded_len(asset.decoded_bytes)
                            .map_err(|_overflow| {
                                http_error(ErrorCode::RequestTooLarge, "encoded length overflow")
                            })?,
                    }
                }
            };
            lengths.total = lengths
                .total
                .checked_add(bytes)
                .ok_or_else(|| http_error(ErrorCode::RequestTooLarge, "body length overflow"))?;
        }
        Ok((
            Self {
                span: tracing::Span::current(),
                dispatch: tracing::dispatcher::get_default(Clone::clone),
                parts: parts.into(),
                active: None,
                pending: None,
                remaining: lengths.total,
                upload: Arc::default(),
            },
            lengths,
        ))
    }
}

impl Body for StreamBody {
    type Data = Bytes;
    type Error = AssetIoError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, AssetIoError>>> {
        let this = self.get_mut();
        loop {
            if let Some(pending) = &mut this.pending {
                let result = ready!(Pin::new(pending).poll(cx)).map(|completed| completed.value);
                this.pending = None;
                let mut chunk = match result {
                    Ok(Ok(chunk)) => chunk,
                    Ok(Err(failure)) => return Poll::Ready(Some(Err(failure))),
                    Err(failure) => {
                        dekopon_core::error_event!(
                            event: "http_asset_worker_failed",
                            class: dekopon_core::TaskOutcome::from(failure).category()
                        );
                        return Poll::Ready(Some(Err(AssetIoError::Worker)));
                    }
                };
                this.remaining -= chunk.bytes.len() as u64;
                chunk.active.cursor += chunk.decoded as u64;
                chunk.active.wire_bytes += chunk.bytes.len() as u64;
                if chunk.active.cursor < chunk.active.part.decoded_bytes {
                    this.active = Some(chunk.active);
                }
                return Poll::Ready(Some(Ok(Frame::data(chunk.bytes))));
            }
            if let Some(active) = this.active.take()
                && active.cursor < active.part.decoded_bytes
            {
                let jobs = active.part.file.jobs().clone();
                let Some(reading) = this.upload.start() else {
                    this.parts.clear();
                    return Poll::Ready(None);
                };
                this.pending = Some(jobs.spawn(move || reading.finish(read_chunk(active))));
                continue;
            }
            match this.parts.pop_front() {
                Some(Part::Literal(bytes)) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    this.remaining -= bytes.len() as u64;
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(bytes)))));
                }
                Some(Part::Asset(part)) => {
                    this.active = Some(ActiveFile {
                        part,
                        cursor: 0,
                        digest: Sha256::new(),
                        wire_bytes: 0,
                        read_time: Default::default(),
                        encode_time: Default::default(),
                        failure: None,
                        span: this.span.clone(),
                        dispatch: this.dispatch.clone(),
                    })
                }
                None => return Poll::Ready(None),
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }
}

impl Drop for ActiveFile {
    fn drop(&mut self) {
        let outcome = match self.failure {
            Some(_) => "failed",
            None if self.cursor == self.part.decoded_bytes => "complete",
            None => "partial",
        };
        let digest = (self.cursor == self.part.decoded_bytes).then(|| {
            self.digest
                .finalize_reset()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        });
        let stored = match self.part.stored {
            Representation::Identity => Some(self.cursor as usize),
            Representation::Base64 => ::base64::encoded_len(self.cursor as usize, true),
        };
        tracing::dispatcher::with_default(&self.dispatch, || {
            self.span.in_scope(|| {
                tracing::info!(
                    "asset.id" = self.part.id,
                    "asset.content_type" = self.part.content_type,
                    "asset.stored" = ?self.part.stored,
                    "asset.wire" = ?self.part.wire,
                    "asset.bytes" = self.cursor,
                    "asset.stored_bytes" = stored,
                    "asset.decoded_bytes" = self.cursor,
                    "asset.wire_bytes" = self.wire_bytes,
                    "asset.expected_bytes" = self.part.decoded_bytes,
                    "asset.chunk_limit" = RAW_ENCODE_CHUNK,
                    "asset.invocation_limit" = dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES,
                    "asset.read_us" = self.read_time.as_micros() as u64,
                    "asset.encode_us" = self.encode_time.as_micros() as u64,
                    "asset.sha256" = digest,
                    "error.kind" = self.failure.map(tracing::field::debug),
                    "error.offset" = self.failure.map(|_| self.cursor),
                    outcome,
                    "http.asset.streamed"
                );
            })
        });
    }
}

fn read_chunk(mut active: ActiveFile) -> io::Result<Chunk> {
    let count = (active.part.decoded_bytes - active.cursor).min(RAW_ENCODE_CHUNK as u64) as usize;
    let started = std::time::Instant::now();
    let decoded = read_decoded(
        active.part.file.file(),
        active.part.stored,
        active.cursor,
        count,
    );
    active.read_time += started.elapsed();
    let decoded = decoded.inspect_err(|error| active.failure = Some(error.kind()))?;
    active.digest.update(&decoded);
    let bytes = match active.part.wire {
        Representation::Identity => decoded,
        Representation::Base64 => {
            let started = std::time::Instant::now();
            let encoded = base64::STANDARD.encode(&decoded).into_bytes();
            active.encode_time += started.elapsed();
            encoded
        }
    };
    Ok(Chunk {
        active,
        decoded: count,
        bytes: Bytes::from(bytes),
    })
}

impl crate::UsageFormat {
    pub(crate) fn read_spool(self, file: &File) -> Option<crate::HttpUsage> {
        let reader = io::BufReader::new(PositionalReader { file, offset: 0 });
        self.read(serde_json::Deserializer::from_reader(reader))
    }
}

struct PositionalReader<'a> {
    file: &'a File,
    offset: u64,
}
impl io::Read for PositionalReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read_at(bytes, self.offset)?;
        self.offset += count as u64;
        Ok(count)
    }
}

pub fn read_decoded(
    file: &File,
    representation: Representation,
    offset: u64,
    count: usize,
) -> io::Result<Vec<u8>> {
    if count > CHUNK_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "asset read exceeds chunk bound",
        ));
    }
    let mut bytes = vec![0; count];
    match representation {
        Representation::Identity => file.read_exact_at(&mut bytes, offset)?,
        Representation::Base64 => {
            let aligned = base64::read_offset(offset)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
            let reader = PositionalReader {
                file,
                offset: aligned.encoded,
            };
            let mut decoder = base64::DecoderReader::new(reader, &base64::STANDARD);
            let mut skip = [0; 2];
            decoder.read_exact(&mut skip[..usize::from(aligned.skip)])?;
            decoder.read_exact(&mut bytes)?;
        }
    }
    Ok(bytes)
}

impl BufferedHttpClient {
    pub async fn stream(
        &mut self,
        request: StreamedRequest,
        directory: &AssetDirectory,
    ) -> Result<StreamedResponse, HttpError> {
        let index = self.evidence.len();
        let mut head = Request {
            method: request.method,
            uri: request.uri,
            headers: request.headers,
            body: Vec::new(),
        };
        let span = self.open_request_span(&head);
        let mut in_flight = super::InFlight::armed(&span);
        let result = self
            .stream_checked(&mut head, request.body, directory)
            .instrument(span.clone())
            .await;
        self.record_request(&span, index, &head, &result);
        in_flight.settle();
        result
    }

    async fn stream_checked(
        &mut self,
        head: &mut Request,
        parts: Vec<Part>,
        directory: &AssetDirectory,
    ) -> Result<StreamedResponse, HttpError> {
        let (body, lengths) = StreamBody::new(parts)?;
        let upload = Arc::clone(&body.upload);
        let result = self.exchange(head, body, lengths, directory).await;
        let spool = upload.close().await;
        self.select(head, result, spool)
    }

    fn select(
        &mut self,
        head: &Request,
        result: Result<StreamedResponse, HttpError>,
        spool: Option<AssetIoError>,
    ) -> Result<StreamedResponse, HttpError> {
        let spool = spool.map(|failure| self.asset_error(failure));
        match (result, spool) {
            (Err(error), Some(_))
                if super::PolicyViolation::from_error(&error, head, self.sent_secrets())
                    .is_some() =>
            {
                Err(error)
            }
            (_, Some(spool)) => Err(spool),
            (result, None) => result,
        }
    }

    async fn exchange(
        &mut self,
        head: &mut Request,
        body: StreamBody,
        lengths: RequestLengths,
        directory: &AssetDirectory,
    ) -> Result<StreamedResponse, HttpError> {
        let (prepared, grant, index) = self.authorize_request(head, Some(lengths)).await?;
        let mut spool = directory
            .allocate()
            .await
            .map_err(|error| self.asset_error(error))?;
        let remaining = self.remaining()?;
        let client = self.pinned_client(&prepared, remaining)?;
        let response = timeout(
            remaining,
            client
                .request(prepared.method.clone(), prepared.url)
                .headers(prepared.headers)
                .header(reqwest::header::CONTENT_LENGTH, lengths.total)
                .body(reqwest::Body::wrap(body))
                .send(),
        )
        .await
        .map_err(|_elapsed| http_error(ErrorCode::Timeout, "HTTP request timed out"))?
        .map_err(map_reqwest_error)?;
        let Head {
            status,
            headers,
            bytes: mut response_bytes,
            mut body,
        } = self.accept_head(
            &prepared.method,
            response,
            &grant,
            index,
            super::ResponseMetadata::Ordinary,
        )?;
        let overlap = self.sent_secrets().overlap();
        let mut window = Vec::with_capacity(CHUNK_BYTES + overlap);
        while let Some(chunk) = body.next().await? {
            response_bytes = response_bytes
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| http_error(ErrorCode::ResponseTooLarge, "response size overflow"))?;
            self.evidence[index].response_bytes += chunk.len() as u64;
            if response_bytes > grant.max_response_bytes {
                return Err(super::byte_limit_error(
                    super::ByteLimitKey::MaxResponseBytes,
                    grant.max_response_bytes,
                    response_bytes,
                    "response exceeds the authorized byte limit",
                ));
            }
            for bytes in chunk.chunks(CHUNK_BYTES) {
                let clean = self
                    .sent_secrets()
                    .scan_stream_chunk(&mut window, bytes, overlap)
                    .ok_or_else(echoed)?;
                window.drain(..clean);
                spool = spool
                    .write(bytes.to_vec())
                    .await
                    .map_err(|error| self.asset_error(error))?;
            }
        }
        self.evidence[index].status = Some(status);
        let (file, usage) = spool
            .finish_with_usage(self.usage_format)
            .await
            .map_err(|error| self.asset_error(error))?;
        self.evidence[index].usage = usage;
        Ok(StreamedResponse {
            status,
            headers,
            body: file,
        })
    }
}

pub(crate) fn echoed() -> HttpError {
    http_error(
        ErrorCode::Denied,
        "credentialed response echoed the credential",
    )
}

#[derive(Default)]
struct Pending {
    chunk: Bytes,
    ended: bool,
}

impl Read for Pending {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.fill_buf()?.len().min(buffer.len());
        buffer[..count].copy_from_slice(&self.chunk[..count]);
        self.consume(count);
        Ok(count)
    }
}

impl BufRead for Pending {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.chunk.is_empty() && !self.ended {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(&self.chunk)
    }

    fn consume(&mut self, amount: usize) {
        self.chunk.advance(amount);
    }
}

enum Decoder {
    Gzip(GzDecoder<Pending>),
    Deflate(ZlibDecoder<Pending>),
}

impl Decoder {
    fn read(&mut self, decoded: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Gzip(decoder) => decoder.read(decoded),
            Self::Deflate(decoder) => decoder.read(decoded),
        }
    }

    fn pending(&mut self) -> &mut Pending {
        match self {
            Self::Gzip(decoder) => decoder.get_mut(),
            Self::Deflate(decoder) => decoder.get_mut(),
        }
    }
}

pub(crate) struct Head {
    pub(crate) status: u16,
    pub(crate) headers: Vec<Header>,
    pub(crate) bytes: u64,
    pub(crate) body: ResponseBody,
}

pub(crate) struct ResponseBody {
    response: reqwest::Response,
    decoder: Option<Decoder>,
    deadline: Instant,
}

impl ResponseBody {
    pub(crate) async fn next(&mut self) -> Result<Option<Bytes>, HttpError> {
        let Some(decoder) = &mut self.decoder else {
            return next_chunk(&mut self.response, self.deadline).await;
        };
        let mut decoded = vec![0; CHUNK_BYTES];
        loop {
            match decoder.read(&mut decoded) {
                Ok(0) => {
                    let pending = decoder.pending();
                    let mut trailing = pending.chunk.len();
                    let mut ended = pending.ended;
                    // HTTP/2 servers commonly close the stream with an empty DATA frame.
                    while trailing == 0 && !ended {
                        match next_chunk(&mut self.response, self.deadline).await? {
                            Some(chunk) => trailing = chunk.len(),
                            None => ended = true,
                        }
                    }
                    if trailing > 0 {
                        return Err(http_error(
                            ErrorCode::Protocol,
                            "response carries bytes after its encoded body",
                        ));
                    }
                    return Ok(None);
                }
                Ok(count) => {
                    decoded.truncate(count);
                    return Ok(Some(decoded.into()));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    match next_chunk(&mut self.response, self.deadline).await? {
                        Some(chunk) => decoder.pending().chunk = chunk,
                        None => decoder.pending().ended = true,
                    }
                }
                Err(_error) => {
                    return Err(http_error(
                        ErrorCode::Protocol,
                        "encoded response body is corrupt",
                    ));
                }
            }
        }
    }
}

async fn next_chunk(
    response: &mut reqwest::Response,
    deadline: Instant,
) -> Result<Option<Bytes>, HttpError> {
    timeout_at(deadline, response.chunk())
        .await
        .map_err(|_elapsed| http_error(ErrorCode::Timeout, "response body timed out"))?
        .map_err(map_reqwest_error)
}

impl BufferedHttpClient {
    pub(crate) fn accept_head(
        &mut self,
        method: &Method,
        response: reqwest::Response,
        grant: &HttpConstraints,
        index: usize,
        metadata: super::ResponseMetadata,
    ) -> Result<Head, HttpError> {
        if response.status() == StatusCode::UNAUTHORIZED
            && let Some(super::BearerIssuer::Control {
                exchange: Some(exchange),
                ..
            }) = self
                .credential
                .as_ref()
                .and_then(|credential| credential.assertion.as_ref())
                .map(|assertion| &assertion.issuer)
        {
            exchange.unauthorized();
        }
        let mut codings = response
            .headers()
            .get_all(reqwest::header::CONTENT_ENCODING)
            .iter();
        let bodyless = *method == Method::HEAD
            || response.status() == StatusCode::NO_CONTENT
            || response.status() == StatusCode::NOT_MODIFIED
            || response.content_length() == Some(0);
        let decoder = match (
            codings.next().map(reqwest::header::HeaderValue::as_bytes),
            codings.next(),
        ) {
            (None, _) => None,
            (Some(_), _) if bodyless => None,
            (Some(coding), None) if coding.eq_ignore_ascii_case(b"identity") => None,
            (Some(coding), None)
                if coding.eq_ignore_ascii_case(b"gzip")
                    || coding.eq_ignore_ascii_case(b"x-gzip") =>
            {
                Some(Decoder::Gzip(GzDecoder::new(Pending::default())))
            }
            (Some(coding), None) if coding.eq_ignore_ascii_case(b"deflate") => {
                Some(Decoder::Deflate(ZlibDecoder::new(Pending::default())))
            }
            // A body the host does not decode would reach the credential echo scan still encoded.
            (Some(_), _) => {
                return Err(http_error(
                    ErrorCode::Protocol,
                    "response content encoding is not one the host decodes",
                ));
            }
        };
        let status = response.status().as_u16();
        self.evidence[index].status = Some(status);
        let response_bytes = super::response_head_bytes(
            response.headers(),
            &self.ceilings,
            grant.max_response_bytes,
        )?;
        if self
            .credential
            .as_ref()
            .is_some_and(super::BoundCredential::pushes_egress)
            && let Some(value) = response.headers().get(super::EGRESS_RETURN_HEADER)
        {
            self.egress_returns.push(super::EgressReturnCapture {
                call: index,
                value: dekopon_core::SecretBytes::new(value.as_bytes().to_vec()),
            });
        }
        let mut headers = Vec::with_capacity(response.headers().len());
        for (name, value) in response.headers() {
            if !is_forbidden_response_header(name)
                && (decoder.is_none()
                    || (name != reqwest::header::CONTENT_ENCODING
                        && name != reqwest::header::CONTENT_LENGTH))
            {
                headers.push(Header {
                    name: name.as_str().to_owned(),
                    value: value.as_bytes().to_vec(),
                });
            }
        }
        let charged_bytes = match metadata {
            super::ResponseMetadata::Ordinary => {
                super::signed_download::redact_api_locations(&mut headers);
                let returned_bytes = super::returned_head_bytes(&headers);
                if returned_bytes > grant.max_response_bytes {
                    return Err(super::byte_limit_error(
                        super::ByteLimitKey::MaxResponseBytes,
                        grant.max_response_bytes,
                        returned_bytes,
                        "redacted headers exceed the authorized byte limit",
                    ));
                }
                if returned_bytes > self.ceilings.max_header_bytes as u64 {
                    return Err(http_error(
                        ErrorCode::ResponseTooLarge,
                        "redacted headers exceed the authorized byte limit",
                    ));
                }
                response_bytes.max(returned_bytes)
            }
            super::ResponseMetadata::SignedDownload => response_bytes,
        };
        let head = Response {
            status,
            headers,
            body: vec![],
        };
        if self.sent_secrets().echoed_by(&head) {
            return Err(echoed());
        }
        self.evidence[index].response_bytes = response_bytes;
        self.evidence[index].upstream_request_id = match metadata {
            super::ResponseMetadata::SignedDownload => None,
            super::ResponseMetadata::Ordinary => response
                .headers()
                .get("x-github-request-id")
                .and_then(|value| {
                    let bytes = value.as_bytes();
                    (1..=64)
                        .contains(&bytes.len())
                        .then_some(bytes)
                        .filter(|bytes| bytes.iter().all(|byte| (0x21..=0x7e).contains(byte)))
                        .and_then(|bytes| std::str::from_utf8(bytes).ok())
                        .map(str::to_owned)
                }),
        };
        self.evidence[index].vm_session = match metadata {
            super::ResponseMetadata::SignedDownload => None,
            super::ResponseMetadata::Ordinary => response
                .headers()
                .get(dekopon_core::VM_SESSION_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(dekopon_core::VmSession::parse),
        };
        Ok(Head {
            status,
            headers: head.headers,
            bytes: charged_bytes,
            body: ResponseBody {
                response,
                decoder,
                deadline: self.deadline,
            },
        })
    }

    pub(super) fn asset_error(&mut self, error: AssetIoError) -> HttpError {
        use dekopon_core::SpanOutcome;
        let internal = |message: &str| http_error(ErrorCode::Internal, message);
        let (outcome, failure) = match error {
            AssetIoError::OverBudget => {
                self.asset_over_budget = true;
                (
                    SpanOutcome::OverLimit,
                    internal("over-budget: broker asset disk capacity exhausted"),
                )
            }
            AssetIoError::TooManySpools { .. } => {
                (SpanOutcome::OverLimit, internal(&error.to_string()))
            }
            AssetIoError::Io { kind } => {
                dekopon_core::error_event!(event: "http_spool_failed", class: kind);
                (
                    SpanOutcome::Failed,
                    internal("broker asset spool I/O failed"),
                )
            }
            AssetIoError::Worker => (
                SpanOutcome::Failed,
                internal("broker asset spool worker failed"),
            ),
        };
        self.spool_failure = Some(outcome);
        failure
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_limit_matches_the_shared_contract() {
        assert_eq!(CHUNK_BYTES, dekopon_core::asset::MAX_ASSET_CHUNK_BYTES);
    }

    use crate::{BoundCredential, HttpHostCeilings};
    use dekopon_capability::HttpConstraints;
    use dekopon_core::Redacted;
    use dekopon_test_support::{LoopbackServer, content_length};
    use flate2::{
        Compression,
        write::{GzEncoder, ZlibEncoder},
    };
    use std::{io::Write as _, time::Duration};

    fn test_head() -> Request {
        Request {
            method: "POST".to_owned(),
            uri: "https://fixture.example.test/".to_owned(),
            headers: vec![],
            body: vec![],
        }
    }

    fn client(
        authority: &str,
        maximum: u64,
        credential: Option<BoundCredential>,
    ) -> BufferedHttpClient {
        BufferedHttpClient::authorized_with_credential(
            HttpConstraints {
                allowed_hosts: vec![authority.to_owned()],
                allowed_methods: vec!["POST".to_owned(), "HEAD".to_owned()],
                max_requests: 1,
                max_request_bytes: crate::encoded_request_bytes(
                    "POST",
                    &format!("http://{authority}/"),
                    0,
                    2,
                )
                .unwrap(),
                max_response_bytes: maximum,
                allow_plaintext_loopback: true,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            },
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .unwrap()
    }

    fn request(server: &LoopbackServer, body: Vec<Part>) -> StreamedRequest {
        StreamedRequest {
            method: "POST".to_owned(),
            uri: server.url(),
            headers: vec![],
            body,
        }
    }

    #[tokio::test]
    async fn exact_length_streaming_encodes_assets_without_charging_them_as_literals() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("input");
        let input = vec![b'x'; CHUNK_BYTES + 7];
        std::fs::write(&path, &input).unwrap();
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let mut client = client(server.authority(), 1024, None);
        let file = FilePart {
            file: AssetReader::input(File::open(path).unwrap(), Default::default()),
            stored: Representation::Identity,
            wire: Representation::Base64,
            decoded_bytes: input.len() as u64,
            id: Some(1),
            content_type: "text/plain".to_owned(),
        };
        let response = client
            .stream(
                request(
                    &server,
                    vec![
                        Part::Literal(b"[".to_vec()),
                        Part::Asset(file),
                        Part::Literal(b"]".to_vec()),
                    ],
                ),
                &AssetDirectory::new(root.path().to_owned(), 2),
            )
            .await
            .unwrap();
        assert_eq!(
            read_decoded(response.body.file(), Representation::Identity, 0, 2).unwrap(),
            b"ok"
        );
        let wire = server.request();
        let start = wire
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .unwrap()
            + 4;
        let expected = format!("[{}]", base64::STANDARD.encode(&input));
        assert_eq!(&wire[start..], expected.as_bytes());
        assert_eq!(content_length(&wire[..start]), expected.len());
        assert!(!String::from_utf8_lossy(&wire[..start]).contains("transfer-encoding"));
        assert_eq!(
            client.into_evidence()[0].request_bytes,
            expected.len() as u64
        );
        assert!(server.recorded().is_empty());
        server.join();
    }

    #[tokio::test]
    async fn literal_limit_accepts_the_edge_and_refuses_one_more_without_dispatch() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 1);
        let server = LoopbackServer::once(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
        let mut too_large = client(server.authority(), 1024, None);
        assert_eq!(
            too_large
                .stream(
                    request(&server, vec![Part::Literal(b"123".to_vec())]),
                    &directory
                )
                .await
                .err()
                .unwrap()
                .code,
            ErrorCode::RequestTooLarge
        );
        let mut exact = client(server.authority(), 1024, None);
        exact
            .stream(
                request(&server, vec![Part::Literal(b"12".to_vec())]),
                &directory,
            )
            .await
            .unwrap();
        assert!(server.request_text().ends_with("12"));
        assert!(server.recorded().is_empty());
        server.join();
    }

    #[tokio::test]
    async fn streamed_headers_accept_the_grant_edge_and_refuse_one_more_without_dispatch() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 1);
        let server = LoopbackServer::once(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
        let request = |value: &[u8]| StreamedRequest {
            headers: vec![Header {
                name: "x-note".to_owned(),
                value: value.to_vec(),
            }],
            ..request(&server, vec![Part::Literal(b"12".to_vec())])
        };
        let client = || {
            let mut client = client(server.authority(), 1024, None);
            client.grant.as_mut().unwrap().max_request_bytes += ("x-note".len() + 1 + 4) as u64;
            client
        };
        assert_eq!(
            client()
                .stream(request(b"aa"), &directory)
                .await
                .err()
                .unwrap()
                .code,
            ErrorCode::RequestTooLarge
        );
        client().stream(request(b"a"), &directory).await.unwrap();
        let wire = server.request_text();
        assert!(wire.contains("x-note: a\r\n"));
        assert!(wire.ends_with("12"));
        assert!(server.recorded().is_empty());
        server.join();
    }

    #[tokio::test]
    async fn asset_limit_accepts_the_decoded_edge_and_refuses_one_more_without_dispatch() {
        use dekopon_core::asset::{MAX_DECODED_ASSET_BYTES, MAX_DECODED_INVOCATION_BYTES};
        let root = tempfile::tempdir().unwrap();
        let input = tempfile::NamedTempFile::new().unwrap();
        input
            .as_file()
            .set_len(MAX_DECODED_ASSET_BYTES as u64)
            .unwrap();
        for wire in [Representation::Identity, Representation::Base64] {
            let part = |bytes| {
                Part::Asset(FilePart {
                    file: AssetReader::input(File::open(input.path()).unwrap(), Default::default()),
                    stored: Representation::Identity,
                    wire,
                    decoded_bytes: bytes,
                    id: Some(1),
                    content_type: "application/octet-stream".to_owned(),
                })
            };
            let body = || {
                (0..5)
                    .map(|_| part(MAX_DECODED_ASSET_BYTES as u64))
                    .collect::<Vec<_>>()
            };
            let directory = AssetDirectory::new(root.path().to_owned(), 1);
            let server =
                LoopbackServer::once(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
            let mut too_large = client(server.authority(), 1024, None);
            let mut oversized = body();
            oversized.push(part(1));
            assert_eq!(
                too_large
                    .stream(request(&server, oversized), &directory)
                    .await
                    .err()
                    .unwrap()
                    .code,
                ErrorCode::RequestTooLarge
            );
            let mut exact = client(server.authority(), 1024, None);
            exact
                .stream(request(&server, body()), &directory)
                .await
                .unwrap();
            let received = server.request();
            let start = received
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
                .unwrap()
                + 4;
            let expected = match wire {
                Representation::Identity => MAX_DECODED_INVOCATION_BYTES,
                Representation::Base64 => {
                    5 * base64::encoded_len(MAX_DECODED_ASSET_BYTES as u64).unwrap() as usize
                }
            };
            assert_eq!(content_length(&received[..start]), expected);
            assert_eq!(received.len() - start, expected);
            assert!(server.recorded().is_empty());
            server.join();
        }
    }

    #[tokio::test]
    async fn visible_header_names_and_values_are_scanned_with_clean_bodies_but_dropped_headers_are_not()
     {
        let secret = "secret-with-sixteen-bytes";
        for (header, denied) in [
            (format!("{secret}: harmless"), true),
            (format!("X-Echo: {secret}"), true),
            (format!("Set-Cookie: {secret}"), false),
        ] {
            let root = tempfile::tempdir().unwrap();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n{header}\r\n\r\nok"
            );
            let server = LoopbackServer::once(response.as_bytes());
            let credential = BoundCredential::bearer(
                "Bearer",
                Redacted::new(secret.to_owned()),
                vec![server.authority().to_owned()],
            )
            .unwrap();
            let mut client = client(server.authority(), 1024, Some(credential));
            let result = client
                .stream(
                    request(&server, vec![]),
                    &AssetDirectory::new(root.path().to_owned(), 1024),
                )
                .await;
            if denied {
                assert_eq!(result.err().unwrap().code, ErrorCode::Denied);
                assert!(client.policy_violation().is_some());
            } else {
                let response = result.unwrap();
                assert!(
                    !response
                        .headers
                        .iter()
                        .any(|header| header.name == "set-cookie")
                );
            }
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
            server.join();
        }
    }

    #[test]
    fn credential_echo_is_detected_at_every_deterministic_scanner_split() {
        let secret = "secret-with-sixteen-bytes";
        let credential = BoundCredential::bearer(
            "Bearer",
            Redacted::new(secret.to_owned()),
            vec!["example.test".to_owned()],
        )
        .unwrap();
        let sent = crate::SentSecrets {
            credential: Some(&credential),
            earlier: &[],
        };
        for split in 1..secret.len() {
            let mut window = Vec::new();
            assert!(
                sent.scan_stream_chunk(&mut window, &secret.as_bytes()[..split], secret.len() - 1)
                    .is_some()
            );
            assert!(
                sent.scan_stream_chunk(&mut window, &secret.as_bytes()[split..], secret.len() - 1)
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn encoded_responses_and_exhausted_spool_budgets_fail_without_leaving_files() {
        for encoding in [false, true] {
            let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
            let root = tempfile::tempdir().unwrap();
            let response = if encoding {
                b"HTTP/1.1 200 OK\r\nContent-Encoding: br\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".as_slice()
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".as_slice()
            };
            let server = LoopbackServer::once(response);
            let mut client = client(server.authority(), 1024, None);
            let error = client
                .stream(
                    request(&server, vec![]),
                    &AssetDirectory::new(root.path().to_owned(), 1),
                )
                .await
                .err()
                .unwrap();
            assert_eq!(
                error.code,
                if encoding {
                    ErrorCode::Protocol
                } else {
                    ErrorCode::Internal
                }
            );
            spans.assert_outcome(
                "http.request",
                if encoding { "failed" } else { "over_limit" },
            );
            assert_eq!(client.asset_over_budget(), !encoding);
            assert_eq!(client.asset_spool_failed(), !encoding);
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
            server.join();
        }
    }

    #[tokio::test]
    async fn a_failed_upload_read_blames_the_spool() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("input");
        std::fs::write(&path, b"ab").unwrap();
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let mut client = client(server.authority(), 1024, None);
        let file = FilePart {
            file: AssetReader::input(File::open(path).unwrap(), Default::default()),
            stored: Representation::Identity,
            wire: Representation::Identity,
            decoded_bytes: 4,
            id: Some(1),
            content_type: "text/plain".to_owned(),
        };
        let error = client
            .stream(
                request(&server, vec![Part::Asset(file)]),
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Internal);
        assert!(client.asset_spool_failed());
        assert!(!client.asset_over_budget());
        server.join();
    }

    struct H2Server {
        listener: tokio::net::TcpListener,
        acceptor: tokio_rustls::TlsAcceptor,
    }

    impl H2Server {
        async fn accept(
            self,
        ) -> (
            http::Request<h2::RecvStream>,
            h2::server::SendResponse<Bytes>,
        ) {
            let (stream, _) = self.listener.accept().await.unwrap();
            let tls = self.acceptor.accept(stream).await.unwrap();
            let mut connection = h2::server::handshake(tls).await.unwrap();
            let accepted = connection.accept().await.unwrap().unwrap();
            tokio::spawn(async move { while let Some(Ok(_)) = connection.accept().await {} });
            accepted
        }
    }

    struct H2Fixture {
        server: H2Server,
        client: BufferedHttpClient,
        uri: String,
    }

    async fn h2_fixture(max_request_bytes: u64) -> H2Fixture {
        let certified =
            rcgen::generate_simple_self_signed(vec!["fixture.example.test".to_owned()]).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![certified.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der())
                    .into(),
            )
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let authority = format!("fixture.example.test:{}", address.port());
        let pin =
            crate::LoopbackHttpsPin::new(&authority, address, certified.cert.pem().into_bytes())
                .unwrap();
        let client = BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: vec![authority.clone()],
                allowed_methods: vec!["POST".to_owned()],
                max_requests: 1,
                max_request_bytes,
                max_response_bytes: 1024,
                allow_plaintext_loopback: false,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            },
            HttpHostCeilings {
                loopback_https_pin: Some(pin),
                ..HttpHostCeilings::default()
            },
            Duration::from_secs(5),
        )
        .unwrap();
        H2Fixture {
            server: H2Server { listener, acceptor },
            client,
            uri: format!("https://{authority}/"),
        }
    }

    fn input_part(root: &std::path::Path, stored: &[u8], decoded_bytes: u64) -> FilePart {
        let path = root.join("input");
        std::fs::write(&path, stored).unwrap();
        FilePart {
            file: AssetReader::input(File::open(path).unwrap(), Default::default()),
            stored: Representation::Identity,
            wire: Representation::Identity,
            decoded_bytes,
            id: Some(1),
            content_type: "text/plain".to_owned(),
        }
    }

    #[tokio::test]
    async fn a_failed_upload_read_over_http2_blames_the_spool() {
        let H2Fixture {
            server,
            mut client,
            uri,
        } = h2_fixture(1024).await;
        let server = tokio::spawn(async move {
            let (request, _respond) = server.accept().await;
            let mut body = request.into_body();
            while let Some(Ok(_)) = body.data().await {}
        });
        let root = tempfile::tempdir().unwrap();
        let error = client
            .stream(
                StreamedRequest {
                    method: "POST".to_owned(),
                    uri,
                    headers: vec![],
                    body: vec![Part::Asset(input_part(root.path(), b"ab", 4))],
                },
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Internal);
        assert!(client.asset_spool_failed());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn no_asset_read_begins_after_the_exchange_completes_though_flow_control_reopens() {
        let window = vec![b'x'; 100_000];
        let H2Fixture {
            server,
            mut client,
            uri,
        } = h2_fixture(1 << 20).await;
        let (release, released) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (request, mut respond) = server.accept().await;
            let mut response = respond
                .send_response(
                    http::Response::builder()
                        .header("content-encoding", "br")
                        .body(())
                        .unwrap(),
                    false,
                )
                .unwrap();
            released.await.unwrap();
            response.send_data(Bytes::new(), true).unwrap();
            let mut body = request.into_body();
            let mut received = Vec::new();
            while let Some(Ok(chunk)) = body.data().await {
                body.flow_control().release_capacity(chunk.len()).unwrap();
                received.extend_from_slice(&chunk);
            }
            received
        });
        let root = tempfile::tempdir().unwrap();
        let error = client
            .stream(
                StreamedRequest {
                    method: "POST".to_owned(),
                    uri,
                    headers: vec![],
                    body: vec![
                        Part::Literal(window.clone()),
                        Part::Literal(b"y".to_vec()),
                        Part::Asset(input_part(root.path(), b"abcd", 4)),
                    ],
                },
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Protocol);
        release.send(()).unwrap();
        assert_eq!(server.await.unwrap(), [window, b"y".to_vec()].concat());
        assert!(!client.asset_spool_failed());
        assert!(!client.asset_over_budget());
        assert_eq!(client.policy_violation(), None);
    }

    #[test]
    fn a_read_admitted_before_the_exchange_completes_lands_its_failure_in_the_outcome() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let (mut body, _) = StreamBody::new(vec![
                Part::Literal(b"[".to_vec()),
                Part::Asset(input_part(root.path(), b"ab", 4)),
            ])
            .unwrap();
            let upload = Arc::clone(&body.upload);
            let (started, running) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let gate = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            running.await.unwrap();
            std::future::poll_fn(|cx| {
                assert!(matches!(
                    Pin::new(&mut body).poll_frame(cx),
                    Poll::Ready(Some(Ok(_)))
                ));
                assert!(Pin::new(&mut body).poll_frame(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let closing = tokio::spawn({
                let upload = Arc::clone(&upload);
                async move { upload.close().await }
            });
            tokio::task::yield_now().await;
            assert!(!closing.is_finished());
            assert!(matches!(*upload.0.borrow(), UploadState::Draining));
            release.send(()).unwrap();
            gate.await.unwrap();
            assert!(matches!(
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await,
                Some(Err(AssetIoError::Io {
                    kind: io::ErrorKind::UnexpectedEof
                }))
            ));
            let mut client = client("fixture.example.test:1", 1024, None);
            let head = test_head();
            let selected = client.select(
                &head,
                Err(http_error(ErrorCode::Protocol, "caught by the guest")),
                closing.await.unwrap(),
            );
            client.record_request(&tracing::Span::none(), usize::MAX, &head, &selected);
            assert_eq!(
                selected.err().map(|error| error.code),
                Some(ErrorCode::Internal)
            );
            assert!(client.asset_spool_failed());
            assert!(!client.asset_over_budget());
            assert_eq!(client.policy_violation(), None);
        });
    }

    #[tokio::test]
    async fn a_late_upload_read_failure_keeps_the_response_url_out_of_the_log() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let capture = dekopon_test_support::CaptureLayer::workspace();
        let console = tempfile::NamedTempFile::new().unwrap();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(dekopon_telemetry::ConsoleFormat::Json.layer(
                    &dekopon_telemetry::ConsoleFilter::Directive("info".to_owned()),
                    tracing_subscriber::fmt::writer::BoxMakeWriter::new(console.reopen().unwrap()),
                ))
                .with(capture.clone()),
        );
        let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        let mut client = client(server.authority(), 1024, None);
        client.grant.as_mut().unwrap().max_request_bytes = 1024;
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 1024);
        let (body, lengths) = StreamBody::new(vec![]).unwrap();
        let upload = Arc::clone(&body.upload);
        let reading = upload.start().unwrap();
        let mut head = Request {
            method: "POST".to_owned(),
            uri: format!("{}/private-path?key=private-value", server.url()),
            headers: vec![],
            body: vec![],
        };
        let span = client.open_request_span(&head);
        let response = client
            .exchange(&mut head, body, lengths, &directory)
            .instrument(span.clone())
            .await
            .expect("the response completes while the upload read is pending");
        server.join();
        assert_eq!(client.evidence[0].status, Some(200));
        let file = tempfile::tempfile().unwrap();
        let error = reading
            .finish(read_decoded(&file, Representation::Identity, 0, 1))
            .unwrap_err();
        assert!(matches!(
            error,
            AssetIoError::Io {
                kind: io::ErrorKind::UnexpectedEof
            }
        ));
        let spool = upload.close().await;
        let result = span.in_scope(|| client.select(&head, Ok(response), spool));
        client.record_request(&span, 0, &head, &result);
        assert_eq!(result.err().unwrap().code, ErrorCode::Internal);
        assert!(
            capture
                .spans_text()
                .contains("private-path?key=private-value")
        );
        let log = std::fs::read_to_string(console.path()).unwrap();
        assert!(log.contains("http.spool.failed"));
        assert!(log.contains("accounting.http.request"));
        assert!(!log.contains("private-value"));
        assert!(!log.contains("private-path"));
    }

    #[tokio::test]
    async fn an_upload_failure_before_or_after_a_response_denial_keeps_the_denial_and_the_spool_flag()
     {
        let limit = crate::byte_limit_error(
            crate::ByteLimitKey::MaxResponseBytes,
            8,
            9,
            "response exceeds the authorized byte limit",
        );
        let head = test_head();
        let denials = [
            (
                limit.clone(),
                crate::PolicyViolation::ByteLimit(limit.byte_limit),
            ),
            (
                echoed(),
                crate::PolicyViolation::Denied(Box::new(crate::RequestDenial::new(
                    &head,
                    crate::DenialCause::Host(echoed().message),
                    crate::SentSecrets {
                        credential: None,
                        earlier: &[],
                    },
                ))),
            ),
        ];
        for failure_first in [true, false] {
            for kind in [io::ErrorKind::StorageFull, io::ErrorKind::UnexpectedEof] {
                for (denial, violation) in denials.clone() {
                    let mut client = client("fixture.example.test:1", 1024, None);
                    let upload = Arc::new(Upload::default());
                    let reading = upload.start().unwrap();
                    let spool = if failure_first {
                        let _failed = reading.finish::<()>(Err(kind.into()));
                        upload.close().await
                    } else {
                        let closing = tokio::spawn({
                            let upload = Arc::clone(&upload);
                            async move { upload.close().await }
                        });
                        tokio::task::yield_now().await;
                        assert!(!closing.is_finished());
                        let _failed = reading.finish::<()>(Err(kind.into()));
                        closing.await.unwrap()
                    };
                    let selected = client.select(&head, Err(denial.clone()), spool);
                    client.record_request(&tracing::Span::none(), usize::MAX, &head, &selected);
                    assert_eq!(selected.err(), Some(denial));
                    assert_eq!(client.policy_violation(), Some(&violation));
                    assert!(client.asset_spool_failed());
                    assert_eq!(
                        client.asset_over_budget(),
                        kind == io::ErrorKind::StorageFull
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn closing_and_read_admission_leave_no_window_for_another_read() {
        let open = Arc::new(Upload::default());
        assert!(open.close().await.is_none());
        assert!(open.start().is_none());

        let draining = Arc::new(Upload::default());
        let reading = draining.start().unwrap();
        let closing = tokio::spawn({
            let upload = Arc::clone(&draining);
            async move { upload.close().await }
        });
        tokio::task::yield_now().await;
        assert!(draining.start().is_none());
        reading.finish(Ok(())).unwrap();
        assert!(draining.start().is_none());
        assert!(closing.await.unwrap().is_none());

        let failed = Arc::new(Upload::default());
        let _failed = failed
            .start()
            .unwrap()
            .finish::<()>(Err(io::ErrorKind::UnexpectedEof.into()));
        assert!(failed.start().is_none());
        assert!(matches!(
            failed.close().await,
            Some(AssetIoError::Io {
                kind: io::ErrorKind::UnexpectedEof
            })
        ));

        let abandoned = Arc::new(Upload::default());
        drop(abandoned.start().unwrap());
        assert!(matches!(
            abandoned.close().await,
            Some(AssetIoError::Worker)
        ));
    }

    #[tokio::test]
    async fn a_read_failing_before_the_response_head_lands_in_the_outcome_over_http2() {
        let window = vec![b'x'; 100_000];
        let H2Fixture {
            server,
            mut client,
            uri,
        } = h2_fixture(1 << 20).await;
        let server = tokio::spawn(async move {
            let (request, mut respond) = server.accept().await;
            let mut body = request.into_body();
            while let Some(Ok(chunk)) = body.data().await {
                body.flow_control().release_capacity(chunk.len()).unwrap();
            }
            let _late = respond.send_response(
                http::Response::builder()
                    .header("content-encoding", "br")
                    .body(())
                    .unwrap(),
                true,
            );
        });
        let root = tempfile::tempdir().unwrap();
        let error = client
            .stream(
                StreamedRequest {
                    method: "POST".to_owned(),
                    uri,
                    headers: vec![],
                    body: vec![
                        Part::Literal(window.clone()),
                        Part::Asset(input_part(root.path(), b"ab", 4)),
                    ],
                },
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        server.await.unwrap();
        assert_eq!(error.code, ErrorCode::Internal);
        assert!(client.asset_spool_failed());
        assert!(!client.asset_over_budget());
    }

    #[tokio::test]
    async fn an_earlier_spool_failure_does_not_blame_a_later_stream_transport_failure() {
        let root = tempfile::tempdir().unwrap();
        let server = LoopbackServer::once(b"");
        let mut client = client(server.authority(), 1024, None);
        let _caught = client.asset_error(AssetIoError::TooManySpools { maximum: 1 });
        assert!(client.asset_spool_failed());
        let error = client
            .stream(
                request(&server, vec![]),
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        assert_ne!(error.code, ErrorCode::Internal);
        assert!(!client.asset_spool_failed());
        server.join();
    }

    #[tokio::test]
    async fn a_transport_failure_leaves_the_spool_unblamed() {
        let root = tempfile::tempdir().unwrap();
        let server = LoopbackServer::once(b"");
        let mut client = client(server.authority(), 1024, None);
        let error = client
            .stream(
                request(&server, vec![]),
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await
            .err()
            .unwrap();
        assert_ne!(error.code, ErrorCode::Internal);
        assert!(!client.asset_spool_failed());
        assert!(!client.asset_over_budget());
        server.join();
    }

    #[test]
    fn cancelled_http_body_reads_hold_the_file_and_join_the_terminal_drain() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let directory = AssetDirectory::new(root.path().to_owned(), 4);
            let output = directory
                .allocate()
                .await
                .unwrap()
                .write(b"four".to_vec())
                .await
                .unwrap()
                .finish()
                .await
                .unwrap();
            let spare = directory.allocate().await.unwrap();
            let part = FilePart {
                file: AssetReader::output(std::sync::Arc::new(output)),
                stored: Representation::Identity,
                wire: Representation::Identity,
                decoded_bytes: 4,
                id: None,
                content_type: "text/plain".to_owned(),
            };
            use tracing_subscriber::layer::SubscriberExt as _;
            let capture = dekopon_test_support::CaptureLayer::workspace();
            let _guard = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(capture.clone()),
            );
            let (mut body, _) = StreamBody::new(vec![Part::Asset(part)]).unwrap();
            let (started, running) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let gate = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
            });
            running.await.unwrap();
            std::future::poll_fn(|cx| {
                assert!(Pin::new(&mut body).poll_frame(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(body);
            assert!(matches!(
                spare.write(vec![0]).await,
                Err(AssetIoError::OverBudget)
            ));
            assert!(
                directory
                    .drain(std::time::Duration::from_millis(25))
                    .await
                    .is_err()
            );
            release.send(()).unwrap();
            gate.await.unwrap();
            directory
                .drain(std::time::Duration::from_secs(1))
                .await
                .unwrap();
            let events = capture.events_where("dekopon_http_host", &[]);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].field("outcome"), Some("partial"));
            assert_eq!(events[0].field("asset.decoded_bytes"), Some("0"));
            assert_eq!(events[0].field("asset.wire_bytes"), Some("0"));
            assert_eq!(events[0].field("asset.sha256"), None);
            directory
                .allocate()
                .await
                .unwrap()
                .write(vec![0; 4])
                .await
                .unwrap();
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        });
    }

    #[test]
    fn decoded_reads_are_bounded_and_short_positional_reads_abort() {
        let file = tempfile::tempfile().unwrap();
        file.set_len(CHUNK_BYTES as u64).unwrap();
        assert_eq!(
            read_decoded(&file, Representation::Identity, 0, CHUNK_BYTES)
                .unwrap()
                .len(),
            CHUNK_BYTES
        );
        assert_eq!(
            read_decoded(&file, Representation::Identity, 0, CHUNK_BYTES + 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            read_decoded(&file, Representation::Identity, 1, CHUNK_BYTES)
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn wrapped_exact_body_is_not_cloneable_and_reports_its_exact_size() {
        let (body, lengths) = StreamBody::new(vec![Part::Literal(b"abc".to_vec())]).unwrap();
        assert_eq!(body.size_hint().exact(), Some(3));
        assert_eq!(lengths.total, 3);
        assert!(
            reqwest::Client::new()
                .post("http://127.0.0.1/")
                .body(reqwest::Body::wrap(body))
                .build()
                .unwrap()
                .try_clone()
                .is_none()
        );
    }
    #[tokio::test]
    async fn upload_trace_counts_only_returned_frames_and_preserves_the_request_parent() {
        use dekopon_test_support::CaptureLayer;
        use tracing_subscriber::layer::SubscriberExt as _;

        let root = tempfile::tempdir().unwrap();
        for (frames, expected, outcome) in [
            (1, 1, "complete"),
            (10, 10, "complete"),
            (1, 2, "failed"),
            (1, 2, "partial"),
        ] {
            let capture = CaptureLayer::workspace();
            let _guard = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(capture.clone()),
            );
            let available = if outcome == "failed" {
                frames
            } else {
                expected
            };
            let payload = vec![5; RAW_ENCODE_CHUNK * available];
            let encoded = base64::STANDARD.encode(&payload);
            let mut part = input_part(
                root.path(),
                encoded.as_bytes(),
                (RAW_ENCODE_CHUNK * expected) as u64,
            );
            part.stored = Representation::Base64;
            part.wire = Representation::Base64;
            let (mut body, _) = tracing::info_span!("http.request")
                .in_scope(|| StreamBody::new(vec![Part::Asset(part)]).unwrap());
            for _ in 0..frames {
                let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(frame.into_data().unwrap().len(), CHUNK_BYTES);
            }
            if outcome == "failed" {
                assert!(matches!(
                    std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await,
                    Some(Err(AssetIoError::Io {
                        kind: io::ErrorKind::UnexpectedEof
                    }))
                ));
            }
            drop(body);
            let events = capture.events_where("dekopon_http_host", &[]);
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.parent(), Some("http.request"));
            assert_eq!(event.field("message"), Some("http.asset.streamed"));
            assert_eq!(event.field("outcome"), Some(outcome));
            assert_eq!(event.field("asset.id"), Some("1"));
            let decoded = (frames * RAW_ENCODE_CHUNK).to_string();
            let encoded = (frames * CHUNK_BYTES).to_string();
            assert_eq!(event.field("asset.decoded_bytes"), Some(decoded.as_str()));
            assert_eq!(event.field("asset.stored_bytes"), Some(encoded.as_str()));
            assert_eq!(event.field("asset.wire_bytes"), Some(encoded.as_str()));
            assert_eq!(
                event.field("asset.chunk_limit"),
                Some(RAW_ENCODE_CHUNK.to_string().as_str())
            );
            for field in ["asset.read_us", "asset.encode_us"] {
                event.field(field).unwrap().parse::<u64>().unwrap();
            }
            if outcome == "failed" {
                assert_eq!(event.field("error.kind"), Some("UnexpectedEof"));
                assert_eq!(event.field("error.offset"), Some(decoded.as_str()));
            }
            let digest = (outcome == "complete").then(|| {
                Sha256::digest(&payload)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            });
            assert_eq!(event.field("asset.sha256"), digest.as_deref());
            assert_eq!(capture.spans().len(), 1);
        }
    }

    #[tokio::test]
    async fn encoded_chunk_edge_is_one_frame_and_one_more_byte_requires_a_second() {
        for count in [RAW_ENCODE_CHUNK, RAW_ENCODE_CHUNK + 1] {
            let file = tempfile::tempfile().unwrap();
            file.set_len(count as u64).unwrap();
            let part = FilePart {
                file: AssetReader::input(file, Default::default()),
                stored: Representation::Identity,
                wire: Representation::Base64,
                decoded_bytes: count as u64,
                id: Some(1),
                content_type: "application/octet-stream".to_owned(),
            };
            let (mut body, _) = StreamBody::new(vec![Part::Asset(part)]).unwrap();
            let mut frames = 0;
            while let Some(frame) =
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
            {
                let data = frame.unwrap().into_data().unwrap();
                assert!(data.len() <= CHUNK_BYTES);
                frames += 1;
            }
            assert_eq!(frames, if count == RAW_ENCODE_CHUNK { 1 } else { 2 });
            assert_eq!(body.size_hint().exact(), Some(0));
        }
    }
    #[tokio::test]
    async fn streamed_response_accounting_accepts_the_exact_grant_and_refuses_one_byte_over() {
        for maximum in [56, 55] {
            let root = tempfile::tempdir().unwrap();
            let server = LoopbackServer::once(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            );
            let mut client = client(server.authority(), maximum, None);
            let result = client
                .stream(
                    request(&server, vec![]),
                    &AssetDirectory::new(root.path().to_owned(), 2),
                )
                .await;
            if maximum == 56 {
                assert!(result.is_ok());
                assert_eq!(client.into_evidence()[0].response_bytes, 56);
            } else {
                assert_eq!(result.err().unwrap().code, ErrorCode::ResponseTooLarge);
                assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
            }
            server.join();
        }
    }

    #[derive(Clone, Copy)]
    enum Path {
        Send,
        Stream,
    }

    async fn fetch(
        path: Path,
        method: &str,
        response: &[u8],
        maximum: u64,
        secret: Option<&str>,
    ) -> Result<(Vec<Header>, Vec<u8>), ErrorCode> {
        let root = tempfile::tempdir().unwrap();
        let server = LoopbackServer::once(response);
        let credential = secret.map(|secret| {
            BoundCredential::bearer(
                "Bearer",
                Redacted::new(secret.to_owned()),
                vec![server.authority().to_owned()],
            )
            .unwrap()
        });
        let mut client = client(server.authority(), maximum, credential);
        if secret.is_some() {
            client.set_usage_format(crate::UsageFormat::GptImage);
        }
        let result = match path {
            Path::Send => client
                .send(Request {
                    method: method.to_owned(),
                    uri: server.url(),
                    headers: vec![],
                    body: vec![],
                })
                .await
                .map(|response| (response.headers, response.body)),
            Path::Stream => client
                .stream(
                    StreamedRequest {
                        method: method.to_owned(),
                        ..request(&server, vec![])
                    },
                    &AssetDirectory::new(root.path().to_owned(), maximum),
                )
                .await
                .map(|response| {
                    let body = read_decoded(
                        response.body.file(),
                        Representation::Identity,
                        0,
                        usize::try_from(response.body.len()).unwrap(),
                    )
                    .unwrap();
                    (response.headers, body)
                }),
        };
        assert!(
            server
                .request_text()
                .to_ascii_lowercase()
                .contains("accept-encoding: gzip, deflate\r\n")
        );
        server.join();
        if secret.is_some() {
            assert!(client.into_evidence()[0].usage.is_none());
        }
        result.map_err(|error| error.code)
    }

    #[tokio::test]
    async fn location_redaction_cannot_exceed_response_or_header_limits() {
        let wire = b"HTTP/1.1 302 Found\r\nLocation: /path?#\r\nContent-Length: 32\r\n\r\n01234567890123456789012345678901";
        for path in [Path::Send, Path::Stream] {
            for (maximum, header_maximum) in [(87, 55 + 20), (107, 55)] {
                let server = LoopbackServer::once(wire);
                let mut client = client(server.authority(), maximum, None);
                client.ceilings.max_header_bytes = header_maximum;
                let root = tempfile::tempdir().unwrap();
                let result = match path {
                    Path::Send => client
                        .send(Request {
                            method: "POST".to_owned(),
                            uri: server.url(),
                            headers: vec![],
                            body: vec![],
                        })
                        .await
                        .map(|_| ()),
                    Path::Stream => client
                        .stream(
                            request(&server, vec![]),
                            &AssetDirectory::new(root.path().to_owned(), maximum),
                        )
                        .await
                        .map(|_| ()),
                };
                assert_eq!(result.unwrap_err().code, ErrorCode::ResponseTooLarge);
                server.join();
            }
        }
    }

    #[tokio::test]
    async fn a_signed_location_reaches_the_guest_without_its_query_or_fragment() {
        for (location, expected) in [
            (
                "https://example.blob.core.windows.net/logs/1.txt?sig=SECRET&se=...",
                "https://example.blob.core.windows.net/logs/1.txt?[redacted]",
            ),
            (
                "https://host/path?sig=SECRET#SECRET",
                "https://host/path?[redacted]#[redacted]",
            ),
            (
                "https://host/path#SECRET?SECRET",
                "https://host/path#[redacted]",
            ),
            ("https://host/path", "https://host/path"),
            (
                "unusual relative path?SECRET#SECRET",
                "unusual relative path?[redacted]#[redacted]",
            ),
            ("/path?", "/path?[redacted]"),
            ("/path#", "/path#[redacted]"),
        ] {
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            for path in [Path::Send, Path::Stream] {
                let (headers, _) = fetch(path, "POST", response.as_bytes(), 4096, None)
                    .await
                    .expect("redirect headers reach the guest");
                assert_eq!(
                    headers
                        .iter()
                        .find(|header| header.name == "location")
                        .unwrap()
                        .value,
                    expected.as_bytes()
                );
                assert!(headers.iter().all(|header| {
                    !header.name.contains("SECRET")
                        && !header
                            .value
                            .windows(b"SECRET".len())
                            .any(|bytes| bytes == b"SECRET")
                }));
            }
        }
    }

    fn encoded(encoding: &str, body: &[u8]) -> Vec<u8> {
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: {encoding}\r\nContent-Length: {}\r\nLink: </next>; rel=next\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        response
    }

    fn gzip(plain: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(plain).unwrap();
        encoder.finish().unwrap()
    }

    fn zlib(plain: &[u8]) -> Vec<u8> {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(plain).unwrap();
        encoder.finish().unwrap()
    }

    #[tokio::test]
    async fn send_and_stream_share_the_pre_dns_request_decision() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let grant = HttpConstraints {
            allowed_hosts: vec!["no-such-egress.invalid".to_owned()],
            allowed_methods: vec!["POST".to_owned()],
            max_requests: 2,
            max_request_bytes: 4096,
            max_response_bytes: 1024,
            allow_plaintext_loopback: false,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        };
        let mut client = BufferedHttpClient::authorized(
            grant,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_request_authorizer(Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(crate::RequestRefusal::Forbid)
        }));
        let uri = "https://no-such-egress.invalid/reply".to_owned();
        let denied = client
            .send(Request {
                method: "POST".to_owned(),
                uri: uri.clone(),
                headers: vec![],
                body: vec![],
            })
            .await
            .expect_err("send refuses before DNS");
        assert_eq!(denied.code, ErrorCode::Denied);
        let root = tempfile::tempdir().unwrap();
        let denied = client
            .stream(
                StreamedRequest {
                    method: "POST".to_owned(),
                    uri,
                    headers: vec![],
                    body: vec![],
                },
                &AssetDirectory::new(root.path().to_owned(), 1024),
            )
            .await;
        assert!(matches!(
            denied,
            Err(HttpError {
                code: ErrorCode::Denied,
                ..
            })
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_streamed_response_reports_the_answer_even_when_the_body_is_empty() {
        for (status, word) in [
            (200, "succeeded"),
            (403, "refused_by_service"),
            (404, "not_found"),
            (429, "over_limit"),
            (502, "failed"),
        ] {
            let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
            let wire =
                format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            fetch(Path::Stream, "POST", wire.as_bytes(), 1024, None)
                .await
                .unwrap();
            spans.assert_outcome("http.request", word);
        }
    }

    #[tokio::test]
    async fn every_delivered_body_is_decoded_or_refused_on_send_and_stream() {
        let plain = b"plain response text";
        for path in [Path::Send, Path::Stream] {
            for (response, expected) in [
                (encoded("gzip", &gzip(plain)), Ok(plain.to_vec())),
                (encoded("deflate", &zlib(plain)), Ok(plain.to_vec())),
                (encoded("identity", plain), Ok(plain.to_vec())),
                (encoded("x-gzip", &gzip(plain)), Ok(plain.to_vec())),
                (encoded("br", plain), Err(ErrorCode::Protocol)),
                (
                    encoded("gzip\r\nContent-Encoding: gzip", &gzip(&gzip(plain))),
                    Err(ErrorCode::Protocol),
                ),
                (
                    encoded("gzip", &[gzip(plain), b"trailing".to_vec()].concat()),
                    Err(ErrorCode::Protocol),
                ),
            ] {
                let result = fetch(path, "POST", &response, 1024, None).await;
                if let Ok((headers, _)) = &result {
                    assert!(headers.iter().any(|header| {
                        header.name == "link" && header.value == b"</next>; rel=next"
                    }));
                    let codings = headers
                        .iter()
                        .filter(|header| header.name == "content-encoding")
                        .map(|header| header.value.as_slice())
                        .collect::<Vec<_>>();
                    let forwarded: &[&[u8]] = if response == encoded("identity", plain) {
                        &[b"identity"]
                    } else {
                        &[]
                    };
                    assert_eq!(codings, forwarded);
                }
                assert_eq!(result.map(|(_, body)| body), expected);
            }
        }
    }

    #[tokio::test]
    async fn a_credential_echoed_inside_a_compressed_body_is_refused_on_send_and_stream() {
        let secret = "secret-with-sixteen-bytes";
        let response = encoded(
            "gzip",
            &gzip(
                format!(
                    r#"{{"usage":{{"total_tokens":7}},"text":"{}Bearer {secret}"}}"#,
                    "echo ".repeat(64)
                )
                .as_bytes(),
            ),
        );
        assert!(
            !response
                .windows(secret.len())
                .any(|window| window == secret.as_bytes())
        );
        for path in [Path::Send, Path::Stream] {
            assert_eq!(
                fetch(path, "POST", &response, 1024, Some(secret))
                    .await
                    .err(),
                Some(ErrorCode::Denied)
            );
        }
    }

    #[tokio::test]
    async fn the_response_limit_counts_decoded_bytes_on_send_and_stream() {
        let maximum = 64 * 1024;
        let bomb = gzip(&vec![0; 1024 * 1024]);
        assert!((bomb.len() as u64) < maximum / 8);
        let response = encoded("gzip", &bomb);
        for path in [Path::Send, Path::Stream] {
            assert_eq!(
                fetch(path, "POST", &response, maximum, None).await.err(),
                Some(ErrorCode::ResponseTooLarge)
            );
        }
    }

    #[tokio::test]
    async fn a_response_over_max_response_bytes_records_its_key_on_send_and_stream() {
        use dekopon_test_support::{CaptureLayer, Record};
        use tracing::instrument::WithSubscriber as _;
        use tracing_subscriber::layer::SubscriberExt as _;
        for path in [Path::Send, Path::Stream] {
            let capture = CaptureLayer::workspace();
            let refused = fetch(
                path,
                "POST",
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                55,
                None,
            )
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await;
            assert_eq!(refused.err(), Some(ErrorCode::ResponseTooLarge));
            let span_field = |name, value| {
                capture.records().iter().any(|record| {
                    matches!(
                        record,
                        Record::Span {
                            name: "http.request",
                            ..
                        }
                    ) && record.field(name) == Some(value)
                })
            };
            assert!(span_field(
                "dekopon.http.byte_limit.key",
                "maxResponseBytes"
            ));
            assert!(span_field("dekopon.http.byte_limit.bytes", "55"));
            assert_eq!(
                capture
                    .events_where(
                        "dekopon_http_host::audit",
                        &[
                            ("audit.event", "accounting.http.request"),
                            ("dekopon.http.byte_limit.key", "maxResponseBytes"),
                            ("dekopon.http.byte_limit.bytes", "55"),
                        ],
                    )
                    .len(),
                1
            );
        }
    }

    #[tokio::test]
    async fn a_bodyless_response_with_a_content_encoding_needs_no_decoding_on_send_and_stream() {
        for path in [Path::Send, Path::Stream] {
            for (method, response) in [
                (
                    "HEAD",
                    b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 1234\r\nConnection: close\r\n\r\n".as_slice(),
                ),
                (
                    "POST",
                    b"HTTP/1.1 204 No Content\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n".as_slice(),
                ),
                (
                    "POST",
                    b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice(),
                ),
            ] {
                let (_, body) = fetch(path, method, response, 1024, None).await.unwrap();
                assert!(body.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn an_empty_frame_after_the_encoded_body_is_not_trailing_data_on_send_and_stream() {
        let plain = b"plain response text";
        let certified =
            rcgen::generate_simple_self_signed(vec!["fixture.example.test".to_owned()]).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![certified.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der())
                    .into(),
            )
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let authority = format!("fixture.example.test:{}", address.port());
        let encoded = Bytes::from(gzip(plain));
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let tls = acceptor.accept(stream).await.unwrap();
                let encoded = encoded.clone();
                tokio::spawn(async move {
                    let mut connection = h2::server::handshake(tls).await.unwrap();
                    let (_request, mut respond) = connection.accept().await.unwrap().unwrap();
                    let response = http::Response::builder()
                        .header("content-encoding", "gzip")
                        .body(())
                        .unwrap();
                    let mut send = respond.send_response(response, false).unwrap();
                    send.send_data(encoded, false).unwrap();
                    send.send_data(Bytes::new(), true).unwrap();
                    while let Some(Ok(_)) = connection.accept().await {}
                });
            }
        });
        for path in [Path::Send, Path::Stream] {
            let root = tempfile::tempdir().unwrap();
            let pin = crate::LoopbackHttpsPin::new(
                &authority,
                address,
                certified.cert.pem().into_bytes(),
            )
            .unwrap();
            let mut client = BufferedHttpClient::authorized(
                HttpConstraints {
                    allowed_hosts: vec![authority.clone()],
                    allowed_methods: vec!["GET".to_owned()],
                    max_requests: 1,
                    max_request_bytes: 1024,
                    max_response_bytes: 1024,
                    allow_plaintext_loopback: false,
                    propagate_trace: false,
                    request_templates: Vec::new(),
                    signed_download: None,
                },
                HttpHostCeilings {
                    loopback_https_pin: Some(pin),
                    ..HttpHostCeilings::default()
                },
                Duration::from_secs(5),
            )
            .unwrap();
            let uri = format!("https://{authority}/");
            let body = match path {
                Path::Send => {
                    client
                        .send(Request {
                            method: "GET".to_owned(),
                            uri,
                            headers: vec![],
                            body: vec![],
                        })
                        .await
                        .unwrap()
                        .body
                }
                Path::Stream => {
                    let response = client
                        .stream(
                            StreamedRequest {
                                method: "GET".to_owned(),
                                uri,
                                headers: vec![],
                                body: vec![],
                            },
                            &AssetDirectory::new(root.path().to_owned(), 1024),
                        )
                        .await
                        .unwrap();
                    read_decoded(
                        response.body.file(),
                        Representation::Identity,
                        0,
                        usize::try_from(response.body.len()).unwrap(),
                    )
                    .unwrap()
                }
            };
            assert_eq!(body, plain);
        }
        server.await.unwrap();
    }

    #[cfg(feature = "native-test")]
    #[tokio::test]
    async fn a_streamed_request_under_the_test_transport_is_denied_before_any_connection() {
        let script = |host: &str| {
            (
                host.to_owned(),
                crate::Response {
                    status: 200,
                    headers: Vec::new(),
                    body: Vec::new(),
                },
            )
        };
        let transport = crate::test_transport::Transport::new(
            ("127.0.0.1".to_owned(), vec![script("127.0.0.1").1]),
            script("storage.test"),
            3,
        );
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: vec!["127.0.0.1".to_owned()],
                allowed_methods: vec!["POST".to_owned()],
                max_requests: 1,
                max_request_bytes: 64 * 1024,
                max_response_bytes: 1024,
                allow_plaintext_loopback: false,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            },
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_test_transport(transport.clone());
        let root = tempfile::tempdir().unwrap();
        let error = client
            .stream(
                StreamedRequest {
                    method: "POST".to_owned(),
                    uri: "https://127.0.0.1/stream".to_owned(),
                    headers: vec![],
                    body: vec![Part::Literal(b"{}".to_vec())],
                },
                &AssetDirectory::new(root.path().to_owned(), 1),
            )
            .await
            .err()
            .expect("streaming has no scripted transport");
        assert_eq!(error.code, crate::ErrorCode::Denied);
        assert!(transport.requests().is_empty());
    }
}
