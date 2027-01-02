use crate::arrival::UndeliveredFiles;
use dekopon_broker_protocol::{
    AssetEncoding, AssetRow, AssetSend, InvokeAssets, MAX_ASSET_DESCRIPTORS, NewAsset, Reuse,
};
use dekopon_concurrency::{AsyncMutex, Deadline, Mutex};
use dekopon_core::base64::{DecoderReader, STANDARD};
use dekopon_model::asset::{BlobError, DiskBlob};
use serde::Serialize;
use std::{fmt, future::Future, io::Read, os::fd::OwnedFd, pin::Pin, sync::Arc};
use thiserror::Error;

pub use dekopon_model::asset::MAX_ATTACHMENT_BYTES;
pub const MAX_INVOCATION_ASSET_BYTES: usize = dekopon_broker_protocol::MAX_DECODED_INPUT_BYTES;

pub struct GeneratedImage {
    data: DiskBlob,
    content_type: String,
    encoding: AssetEncoding,
    chat_asset: Option<AssetSend>,
}
impl GeneratedImage {
    pub fn new(data: DiskBlob, content_type: String, encoding: AssetEncoding) -> Self {
        Self {
            data,
            content_type,
            encoding,
            chat_asset: None,
        }
    }
    pub fn from_png(data: Vec<u8>) -> Result<Self, BlobError> {
        Ok(Self::new(
            DiskBlob::from_bytes(&data)?,
            "image/png".to_owned(),
            AssetEncoding::Identity,
        ))
    }
    pub fn media_type(&self) -> &str {
        &self.content_type
    }
    pub fn attachment_reference(&self, index: usize) -> AttachmentReference {
        match &self.chat_asset {
            Some(send) => AttachmentReference::ChatAsset(send.id()),
            None => AttachmentReference::ReplyAttachment(index + 1),
        }
    }
    pub fn filename(&self, index: usize) -> String {
        let number = match &self.chat_asset {
            Some(AssetSend::Named { name, .. }) => return name.as_str().to_owned(),
            Some(AssetSend::Unnamed(id)) => *id,
            None => index as u64 + 1,
        };
        let content_type = self
            .content_type
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        let extension = match content_type.as_str() {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/webp" => "webp",
            "image/gif" => "gif",
            "image/svg+xml" => "svg",
            "video/mp4" => "mp4",
            "audio/ogg" => "ogg",
            "audio/mpeg" => "mp3",
            "audio/mp4" => "m4a",
            "audio/aac" => "aac",
            "audio/amr" => "amr",
            "audio/wav" | "audio/x-wav" => "wav",
            "audio/flac" => "flac",
            "text/plain" => "txt",
            "application/pdf" => "pdf",
            "text/markdown" => "md",
            "text/csv" => "csv",
            "application/json" => "json",
            "text/html" => "html",
            "text/xml" | "application/xml" => "xml",
            "application/msword" => "doc",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => "docx",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation" => "pptx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => "xlsx",
            "application/rtf" => "rtf",
            other if other.starts_with("text/") => "txt",
            _ => "bin",
        };
        format!("asset-{number}.{extension}")
    }
    pub fn bytes(&self) -> Result<Vec<u8>, BlobError> {
        match self.encoding {
            AssetEncoding::Identity => self.data.read(),
            AssetEncoding::Base64 => {
                let start = std::time::Instant::now();
                let span = tracing::info_span!(
                    "asset.decode",
                    bytes = self.data.len(),
                    duration_us = tracing::field::Empty
                );
                span.in_scope(|| {
                    let len = self.decoded_len()?;
                    let mut decoded = vec![0; len];
                    DecoderReader::new(
                        BlobReader {
                            blob: &self.data,
                            offset: 0,
                        },
                        &STANDARD,
                    )
                    .read_exact(&mut decoded)?;
                    span.record("duration_us", start.elapsed().as_micros() as u64);
                    Ok(decoded)
                })
            }
        }
    }
    pub fn prefix(&self, limit: usize) -> Result<Vec<u8>, BlobError> {
        match self.encoding {
            AssetEncoding::Identity => self.data.read_prefix(limit),
            AssetEncoding::Base64 => {
                let mut decoded = Vec::with_capacity(self.decoded_len()?.min(limit));
                DecoderReader::new(
                    BlobReader {
                        blob: &self.data,
                        offset: 0,
                    },
                    &STANDARD,
                )
                .take(limit as u64)
                .read_to_end(&mut decoded)?;
                Ok(decoded)
            }
        }
    }
    pub fn decoded_len(&self) -> Result<usize, BlobError> {
        match self.encoding {
            AssetEncoding::Identity => Ok(self.data.len()),
            AssetEncoding::Base64 => {
                let mut tail = [0; 2];
                if !self.data.is_empty() {
                    let offset = self
                        .data
                        .len()
                        .checked_sub(tail.len())
                        .ok_or(BlobError::Io(std::io::ErrorKind::InvalidData))?;
                    self.data.read_exact_at(&mut tail, offset as u64)?;
                }
                dekopon_core::base64::decoded_len(self.data.len() as u64, &tail)
                    .map(|len| len as usize) // decoded bytes cannot exceed the bounded stored size
                    .map_err(|error| match error {
                        dekopon_core::base64::CodecError::TooLarge => BlobError::TooLarge,
                        dekopon_core::base64::CodecError::InvalidEncoding => {
                            BlobError::Io(std::io::ErrorKind::InvalidData)
                        }
                    })
            }
        }
    }
    pub fn len(&self) -> usize {
        self.data.len()
    }
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
    pub fn into_bytes(self) -> Result<Vec<u8>, BlobError> {
        self.bytes()
    }
}
impl fmt::Debug for GeneratedImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedImage")
            .field("content_type", &self.content_type)
            .field("bytes", &self.len())
            .finish()
    }
}
pub(crate) fn copy_decoded(
    blob: &DiskBlob,
    encoding: AssetEncoding,
    target: &mut impl std::io::Write,
) -> Result<(), BlobError> {
    let mut source = BlobReader { blob, offset: 0 };
    match encoding {
        AssetEncoding::Identity => std::io::copy(&mut source, target)?,
        AssetEncoding::Base64 => std::io::copy(&mut DecoderReader::new(source, &STANDARD), target)?,
    };
    Ok(())
}

struct BlobReader<'a> {
    blob: &'a DiskBlob,
    offset: usize,
}
impl Read for BlobReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = out.len().min(self.blob.len().saturating_sub(self.offset));
        self.blob
            .read_exact_at(&mut out[..count], self.offset as u64)
            .map_err(std::io::Error::other)?;
        self.offset += count;
        Ok(count)
    }
}

pub trait GeneratedAssetStore: Send + Sync {
    fn register(
        &self,
        descriptor: OwnedFd,
        metadata: &NewAsset,
        capability: &str,
        invocation: &str,
    ) -> Result<u64, BlobError>;
    fn remove(&self, id: u64) -> Result<(), BlobError>;
    fn send(&self, id: u64) -> Result<Option<GeneratedImage>, BlobError>;
    fn leaving_queue(&self, _ids: &[u64]) -> Result<(), BlobError> {
        Ok(())
    }
    fn delivery_failed(&self, files: UndeliveredFiles);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Holding {
    OneAtATime,
    AllAtOnce { bytes: usize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttachmentLimit {
    count: u8,
    holding: Holding,
}
impl AttachmentLimit {
    pub const NONE: Self = Self::new(0, Holding::OneAtATime);

    pub const fn new(count: u8, holding: Holding) -> Self {
        Self { count, holding }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachmentReference {
    ChatAsset(u64),
    ReplyAttachment(usize),
}

impl fmt::Display for AttachmentReference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChatAsset(id) => write!(f, "chat-asset:{id}"),
            Self::ReplyAttachment(number) => write!(f, "attachment {number}"),
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum MediaSendRefusal {
    #[error(
        "WhatsApp has no GIF type. Send a video of it instead: raster convert {asset} --format mp4. Without raster, ask the user for an MP4 copy."
    )]
    WhatsappGif { asset: AttachmentReference },
    #[error("WhatsApp cannot send WebP replies. Ask the user for an MP4 copy of {asset}.")]
    WhatsappWebp { asset: AttachmentReference },
    #[error(
        "{platform} cannot send {asset} with this MIME type. Ask the user for a copy in one of these formats ({accepted})."
    )]
    UnsupportedType {
        asset: AttachmentReference,
        platform: &'static str,
        accepted: String,
    },
    #[error(
        "WhatsApp cannot send {asset} ({size} bytes). The limit for {media} is {limit} bytes. Ask for a smaller copy."
    )]
    WhatsappSize {
        asset: AttachmentReference,
        media: &'static str,
        size: usize,
        limit: usize,
    },
}

pub type AttachmentPreflight = fn(AttachmentReference, &GeneratedImage) -> Result<(), SendRefusal>;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SendRefusal {
    #[error("this reply already carries its limit of {limit} attachments")]
    Allowance { limit: u8 },
    #[error(
        "this reply would carry {size} decoded bytes, over its {limit} byte attachment limit. Use the original to make a smaller copy for another reply."
    )]
    ByteBudget { size: usize, limit: usize },
    #[error("{0}")]
    Storage(BlobError),
    #[error(transparent)]
    Media(#[from] MediaSendRefusal),
}

#[derive(Debug, Eq, PartialEq)]
enum SendOutcome {
    Queued(usize),
    AlreadyQueued,
    AlreadyMarkedSent,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PostFate {
    #[default]
    Refused,
    Unconfirmed,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Attempt {
    #[default]
    Held,
    Refused,
    Unconfirmed,
    Confirmed,
}

impl From<PostFate> for Attempt {
    fn from(fate: PostFate) -> Self {
        match fate {
            PostFate::Refused => Self::Refused,
            PostFate::Unconfirmed => Self::Unconfirmed,
        }
    }
}

impl Attempt {
    pub fn may_have_landed(self) -> bool {
        match self {
            Self::Confirmed | Self::Unconfirmed => true,
            Self::Held | Self::Refused => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FilesOutcome {
    Abandoned,
    Tried(Vec<Attempt>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostService {
    Slack,
    Discord,
    WhatsApp,
}

impl PostService {
    pub fn capability(self) -> &'static str {
        match self {
            Self::Slack => "chat.slack.message.post",
            Self::Discord => "chat.discord.message.post",
            Self::WhatsApp => "chat.whatsapp.message.post",
        }
    }

    pub(crate) fn of(capability: &str) -> Option<Self> {
        [Self::Slack, Self::Discord, Self::WhatsApp]
            .into_iter()
            .find(|service| service.capability() == capability)
    }
}

#[derive(Debug, Error)]
pub enum PostError {
    #[error("posting is unavailable in this conversation")]
    Unavailable,
    #[error("a post needs text or queued files")]
    Empty,
    #[error("the post is too long for one message")]
    TooLong,
    #[error("posting stopped before delivery")]
    Stopped,
    #[error("Deadline expired before delivery. Nothing was sent.")]
    DeadlineBeforeDelivery,
    #[error("Post refused ({cause}). Report the refusal.")]
    Rejected { cause: String },
    #[error("Delivery unclear ({cause}). Do not retry this post.")]
    Unconfirmed { cause: String },
    #[error("Stopped while sending. Delivery unclear. Do not retry.")]
    Interrupted,
    #[error("WhatsApp accepted part of the post ({cause}). Do not repeat the post or its files.")]
    PartlyAccepted { cause: String },
    #[error("Slack refused the post ({code})")]
    Refused { code: String },
    #[error("Slack delivery unclear ({cause}). Do not retry this post.")]
    Unclear { cause: &'static str },
    #[error(
        "Slack confirmed the post except for file indices {failed:?} (zero-based). Do not repeat the post."
    )]
    Partial { failed: Vec<usize> },
    #[error(
        "Slack confirmed the post's text but gave no clear answer about its files. Do not repeat the post or its files."
    )]
    FilesUnclear,
}

#[derive(Debug, Serialize)]
pub struct PostedMessage {
    pub ts: String,
    pub permalink: Option<String>,
}

pub struct PostReport {
    pub messages: Vec<PostedMessage>,
    pub rate_limit_wait: std::time::Duration,
    pub rest: Attempt,
    pub files: Vec<Attempt>,
    pub outcome: Result<(), PostError>,
}

impl PostReport {
    pub(crate) fn outcome_unknown(&self) -> bool {
        self.files.contains(&Attempt::Unconfirmed)
            || match &self.outcome {
                Err(
                    PostError::Unconfirmed { .. }
                    | PostError::Interrupted
                    | PostError::FilesUnclear,
                ) => true,
                Err(PostError::Unclear { .. } | PostError::PartlyAccepted { .. }) => {
                    self.rest == Attempt::Unconfirmed
                }
                Ok(())
                | Err(
                    PostError::Unavailable
                    | PostError::Empty
                    | PostError::TooLong
                    | PostError::Stopped
                    | PostError::DeadlineBeforeDelivery
                    | PostError::Rejected { .. }
                    | PostError::Refused { .. }
                    | PostError::Partial { .. },
                ) => false,
            }
    }
}

impl From<PostError> for PostReport {
    fn from(error: PostError) -> Self {
        Self {
            messages: Vec::new(),
            rate_limit_wait: std::time::Duration::ZERO,
            rest: Attempt::Held,
            files: Vec::new(),
            outcome: Err(error),
        }
    }
}

pub enum MessageAction<'a> {
    Edit { ts: &'a str, text: &'a str },
    Delete { ts: &'a str },
    Permalink { ts: &'a str },
}

#[derive(Debug, Error)]
pub enum MessageError {
    #[error("Slack messages are unavailable in this conversation")]
    Unavailable,
    #[error("stopped before asking Slack")]
    Stopped,
    #[error(
        "I have no record that this agent posted that message in this conversation. Check the timestamp returned by `chat slack message post`."
    )]
    NotOurs,
    #[error("that message is outside this conversation")]
    Elsewhere,
    #[error("an edit needs text")]
    Empty,
    #[error("the text is too long to edit into one message")]
    TooLong,
    #[error("Slack refused it ({code})")]
    Refused { code: String },
    #[error("Slack gave no usable answer ({cause}). Nothing was changed.")]
    Unanswered { cause: &'static str },
    #[error("Slack gave no clear answer ({cause}). A change may have been made.")]
    Unclear { cause: &'static str },
}

type Post =
    dyn Fn(&str, Vec<GeneratedImage>, &dekopon_process::TreeContext) -> PostReport + Send + Sync;

type Messages = dyn Fn(MessageAction<'_>, &dekopon_process::TreeContext) -> Result<serde_json::Value, MessageError>
    + Send
    + Sync;

struct Posting {
    service: PostService,
    fits: Box<dyn Fn(&str) -> bool + Send + Sync>,
    send: Box<Post>,
}

struct QueuedFile {
    id: u64,
    name: String,
}

#[derive(Default)]
struct Queued {
    images: Vec<GeneratedImage>,
    files: Vec<QueuedFile>,
    spent: u8,
    bytes: usize,
    finished: bool,
}

pub enum AssetHint<'a> {
    JobResult(&'a dekopon_process::JobArtifacts),
    Send,
}

pub struct ReplyAttachments {
    helper: Option<dekopon_process::JobArtifacts>,
    limit: AttachmentLimit,
    queued: Mutex<Queued>,
    registrar: Arc<dyn GeneratedAssetStore>,
    transport: String,
    preflight: Option<AttachmentPreflight>,
    post: Option<Posting>,
    messages: Option<Box<Messages>>,
}
impl ReplyAttachments {
    pub fn new(
        limit: AttachmentLimit,
        registrar: Arc<dyn GeneratedAssetStore>,
        transport: String,
    ) -> Self {
        Self {
            helper: None,
            limit,
            registrar,
            transport,
            preflight: None,
            post: None,
            messages: None,
            queued: Mutex::new("attachment.queued", Default::default()),
        }
    }
    pub fn for_helper(
        registrar: Arc<dyn GeneratedAssetStore>,
        transport: String,
        files: dekopon_process::JobArtifacts,
    ) -> Self {
        let mut slot = Self::new(AttachmentLimit::NONE, registrar, transport);
        slot.helper = Some(files);
        slot
    }
    pub fn with_post(
        self,
        max_text_bytes: usize,
        send: impl Fn(&str, Vec<GeneratedImage>, &dekopon_process::TreeContext) -> PostReport
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.with_service_post(
            PostService::Slack,
            move |text| text.len() <= max_text_bytes,
            send,
        )
    }
    pub fn with_service_post(
        mut self,
        service: PostService,
        fits: impl Fn(&str) -> bool + Send + Sync + 'static,
        send: impl Fn(&str, Vec<GeneratedImage>, &dekopon_process::TreeContext) -> PostReport
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.post = Some(Posting {
            service,
            fits: Box::new(fits),
            send: Box::new(send),
        });
        self
    }
    pub fn with_messages(mut self, messages: Box<Messages>) -> Self {
        self.messages = Some(messages);
        self
    }
    pub(crate) fn message(
        &self,
        action: MessageAction<'_>,
        tree: &dekopon_process::TreeContext,
    ) -> Result<serde_json::Value, MessageError> {
        let messages = self.messages.as_ref().ok_or(MessageError::Unavailable)?;
        messages(action, tree)
    }
    pub(crate) fn post(
        &self,
        service: PostService,
        text: &str,
        tree: &dekopon_process::TreeContext,
    ) -> PostReport {
        let Some(post) = self.post.as_ref().filter(|post| post.service == service) else {
            return PostError::Unavailable.into();
        };
        if !(post.fits)(text) {
            return PostError::TooLong.into();
        }
        let batch = {
            let mut queue = self.queued.lock();
            if queue.finished {
                return PostError::Stopped.into();
            }
            std::mem::take(&mut *queue)
        };
        if batch.images.is_empty() && text.trim().is_empty() {
            return PostError::Empty.into();
        }
        if let Err(error) = self.prepare_upload(&batch.images) {
            self.record(&batch.files, Some(&[]));
            return error.into();
        }
        let report = (post.send)(text, batch.images, tree);
        self.record(&batch.files, Some(&report.files));
        report
    }
    pub fn with_preflight(mut self, preflight: Option<AttachmentPreflight>) -> Self {
        self.preflight = preflight;
        self
    }
    pub fn remaining(&self) -> u8 {
        self.limit.count.saturating_sub(self.queued.lock().spent)
    }
    pub fn has_queued(&self) -> bool {
        !self.queued.lock().images.is_empty()
    }
    pub fn take(&self) -> Vec<GeneratedImage> {
        let images = std::mem::take(&mut self.queued.lock().images);
        if self.prepare_upload(&images).is_err() {
            self.finish(FilesOutcome::Tried(Vec::new()));
            return Vec::new();
        }
        images
    }
    fn prepare_upload(&self, images: &[GeneratedImage]) -> Result<(), PostError> {
        if images.is_empty() {
            return Ok(());
        }
        let ids: Vec<_> = images
            .iter()
            .filter_map(|image| image.chat_asset.as_ref().map(AssetSend::id))
            .collect();
        self.registrar.leaving_queue(&ids).map_err(|error| {
            dekopon_core::warn_event!(target: "dekopon_agent::audit", { audit.event = "agent.asset.upload_stopped", transport = self.transport, error = %error }, "agent.asset.upload_stopped");
            PostError::Stopped
        })
    }
    fn admit(&self, send: AssetSend) -> Result<SendOutcome, SendRefusal> {
        let id = send.id();
        // Concurrent commands must not see the store's sent flag before this reply records the ID.
        let mut queued = self.queued.lock();
        if queued.files.iter().any(|file| file.id == id) {
            return Ok(SendOutcome::AlreadyQueued);
        }
        let mut image = match self.registrar.send(id) {
            Ok(Some(image)) => image,
            Ok(None) => return Ok(SendOutcome::AlreadyMarkedSent),
            Err(error) => {
                queued.spent = queued.spent.saturating_add(1);
                return Err(SendRefusal::Storage(error));
            }
        };
        if queued.spent >= self.limit.count {
            return Err(SendRefusal::Allowance {
                limit: self.limit.count,
            });
        }
        // The broker already spent this send's allowance, so a refusal below still costs a slot.
        queued.spent += 1;
        if let Some(verify) = self.preflight {
            verify(AttachmentReference::ChatAsset(id), &image)?;
        }
        match self.limit.holding {
            Holding::OneAtATime => {}
            Holding::AllAtOnce { bytes: limit } => {
                let decoded = image.decoded_len().map_err(SendRefusal::Storage)?;
                let size = queued.bytes.saturating_add(decoded);
                if size > limit {
                    return Err(SendRefusal::ByteBudget { size, limit });
                }
                queued.bytes = size;
            }
        }
        image.chat_asset = Some(send);
        let name = image.filename(queued.files.len());
        queued.files.push(QueuedFile { id, name });
        queued.images.push(image);
        Ok(SendOutcome::Queued(queued.files.len()))
    }
    pub fn receive(
        &self,
        attached: impl IntoIterator<Item = (NewAsset, OwnedFd)>,
        mut removed: Vec<u64>,
        mut sent: Vec<AssetSend>,
        (capability, invocation): (&str, &str),
        hint: Option<AssetHint<'_>>,
    ) -> String {
        let mut note = String::new();
        if self.helper.is_some() && (!removed.is_empty() || !sent.is_empty()) {
            removed.clear();
            sent.clear();
            note.push_str("[gateway: a subagent can't remove or send chat files. Ask the agent that started you to do it.]\n");
        }
        for id in removed {
            match self.registrar.remove(id) {
                Ok(()) => {
                    if let Some(AssetHint::JobResult(ids)) = hint {
                        ids.remove(id);
                    }
                }
                Err(error) => {
                    note.push_str(&format!("[gateway: asset removal refused: {error}]\n"))
                }
            }
        }
        for send in sent {
            let id = send.id();
            match self.admit(send) {
                Ok(SendOutcome::Queued(position)) if let Some(post) = &self.post => note.push_str(&format!(
                    "[gateway: chat-asset:{id} will be attached to your next `{}` or final answer ({position} of {}); not sent yet]\n",
                    post.service.capability().replace('.', " "), self.limit.count
                )),
                Ok(SendOutcome::Queued(position)) => note.push_str(&format!(
                    "[gateway: chat-asset:{id} will be attached to your final answer ({position} of {}); not sent yet]\n",
                    self.limit.count
                )),
                Ok(SendOutcome::AlreadyQueued) => {}
                Ok(SendOutcome::AlreadyMarkedSent) => note.push_str(&format!(
                    "[gateway: chat-asset:{id} is already marked sent. It will not be attached to this reply. Do not assume earlier delivery.]\n"
                )),
                Err(refusal) => {
                    dekopon_core::warn_event!(target: "dekopon_agent::audit", { audit.event = "agent.asset.send", asset.id = id, transport = self.transport, dispatched = false, error = %refusal }, "agent.asset.send");
                    note.push_str(&format!(
                        "[gateway: chat-asset:{id} was not added to the reply: {refusal}]\n"
                    ));
                    self.registrar.delivery_failed(UndeliveredFiles {
                        failed: vec![format!("chat-asset:{id}")],
                        unconfirmed: Vec::new(),
                    });
                }
            }
        }
        for (metadata, descriptor) in attached {
            match self.registrar.register(descriptor, &metadata, capability, invocation) {
                Ok(id) => {
                    let label: String = metadata.content_type.chars().filter(|c| !c.is_control()).take(128).collect();
                    if let Some(files) = &self.helper {
                        files.record(id);
                        note.push_str(&format!("[gateway: this file ({label}, {} bytes) goes back with your answer]\n", metadata.bytes));
                        continue;
                    }
                    let add = match hint {
                        Some(AssetHint::JobResult(ids)) => {
                            ids.record(id);
                            note.push_str(&format!("[gateway: job asset {id} ({label}, {} bytes) produced. Use jobs --result for available references.]\n", metadata.bytes));
                            continue;
                        }
                        Some(AssetHint::Send) if self.remaining() > 0 => format!("; `asset send chat-asset:{id}` adds it"),
                        Some(AssetHint::Send) | None => String::new(),
                    };
                    note.push_str(&format!("[gateway: chat-asset:{id} ({label}, {} stored bytes) is ready, not in your reply yet{add}]\n", metadata.bytes));
                }
                Err(error) => note.push_str(&format!("[gateway: capability executed but its asset was not retained: {error}; do not repeat the paid call]\n")),
            }
        }
        note
    }
    pub fn finish(&self, disposition: FilesOutcome) {
        let mut queued = self.queued.lock();
        if queued.finished {
            return;
        }
        queued.finished = true;
        self.record(
            &queued.files,
            match &disposition {
                FilesOutcome::Abandoned => None,
                FilesOutcome::Tried(attempts) => Some(attempts),
            },
        );
    }
    fn record(&self, files: &[QueuedFile], attempts: Option<&[Attempt]>) {
        let mut undelivered = UndeliveredFiles::default();
        let failure = match attempts {
            Some(parts) if parts.iter().copied().any(Attempt::may_have_landed) => "upload failed",
            Some(_) => "delivery failed",
            None => "turn ended before reply",
        };
        for (index, QueuedFile { id, name }) in files.iter().enumerate() {
            let attempt = attempts
                .unwrap_or_default()
                .get(index)
                .copied()
                .unwrap_or(Attempt::Held);
            let error = match attempt {
                Attempt::Held | Attempt::Refused => Some((&mut undelivered.failed, failure)),
                Attempt::Unconfirmed => {
                    Some((&mut undelivered.unconfirmed, "delivery unconfirmed"))
                }
                Attempt::Confirmed => None,
            }
            .map(|(files, error)| {
                files.push(format!("{name} (chat-asset:{id})"));
                error
            });
            tracing::info!(name: "agent.asset.send", target: "dekopon_agent::audit", { audit.event = "agent.asset.send", asset.id = id, transport = self.transport, dispatched = error.is_none(), error }, "agent.asset.send");
        }
        if !undelivered.is_empty() {
            self.registrar.delivery_failed(undelivered);
        }
    }
}
impl Drop for ReplyAttachments {
    fn drop(&mut self) {
        self.finish(FilesOutcome::Abandoned);
    }
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ChatAssetRefusal {
    #[error("{0}")]
    Storage(BlobError),
    #[error("evicted: the asset was released; ask the user to resend it or select another asset")]
    Evicted,
    #[error("platform-gone: the platform no longer allows this attachment to be downloaded")]
    PlatformGone,
    #[error(
        "queued: other files were ahead of it and its wait for a download ran out; ask for it again, it does not need to be resent"
    )]
    Queued,
    #[error("store-failed: the attachment could not be retained; ask for another attachment")]
    StoreFailed,
    #[error("revoked: the asset is unavailable in this conversation generation")]
    Revoked,
    #[error("the conversation has no attachment with that number")]
    UnknownAsset,
    #[error("the attachment is not readable by this consumer")]
    UnsupportedMedia,
    #[error("one invocation may reference at most {MAX_ASSET_DESCRIPTORS} distinct assets")]
    PerInvocationLimit,
    #[error(
        "the command inputs total {size} decoded bytes, over the {MAX_INVOCATION_ASSET_BYTES} byte limit. Pass fewer files at a time."
    )]
    ByteBudget { size: usize },
    #[error(
        "The gateway cannot read chat-asset:{asset}. It is at least {size} bytes, over the {limit} byte limit. Ask for a smaller copy or an extract from the original."
    )]
    AssetTooLarge { asset: u64, size: u64, limit: u64 },
    #[error("the attachment's bytes could not be read")]
    Unavailable,
    #[error("data URLs are refused; use chat-asset:<N> instead")]
    DataUrl,
}
impl ChatAssetRefusal {
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::Storage(_) => "storage",
            Self::Evicted => "evicted",
            Self::PlatformGone => "platform-gone",
            Self::Queued => "queued",
            Self::StoreFailed => "store-failed",
            Self::Revoked => "revoked",
            Self::UnknownAsset => "unknown-asset",
            Self::UnsupportedMedia => "unsupported-media",
            Self::PerInvocationLimit => "per-invocation-limit",
            Self::ByteBudget { .. } => "byte-budget",
            Self::AssetTooLarge { .. } => "asset-too-large",
            Self::Unavailable => "unavailable",
            Self::DataUrl => "data-url",
        }
    }
    pub fn note(&self) -> String {
        self.to_string()
    }
}
pub struct ResolvedInput {
    pub row: AssetRow,
    pub blob: DiskBlob,
}
pub type ResolveFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ResolvedInput, ChatAssetRefusal>> + Send + 'a>>;
#[derive(Clone, Copy)]
pub enum TextReader {
    AssetCat,
    Absent,
}

pub type AssetLines = Box<dyn Iterator<Item = String>>;

pub trait ChatAssetSource: Send + Sync {
    fn list(&self, reader: TextReader) -> AssetLines;

    fn resolve_input(&self, id: u64) -> ResolveFuture<'_>;

    fn derivation_lock(&self, _source: u64) -> Option<Arc<AsyncMutex<(), Deadline>>> {
        None
    }

    fn derived_assets(&self, _source: u64) -> Vec<dekopon_broker_protocol::DerivedAsset> {
        Vec::new()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OtherThreads {
    Granted,
    NotGranted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportReach {
    CurrentThread(OtherThreads),
    NamedThread,
}

pub trait ThreadAssetImport: Send + Sync {
    fn import(
        &self,
        reach: ImportReach,
        input: &serde_json::Value,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
        cancel: &dekopon_process::CancelSignal,
    ) -> dekopon_shell::CapabilityCallResult;
}

#[derive(Debug, Error)]
pub enum RunRefusal {
    #[error("chat-asset:{id}: {reason}")]
    File { id: u64, reason: ChatAssetRefusal },
    #[error(transparent)]
    Call(#[from] ChatAssetRefusal),
}

impl RunRefusal {
    pub fn cause(&self) -> ChatAssetRefusal {
        match *self {
            Self::File { reason, .. } | Self::Call(reason) => reason,
        }
    }
}

pub struct PreparedRun {
    pub argv: Vec<dekopon_broker_protocol::Arg>,
    pub assets: InvokeAssets,
    pub pins: Vec<DiskBlob>,
    pub(crate) derivation_guard: Option<dekopon_concurrency::OwnedMutexGuard<(), Deadline>>,
}

pub struct ChatAssetInputs {
    pub(super) source: Arc<dyn ChatAssetSource>,
}
impl ChatAssetInputs {
    pub fn new(source: Arc<dyn ChatAssetSource>) -> Self {
        Self { source }
    }

    pub async fn prepare_run(
        &self,
        argv: &[dekopon_shell::Arg],
        sends_remaining: u8,
    ) -> Result<PreparedRun, ChatAssetRefusal> {
        self.prepare_run_offering(argv, sends_remaining, Reuse::Never)
            .await
            .map_err(|error| error.cause())
    }

    pub async fn prepare_run_offering(
        &self,
        argv: &[dekopon_shell::Arg],
        sends_remaining: u8,
        reuse: Reuse,
    ) -> Result<PreparedRun, RunRefusal> {
        let (argv, ids) = run_arguments(argv)?;
        let mut assets = InvokeAssets {
            sends_remaining,
            ..Default::default()
        };
        let mut pins = Vec::with_capacity(ids.len());
        let mut total = 0;
        let offering = match reuse {
            Reuse::Derived => ids.len() == 1,
            Reuse::Never => false,
        };
        let mut derivation_guard = None;
        for id in ids {
            let ResolvedInput { mut row, blob } = self
                .source
                .resolve_input(id)
                .await
                .map_err(|reason| RunRefusal::File { id, reason })?;
            let decoded = GeneratedImage::new(blob.clone(), row.content_type.clone(), row.encoding)
                .decoded_len()
                .map_err(ChatAssetRefusal::Storage)?;
            total = input_total(total, decoded)?;
            assets
                .descriptors
                .push(blob.descriptor().map_err(ChatAssetRefusal::Storage)?);
            // A held lock means another stage, perhaps of this very pipeline, is deriving from the
            // same bytes, and waiting for it could deadlock.
            if offering
                && let Some(lock) = self.source.derivation_lock(id)
                && let Ok(guard) = lock.try_lock_owned()
            {
                derivation_guard = Some(guard);
                row.derived = Some(self.source.derived_assets(id));
            }
            assets.rows.push(row);
            pins.push(blob);
        }
        Ok(PreparedRun {
            argv,
            assets,
            pins,
            derivation_guard,
        })
    }
}
fn input_total(total: usize, bytes: usize) -> Result<usize, ChatAssetRefusal> {
    let size = total.saturating_add(bytes);
    if size > MAX_INVOCATION_ASSET_BYTES {
        return Err(ChatAssetRefusal::ByteBudget { size });
    }
    Ok(size)
}

pub fn run_arguments(
    argv: &[dekopon_shell::Arg],
) -> Result<(Vec<dekopon_broker_protocol::Arg>, Vec<u64>), ChatAssetRefusal> {
    use dekopon_broker_protocol::{Arg, AssetIndex};
    let mut ids = Vec::new();
    let mut arguments = Vec::with_capacity(argv.len());
    for argument in argv {
        arguments.push(match argument {
            dekopon_shell::Arg::Text(text) => {
                let candidate = text
                    .split_once('=')
                    .map_or(text.as_str(), |(_, value)| value);
                if [text.as_str(), candidate].iter().any(|text| {
                    text.trim_start()
                        .get(..5)
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:"))
                }) {
                    return Err(ChatAssetRefusal::DataUrl);
                }
                Arg::Text(text.clone())
            }
            dekopon_shell::Arg::Asset(number) => {
                let id = number.get();
                let index = match ids.iter().position(|known| *known == id) {
                    Some(index) => index,
                    None => {
                        if ids.len() == MAX_ASSET_DESCRIPTORS {
                            return Err(ChatAssetRefusal::PerInvocationLimit);
                        }
                        ids.push(id);
                        ids.len() - 1
                    }
                };
                Arg::Asset(
                    AssetIndex::try_from(
                        u8::try_from(index)
                            .map_err(|_overflow| ChatAssetRefusal::PerInvocationLimit)?,
                    )
                    .map_err(|_overflow| ChatAssetRefusal::PerInvocationLimit)?,
                )
            }
        });
    }
    Ok((arguments, ids))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_limit_matches_the_shared_contract() {
        assert_eq!(
            MAX_INVOCATION_ASSET_BYTES,
            dekopon_broker_protocol::MAX_DECODED_INPUT_BYTES
        );
    }

    use serde_json::json;
    use std::{fs::File, os::unix::fs::FileExt};

    struct Source {
        blobs: Vec<DiskBlob>,
    }
    fn row(id: u64, blob: &DiskBlob) -> AssetRow {
        AssetRow {
            id,
            content_type: "application/octet-stream".to_owned(),
            encoding: AssetEncoding::Identity,
            bytes: Some(blob.len() as u64),
            origin: "chat".to_owned(),
            sent: false,
            derived: None,
        }
    }
    impl ChatAssetSource for Source {
        fn list(&self, _: TextReader) -> AssetLines {
            Box::new(std::iter::empty())
        }

        fn resolve_input(&self, id: u64) -> ResolveFuture<'_> {
            let resolved = self
                .blobs
                .get(id as usize - 1)
                .map(|blob| ResolvedInput {
                    row: row(id, blob),
                    blob: blob.clone(),
                })
                .ok_or(ChatAssetRefusal::UnknownAsset);
            Box::pin(async move { resolved })
        }
    }
    fn arguments(ids: &[u64]) -> Vec<dekopon_shell::Arg> {
        ids.iter()
            .map(|id| {
                dekopon_shell::Arg::Asset(
                    dekopon_core::AssetNumber::parse(&format!("chat-asset:{id}")).unwrap(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn only_named_rows_cross() {
        let inputs = ChatAssetInputs::new(Arc::new(Source {
            blobs: (1..=40)
                .map(|id| DiskBlob::from_bytes(&[id]).unwrap())
                .collect(),
        }));
        let PreparedRun {
            argv, assets, pins, ..
        } = inputs.prepare_run(&arguments(&[7, 3, 7]), 4).await.unwrap();
        assert_eq!(
            assets.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
            [7, 3]
        );
        assert_eq!(pins.len(), 2);
        assert_eq!(
            serde_json::to_value(argv).unwrap(),
            json!([{"asset":0},{"asset":1},{"asset":0}])
        );
        for (descriptor, id) in assets.descriptors.into_iter().zip([7, 3]) {
            let file = File::from(descriptor);
            let mut byte = [0];
            file.read_exact_at(&mut byte, 0).unwrap();
            assert_eq!(byte, [id]);
            assert!(
                rustix::io::fcntl_getfd(&file)
                    .unwrap()
                    .contains(rustix::io::FdFlags::CLOEXEC)
            );
            assert_eq!(
                rustix::fs::fcntl_getfl(&file).unwrap() & rustix::fs::OFlags::ACCMODE,
                rustix::fs::OFlags::RDONLY
            );
        }
    }

    #[tokio::test]
    async fn a_source_without_a_derivation_lock_never_offers_retention() {
        let inputs = ChatAssetInputs::new(Arc::new(Source {
            blobs: vec![DiskBlob::from_bytes(b"photo").unwrap()],
        }));
        let prepared = inputs
            .prepare_run_offering(&arguments(&[1]), 4, Reuse::Derived)
            .await
            .unwrap();
        assert!(prepared.derivation_guard.is_none());
        assert_eq!(prepared.assets.rows[0].derived, None);
    }

    struct Deriving {
        source: Source,
        lock: Arc<AsyncMutex<(), Deadline>>,
    }
    impl ChatAssetSource for Deriving {
        fn list(&self, _: TextReader) -> AssetLines {
            Box::new(std::iter::empty())
        }

        fn resolve_input(&self, id: u64) -> ResolveFuture<'_> {
            self.source.resolve_input(id)
        }
        fn derivation_lock(&self, _source: u64) -> Option<Arc<AsyncMutex<(), Deadline>>> {
            Some(Arc::clone(&self.lock))
        }
        fn derived_assets(&self, source: u64) -> Vec<dekopon_broker_protocol::DerivedAsset> {
            let derivation = dekopon_broker_protocol::Derivation {
                source,
                key: "a".repeat(64),
                stdout: String::new(),
            };
            vec![dekopon_broker_protocol::DerivedAsset { id: 9, derivation }]
        }
    }

    #[tokio::test]
    async fn a_derivation_already_in_progress_runs_the_next_stage_without_reuse() {
        let inputs = ChatAssetInputs::new(Arc::new(Deriving {
            source: Source {
                blobs: vec![DiskBlob::from_bytes(b"photo").unwrap()],
            },
            lock: Arc::new(AsyncMutex::deadline(
                "asset.derivations",
                std::time::Duration::ZERO,
                (),
            )),
        }));
        let first = inputs
            .prepare_run_offering(&arguments(&[1]), 4, Reuse::Derived)
            .await
            .unwrap();
        assert!(first.derivation_guard.is_some());
        assert_eq!(first.assets.rows[0].derived.as_ref().map(Vec::len), Some(1));
        assert_eq!(first.pins.len(), 1);
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            inputs.prepare_run_offering(&arguments(&[1]), 4, Reuse::Derived),
        )
        .await
        .expect("a pipeline's second stage must not wait for the first")
        .unwrap();
        assert!(second.derivation_guard.is_none());
        assert_eq!(second.assets.rows[0].derived, None);
        drop(first);
        let third = inputs
            .prepare_run_offering(&arguments(&[1]), 4, Reuse::Derived)
            .await
            .unwrap();
        assert!(third.derivation_guard.is_some());
    }

    #[test]
    fn a_sixth_distinct_reference_is_refused_before_the_frame() {
        assert_eq!(
            run_arguments(&arguments(&[1, 2, 3, 4, 5, 6])),
            Err(ChatAssetRefusal::PerInvocationLimit)
        );
    }

    #[test]
    fn a_data_url_after_an_equals_sign_is_refused() {
        for text in ["data:text/plain,YQ==", "--image= DATA:text/plain,YQ=="] {
            assert_eq!(
                run_arguments(&[dekopon_shell::Arg::Text(text.to_owned())]),
                Err(ChatAssetRefusal::DataUrl)
            );
        }
        assert!(
            run_arguments(&[dekopon_shell::Arg::Text("xdata:text/plain,YQ==".to_owned())]).is_ok()
        );
    }

    #[tokio::test]
    async fn a_quoted_reference_does_not_open() {
        let inputs = ChatAssetInputs::new(Arc::new(Source { blobs: Vec::new() }));
        let PreparedRun { assets, pins, .. } = inputs
            .prepare_run(&[dekopon_shell::Arg::Text("chat-asset:9".to_owned())], 4)
            .await
            .unwrap();
        assert!(assets.rows.is_empty());
        assert!(assets.descriptors.is_empty());
        assert!(pins.is_empty());
        assert!(matches!(
            inputs.prepare_run(&arguments(&[9]), 4).await,
            Err(ChatAssetRefusal::UnknownAsset)
        ));
    }

    #[tokio::test]
    async fn five_full_size_documents_fit_one_invocation() {
        let inputs = ChatAssetInputs::new(Arc::new(Source {
            blobs: (0..5)
                .map(|_| {
                    let file = tempfile::tempfile().unwrap();
                    file.set_len(MAX_ATTACHMENT_BYTES as u64).unwrap();
                    DiskBlob::from_descriptor(file.into(), MAX_ATTACHMENT_BYTES).unwrap()
                })
                .collect(),
        }));
        let PreparedRun { assets, pins, .. } = inputs
            .prepare_run(&arguments(&[1, 2, 3, 4, 5]), 4)
            .await
            .unwrap();
        assert_eq!(assets.descriptors.len(), 5);
        assert_eq!(
            pins.iter().map(DiskBlob::len).sum::<usize>(),
            MAX_INVOCATION_ASSET_BYTES
        );
    }

    #[test]
    fn invocation_decoded_byte_budget_accepts_the_edge_and_refuses_one_past() {
        assert_eq!(
            input_total(MAX_INVOCATION_ASSET_BYTES - 1, 1),
            Ok(MAX_INVOCATION_ASSET_BYTES)
        );
        assert_eq!(
            input_total(MAX_INVOCATION_ASSET_BYTES, 1),
            Err(ChatAssetRefusal::ByteBudget {
                size: MAX_INVOCATION_ASSET_BYTES + 1
            })
        );
        assert_eq!(
            input_total(usize::MAX, 1),
            Err(ChatAssetRefusal::ByteBudget { size: usize::MAX })
        );
    }

    #[test]
    fn an_authorized_mp4_send_keeps_its_name_and_bytes() {
        use dekopon_test_support::CaptureLayer;
        use tracing_subscriber::prelude::*;

        struct Store(std::sync::atomic::AtomicUsize);
        impl GeneratedAssetStore for Store {
            fn register(
                &self,
                descriptor: OwnedFd,
                metadata: &NewAsset,
                _: &str,
                _: &str,
            ) -> Result<u64, BlobError> {
                assert_eq!(metadata.content_type, "video/mp4");
                let file = File::from(descriptor);
                let mut bytes = [0; 10];
                file.read_exact_at(&mut bytes, 0).unwrap();
                assert_eq!(&bytes, b"mp4\0frames");
                Ok(7)
            }
            fn remove(&self, _: u64) -> Result<(), BlobError> {
                unreachable!()
            }
            fn send(&self, id: u64) -> Result<Option<GeneratedImage>, BlobError> {
                assert_eq!(id, 7);
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Some(GeneratedImage::new(
                    DiskBlob::from_bytes(b"mp4\0frames")?,
                    "video/mp4".into(),
                    AssetEncoding::Identity,
                )))
            }
            fn delivery_failed(&self, _: UndeliveredFiles) {}
        }
        let capture = CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        {
            let store = Arc::new(Store(std::sync::atomic::AtomicUsize::new(0)));
            let queue = ReplyAttachments::new(
                AttachmentLimit::new(1, Holding::OneAtATime),
                Arc::<Store>::clone(&store),
                "local".into(),
            );
            let blob = DiskBlob::from_bytes(b"mp4\0frames").unwrap();
            let metadata = NewAsset {
                descriptor: 0,
                content_type: "video/mp4".into(),
                encoding: AssetEncoding::Identity,
                bytes: 10,
                sha256: String::new(),
                derivation: None,
            };
            assert!(
                queue
                    .receive(
                        [(metadata, blob.descriptor().unwrap())],
                        vec![],
                        vec![],
                        ("", ""),
                        Some(AssetHint::Send)
                    )
                    .contains(
                        "is ready, not in your reply yet; `asset send chat-asset:7` adds it]"
                    )
            );
            assert!(queue.take().is_empty(), "attachment alone is not a send");
            assert_eq!(store.0.load(std::sync::atomic::Ordering::SeqCst), 0);
            queue.receive([], vec![], vec![AssetSend::Unnamed(7)], ("", ""), None);
            let images = queue.take();
            assert_eq!(images[0].filename(0), "asset-7.mp4");
            assert_eq!(images[0].media_type(), "video/mp4");
            assert_eq!(images[0].bytes().unwrap(), b"mp4\0frames");
            queue.finish(FilesOutcome::Tried(vec![Attempt::Confirmed]));
            let cancelled = ReplyAttachments::new(
                AttachmentLimit::new(1, Holding::OneAtATime),
                store,
                "local".into(),
            );
            cancelled.receive([], vec![], vec![AssetSend::Unnamed(7)], ("", ""), None);
            cancelled.finish(FilesOutcome::Abandoned);
        }
        assert_eq!(
            capture
                .events_where(
                    "dekopon_agent::audit",
                    &[
                        ("audit.event", "agent.asset.send"),
                        ("transport", "local"),
                        ("dispatched", "true")
                    ]
                )
                .len(),
            1
        );
        assert_eq!(
            capture
                .events_where(
                    "dekopon_agent::audit",
                    &[("audit.event", "agent.asset.send"), ("dispatched", "false")]
                )
                .len(),
            1
        );
    }

    struct Store;
    impl GeneratedAssetStore for Store {
        fn register(&self, _: OwnedFd, _: &NewAsset, _: &str, _: &str) -> Result<u64, BlobError> {
            unreachable!()
        }
        fn remove(&self, _: u64) -> Result<(), BlobError> {
            unreachable!()
        }
        fn send(&self, _: u64) -> Result<Option<GeneratedImage>, BlobError> {
            GeneratedImage::from_png(b"sixsix".to_vec()).map(Some)
        }
        fn delivery_failed(&self, _: UndeliveredFiles) {}
    }
    #[test]
    fn a_helpers_output_slot_cannot_remove_or_send_shared_inputs() {
        let slot =
            ReplyAttachments::for_helper(Arc::new(Store), "local".into(), Default::default());
        let note = slot.receive(
            [],
            vec![1],
            vec![AssetSend::Unnamed(2)],
            ("", ""),
            Some(AssetHint::Send),
        );
        assert_eq!(slot.remaining(), 0);
        assert!(slot.take().is_empty());
        assert_eq!(
            note,
            "[gateway: a subagent can't remove or send chat files. Ask the agent that started you to do it.]\n"
        );
    }

    #[test]
    fn finishing_the_reply_closes_its_post_slot() {
        let queue = ReplyAttachments::new(AttachmentLimit::NONE, Arc::new(Store), "discord".into())
            .with_service_post(
                PostService::Discord,
                |_| true,
                |_, _, _| panic!("the turn ended"),
            );
        queue.finish(FilesOutcome::Abandoned);
        let tree = dekopon_process::TreeContext::new(
            dekopon_process::Limits::default(),
            dekopon_process::CallBudget::new(1),
            dekopon_test_support::shell_threads(),
        );
        assert!(matches!(
            queue.post(PostService::Discord, "late", &tree).outcome,
            Err(PostError::Stopped)
        ));
    }

    #[test]
    fn an_all_at_once_reply_refuses_the_send_that_crosses_its_byte_budget() {
        let queue = ReplyAttachments::new(
            AttachmentLimit::new(10, Holding::AllAtOnce { bytes: 10 }),
            Arc::new(Store),
            "discord".into(),
        );
        assert_eq!(
            queue.admit(AssetSend::Unnamed(1)),
            Ok(SendOutcome::Queued(1))
        );
        assert_eq!(
            queue.admit(AssetSend::Unnamed(1)),
            Ok(SendOutcome::AlreadyQueued)
        );
        assert_eq!(queue.remaining(), 9);
        assert_eq!(
            queue.admit(AssetSend::Unnamed(2)),
            Err(SendRefusal::ByteBudget {
                size: 12,
                limit: 10
            })
        );
        assert_eq!(queue.take().len(), 1);
        assert_eq!(
            queue.remaining(),
            8,
            "the refused send still spent its allowance"
        );
    }

    #[test]
    fn outbound_names_follow_the_content_type() {
        for (content_type, extension) in [
            ("audio/wav", "wav"),
            ("audio/x-wav", "wav"),
            ("audio/flac", "flac"),
            ("text/markdown", "md"),
            ("text/x-unknown", "txt"),
            ("application/octet-stream", "bin"),
            ("text/markdown; charset=utf-8", "md"),
            ("Text/Markdown", "md"),
            (" text/markdown ; charset=utf-8; ignored=true", "md"),
            ("text/csv", "csv"),
            ("application/json", "json"),
            ("text/html", "html"),
            ("text/xml", "xml"),
            ("application/xml", "xml"),
            ("application/msword", "doc"),
            (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "docx",
            ),
            (
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
                "pptx",
            ),
            (
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "xlsx",
            ),
            ("application/rtf", "rtf"),
        ] {
            let image = GeneratedImage::new(
                DiskBlob::from_bytes(b"attachment").unwrap(),
                content_type.to_owned(),
                AssetEncoding::Identity,
            );
            assert_eq!(
                image.filename(0),
                format!("asset-1.{extension}"),
                "{content_type}"
            );
        }
    }

    #[test]
    fn raw_and_base64_assets_have_the_same_delivery_bytes() {
        use base64::Engine as _;
        let raw = b"binary\0payload";
        for (bytes, encoding) in [
            (raw.to_vec(), AssetEncoding::Identity),
            (STANDARD.encode(raw).into_bytes(), AssetEncoding::Base64),
        ] {
            let image = GeneratedImage::new(
                DiskBlob::from_bytes(&bytes).unwrap(),
                "application/octet-stream".to_owned(),
                encoding,
            );
            assert_eq!(
                image.len(),
                bytes.len(),
                "retention still counts stored bytes"
            );
            assert_eq!(image.decoded_len().unwrap(), raw.len());
            assert_eq!(image.bytes().unwrap(), raw);
            assert_eq!(image.prefix(9).unwrap(), &raw[..9]);
            assert_eq!(image.prefix(usize::MAX).unwrap(), raw);
            assert!(!format!("{image:?}").contains("payload"));
        }
    }
    #[test]
    fn decoded_upload_lengths_handle_padding_empty_and_short_invalid_storage() {
        use base64::Engine as _;
        for raw in [b"".as_slice(), b"a", b"ab", b"abc"] {
            let image = GeneratedImage::new(
                DiskBlob::from_bytes(STANDARD.encode(raw).as_bytes()).unwrap(),
                "text/plain".to_owned(),
                AssetEncoding::Base64,
            );
            assert_eq!(image.decoded_len().unwrap(), raw.len());
            assert_eq!(image.bytes().unwrap(), raw);
        }
        for invalid in [b"x".as_slice(), b"xx", b"xxx"] {
            let image = GeneratedImage::new(
                DiskBlob::from_bytes(invalid).unwrap(),
                "text/plain".to_owned(),
                AssetEncoding::Base64,
            );
            assert_eq!(
                image.decoded_len(),
                Err(BlobError::Io(std::io::ErrorKind::InvalidData))
            );
        }
    }
}
