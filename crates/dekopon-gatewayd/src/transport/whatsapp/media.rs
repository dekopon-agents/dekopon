use std::{net::IpAddr, time::Instant};

use dekopon_agent::attachment::{
    AttachmentReference, GeneratedImage, MediaSendRefusal, SendRefusal,
};
use tracing::Instrument as _;

use crate::transport::{
    asset_buffer, floor_boundary,
    hydration::HydratedImage,
    limits::whatsapp::{MAX_IMAGE_BYTES, MAX_MEDIA_BYTES},
    reserve_for_chunk,
};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

use super::*;

const MAX_DOCUMENT_NAME_BYTES: usize = 128;
const PNG: &str = "image/png";
const JPEG: &str = "image/jpeg";
const WEBP: &str = "image/webp";
const PDF: &str = "application/pdf";
const HEIC: &str = "image/heic";
const HEIF: &str = "image/heif";
const OGG: &str = "audio/ogg";
const DOWNLOAD_HOST: &str = "lookaside.fbsbx.com";
const DOWNLOAD_PATH: &str = "/whatsapp_business/attachments/";

fn media_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 64 && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn declared_media_id(media: &Value) -> Result<&str, ReceiveRefusal> {
    media
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| media_id(id))
        .ok_or(ReceiveRefusal::InvalidMediaId)
}

fn mime_type(media: &Value) -> Option<String> {
    media
        .get("mime_type")
        .and_then(Value::as_str)
        .map(crate::asset::platform_mime)
}

fn document_format(mime: &str) -> Option<(&'static str, &'static str)> {
    const FORMATS: &[(&str, &str)] = &[
        (PDF, "document.pdf"),
        ("application/msword", "document.doc"),
        (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "document.docx",
        ),
        (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "document.xlsx",
        ),
        (
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            "document.pptx",
        ),
        ("application/rtf", "document.rtf"),
        ("text/csv", "document.csv"),
        ("text/plain", "document.txt"),
    ];
    FORMATS
        .iter()
        .copied()
        .find(|(allowed, _)| *allowed == mime)
}

pub(super) fn declared_mime<'a>(media: &'a Value, admission: &Admission<'_>) -> &'a str {
    let mime = match &admission.asset {
        Ok(asset) => asset.as_ref().map(|asset| asset.mime.as_str()),
        Err(_) => return media["mime_type"].as_str().map_or(UNKNOWN, trace_token),
    };
    match mime {
        Some(PNG) => PNG,
        Some(JPEG) => JPEG,
        Some(WEBP) => WEBP,
        Some(HEIC) => HEIC,
        Some(HEIF) => HEIF,
        Some(OGG) => OGG,
        Some("audio/mpeg") => "audio/mpeg",
        Some("audio/mp4") => "audio/mp4",
        Some("audio/aac") => "audio/aac",
        Some("audio/amr") => "audio/amr",
        Some("video/mp4") => "video/mp4",
        Some("video/3gpp") => "video/3gpp",
        Some(mime) => document_format(mime).map_or(UNKNOWN, |(mime, _)| mime),
        None => UNKNOWN,
    }
}

fn picture(image: &Value, stem: &str) -> Result<PendingAsset, ReceiveRefusal> {
    let id = declared_media_id(image)?;
    let mime = mime_type(image).ok_or(ReceiveRefusal::UnsupportedMime)?;
    let extension = match mime.as_str() {
        PNG => "png",
        JPEG => "jpg",
        WEBP => "webp",
        HEIC => "heic",
        HEIF => "heif",
        _ => return Err(ReceiveRefusal::UnsupportedMime),
    };
    Ok(PendingAsset {
        name: format!("{stem}.{extension}"),
        mime: mime.clone(),
        size: None,
        source: Some(AssetSourceRef::WhatsApp {
            media_id: id.to_owned(),
            mime,
        }),
    })
}

pub(super) fn inbound_image(image: &Value) -> Admission<'_> {
    captioned(image, picture(image, "photo"))
}

pub(super) fn inbound_sticker(sticker: &Value) -> Admission<'_> {
    captioned(sticker, picture(sticker, "sticker"))
}

pub(super) fn inbound_document(document: &Value) -> Admission<'_> {
    captioned(document, document_asset(document))
}

pub(super) fn inbound_audio(audio: &Value) -> Admission<'_> {
    let name = if audio["voice"].as_bool() == Some(true) {
        crate::asset::VOICE_NOTE_NAME
    } else {
        "audio"
    };
    captioned(audio, command_media(audio, Media::Audio, name))
}

pub(super) fn inbound_video(video: &Value) -> Admission<'_> {
    captioned(video, command_media(video, Media::Video, "video"))
}

fn command_media(media: &Value, kind: Media, name: &str) -> Result<PendingAsset, ReceiveRefusal> {
    let id = declared_media_id(media)?;
    let mime = mime_type(media)
        .filter(|mime| Media::of(mime) == Some(kind))
        .ok_or(ReceiveRefusal::UnsupportedMime)?;
    Ok(PendingAsset {
        name: name.to_owned(),
        mime: mime.clone(),
        size: None,
        source: Some(AssetSourceRef::WhatsApp {
            media_id: id.to_owned(),
            mime,
        }),
    })
}

fn captioned(media: &Value, asset: Result<PendingAsset, ReceiveRefusal>) -> Admission<'_> {
    let text = match media.get("caption") {
        None => "",
        Some(Value::String(caption)) => caption.as_str(),
        Some(_) => {
            return Admission::refused(ReceiveRefusal::InvalidCaption);
        }
    };
    Admission {
        text: Cow::Borrowed(text),
        asset: asset.map(Some),
    }
}

fn document_asset(document: &Value) -> Result<PendingAsset, ReceiveRefusal> {
    let id = declared_media_id(document)?;
    let mime = mime_type(document).ok_or(ReceiveRefusal::UnsupportedMime)?;
    let fallback = match mime.as_str() {
        HEIC => "photo.heic",
        HEIF => "photo.heif",
        mime => document_format(mime)
            .map(|(_, fallback)| fallback)
            .ok_or(ReceiveRefusal::UnsupportedMime)?,
    };
    Ok(PendingAsset {
        name: document_name(document.get("filename").and_then(Value::as_str), fallback),
        mime: mime.clone(),
        size: None,
        source: Some(AssetSourceRef::WhatsApp {
            media_id: id.to_owned(),
            mime,
        }),
    })
}

fn document_name(filename: Option<&str>, fallback: &str) -> String {
    let base = filename
        .unwrap_or_default()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default();
    let name: String = base
        .chars()
        .filter(|character| !character.is_control())
        .collect();
    let name = name.trim();
    let name = &name[..floor_boundary(name, MAX_DOCUMENT_NAME_BYTES)];
    if name.is_empty() || name.chars().all(|character| character == '.') {
        fallback.to_owned()
    } else {
        name.to_owned()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Media {
    Png,
    Jpeg,
    Webp,
    Heic,
    Document,
    Audio,
    Video,
}

impl Media {
    fn of(mime: &str) -> Option<Self> {
        match mime {
            PNG => Some(Self::Png),
            JPEG => Some(Self::Jpeg),
            WEBP => Some(Self::Webp),
            HEIC | HEIF => Some(Self::Heic),
            mime if document_format(mime).is_some() => Some(Self::Document),
            other => {
                let parsed = other.parse::<mime::Mime>().ok()?;
                if parsed.subtype() == mime::STAR {
                    return None;
                }
                match parsed.type_() {
                    mime::AUDIO => Some(Self::Audio),
                    mime::VIDEO => Some(Self::Video),
                    _ => None,
                }
            }
        }
    }

    fn limit(self, max_bytes: u64) -> u64 {
        match self {
            Self::Png | Self::Jpeg | Self::Webp | Self::Heic => {
                max_bytes.min(MAX_IMAGE_BYTES as u64)
            }
            Self::Document => max_bytes,
            Self::Audio | Self::Video => {
                max_bytes.min(dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64)
            }
        }
    }

    fn oversized(self, size: u64, limit: usize) -> TransportError {
        if size == 0 {
            return failure("media-size");
        }
        refused(match self {
            Self::Png | Self::Jpeg | Self::Webp | Self::Heic => "image-too-large",
            Self::Document => "document-too-large",
            Self::Audio | Self::Video => "media-too-large",
        });
        TransportError::AssetTooLarge {
            size,
            limit: limit as u64,
        }
    }

    fn body_failure(self, failure: BodyFailure, limit: usize) -> TransportError {
        match (self, failure) {
            (_, BodyFailure::TooLarge { observed }) => self.oversized(observed, limit),
            (Self::Document | Self::Audio | Self::Video, BodyFailure::Status(status)) => {
                refused(&format!("http-{status}"));
                TransportError::AssetRefused {
                    cause: match status {
                        404 | 410 => MediaRefusal::Gone,
                        _ => MediaRefusal::Download { status },
                    },
                }
            }
            (
                Self::Png
                | Self::Jpeg
                | Self::Webp
                | Self::Heic
                | Self::Document
                | Self::Audio
                | Self::Video,
                failure,
            ) => failure.into_service(),
        }
    }

    fn validate_signature(self, bytes: &[u8], mime: &str) -> Result<(), TransportError> {
        match self {
            Self::Audio | Self::Video => Ok(()),
            Self::Document if mime != PDF => Ok(()),
            Self::Png | Self::Jpeg | Self::Webp | Self::Document
                if crate::asset::signature_mime(bytes) == Some(mime) =>
            {
                Ok(())
            }
            Self::Heic if has_heic_brand(bytes) => Ok(()),
            Self::Png | Self::Jpeg | Self::Webp | Self::Heic => Err(failure("image-signature")),
            Self::Document => {
                refused("document-signature");
                Err(TransportError::AssetRefused {
                    cause: MediaRefusal::Signature,
                })
            }
        }
    }
}

fn has_heic_brand(bytes: &[u8]) -> bool {
    let Some((size, header)) = bytes.split_first_chunk::<4>() else {
        return false;
    };
    let size = u32::from_be_bytes(*size) as usize;
    if !header.starts_with(b"ftyp") || size < 16 || size > bytes.len() || !size.is_multiple_of(4) {
        return false;
    }
    let (major, _) = bytes[8..12].as_chunks::<4>();
    let (compatible, _) = bytes[16..size].as_chunks::<4>();
    major
        .iter()
        .chain(compatible)
        .any(|brand| matches!(brand, b"heic" | b"heix" | b"heim" | b"heis"))
}

fn refused(reason: &str) {
    dekopon_core::warn_event!(event: "gateway_whatsapp_media_refused", class: reason);
}

pub(super) fn failure(reason: &'static str) -> TransportError {
    coded(reason.into())
}

// Meta took the call and its answer can't be read.
pub(super) fn unreadable(reason: &'static str) -> TransportError {
    refused(reason);
    TransportError::Response
}

fn coded(code: dekopon_core::RemoteText) -> TransportError {
    refused(&code);
    TransportError::Service { code }
}

pub(super) fn request_failed(error: reqwest::Error) -> TransportError {
    let cause = if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_body() {
        "body"
    } else {
        "request"
    };
    let error = error.without_url();
    dekopon_core::warn_event!(event: "gateway_whatsapp_media_refused", class: cause, error: &error);
    TransportError::Request(Box::new(error))
}

enum BodyFailure {
    Status(u16),
    TooLarge { observed: u64 },
    Transport(TransportError),
}

impl BodyFailure {
    fn into_service(self) -> TransportError {
        match self {
            Self::Status(status) => coded(dekopon_core::RemoteText::numbered(
                "http-",
                i64::from(status),
            )),
            Self::TooLarge { .. } => failure("response-too-large"),
            Self::Transport(error) => error,
        }
    }
}

async fn bounded_body(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyFailure> {
    if !response.status().is_success() {
        return Err(BodyFailure::Status(response.status().as_u16()));
    }
    if let Some(length) = response
        .content_length()
        .filter(|length| *length > limit as u64)
    {
        return Err(BodyFailure::TooLarge { observed: length });
    }
    let mut bytes = asset_buffer(response.content_length(), limit);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| BodyFailure::Transport(request_failed(error)))?
    {
        let observed = bytes.len().saturating_add(chunk.len());
        if observed > limit {
            return Err(BodyFailure::TooLarge {
                observed: observed as u64,
            });
        }
        reserve_for_chunk(&mut bytes, chunk.len(), limit);
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn read_body(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, TransportError> {
    bounded_body(response, limit)
        .await
        .map_err(BodyFailure::into_service)
}

async fn json_response(response: reqwest::Response) -> Result<Value, TransportError> {
    let bytes = read_body(response, MAX_GRAPH_RESPONSE_BYTES).await?;
    serde_json::from_slice(&bytes).map_err(|source| {
        dekopon_core::warn_event!(
            event: "gateway_whatsapp_media_refused",
            class: "json",
            error: &source
        );
        TransportError::MalformedResponse(source)
    })
}

fn is_mono_ogg_opus(bytes: &[u8]) -> bool {
    let Some((header, rest)) = bytes.split_first_chunk::<27>() else {
        return false;
    };
    if !header.starts_with(b"OggS\0\x02") {
        return false;
    }
    let Some((segments, data)) = rest.split_at_checked(usize::from(header[26])) else {
        return false;
    };
    let Some((&last, full)) = segments.split_last() else {
        return false;
    };
    // RFC 7845 §3 requires the identification packet to finish alone on the first page.
    let len = full.len() * 255 + usize::from(last);
    full.iter().all(|&size| size == 255)
        && last < 255
        && len >= 19
        && data.len() >= len
        && data.starts_with(b"OpusHead")
        && data.get(9) == Some(&1)
}

#[derive(Clone, Copy)]
enum UploadKind {
    Image,
    Audio,
    Video,
}

impl UploadKind {
    const TYPES: [(&'static str, Self); 8] = [
        (PNG, Self::Image),
        (JPEG, Self::Image),
        (OGG, Self::Audio),
        ("audio/mpeg", Self::Audio),
        ("audio/mp4", Self::Audio),
        ("audio/aac", Self::Audio),
        ("audio/amr", Self::Audio),
        ("video/mp4", Self::Video),
    ];

    fn field(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Audio => "audio",
            Self::Video => "video",
        }
    }
}

pub(super) struct Upload {
    asset: AttachmentReference,
    kind: UploadKind,
}

impl Upload {
    pub(super) fn classify(
        asset: AttachmentReference,
        image: &GeneratedImage,
    ) -> Result<Self, MediaSendRefusal> {
        let kind = match image.media_type() {
            "image/gif" => return Err(MediaSendRefusal::WhatsappGif { asset }),
            "image/webp" => return Err(MediaSendRefusal::WhatsappWebp { asset }),
            mime => UploadKind::TYPES
                .iter()
                .find_map(|(allowed, kind)| (*allowed == mime).then_some(*kind))
                .ok_or_else(|| MediaSendRefusal::UnsupportedType {
                    asset,
                    platform: "WhatsApp",
                    accepted: UploadKind::TYPES.map(|(mime, _)| mime).join(", "),
                })?,
        };
        Ok(Self { asset, kind })
    }

    pub(super) fn check_size(&self, bytes: usize) -> Result<(), MediaSendRefusal> {
        let (limit, media) = match self.kind {
            UploadKind::Image => (MAX_IMAGE_BYTES, "images"),
            UploadKind::Audio | UploadKind::Video => (MAX_MEDIA_BYTES, "audio and video"),
        };
        if bytes > limit {
            return Err(MediaSendRefusal::WhatsappSize {
                asset: self.asset,
                media,
                size: bytes,
                limit,
            });
        }
        Ok(())
    }

    pub(super) fn preflight(
        asset: AttachmentReference,
        image: &GeneratedImage,
    ) -> Result<(), SendRefusal> {
        let upload = Self::classify(asset, image)?;
        upload.check_size(image.decoded_len().map_err(SendRefusal::Storage)?)?;
        Ok(())
    }

    pub(super) fn accepts_caption(&self) -> bool {
        match self.kind {
            UploadKind::Image | UploadKind::Video => true,
            UploadKind::Audio => false,
        }
    }
}

impl WhatsappDriver {
    fn download_url(&self, value: &str) -> Result<reqwest::Url, TransportError> {
        let url = reqwest::Url::parse(value).map_err(|source| {
            dekopon_core::warn_event!(
                event: "gateway_whatsapp_media_refused",
                class: "url-parse",
                error: &source
            );
            TransportError::Response
        })?;
        let trusted = url.scheme() == "https"
            && url.host_str() == Some(DOWNLOAD_HOST)
            && url.port_or_known_default() == Some(443);
        // Only the test build may widen the trusted origin; production configuration can never add
        // another host to it.
        #[cfg(test)]
        let trusted = trusted
            || reqwest::Url::parse(&self.endpoint).is_ok_and(|origin| {
                origin.scheme() == "http"
                    && origin
                        .host_str()
                        .is_some_and(|host| host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()))
                    && origin.origin() == url.origin()
            });
        if !trusted
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.path() != DOWNLOAD_PATH
        {
            return Err(failure("media-destination"));
        }
        Ok(url)
    }

    pub(super) fn reply_failure(&self, error: &TransportError, accepted: usize) {
        if accepted == 0 {
            return;
        }
        dekopon_core::warn_event!(
            event: "gateway_whatsapp_reply_partial",
            class: error.category(),
            error: error,
            transport = %self.transport,
            delivered = accepted
        );
    }

    pub(super) async fn send_media(
        &self,
        recipient: &str,
        caption: Option<&str>,
        image: HydratedImage,
        upload_plan: Upload,
        mut sending: Sending<'_>,
    ) -> Result<(), TransportError> {
        let bytes = image.bytes.len();
        let kind = upload_plan.kind.field();
        let voice = image.media_type == OGG && is_mono_ogg_opus(&image.bytes);
        let mime = if voice {
            "audio/ogg; codecs=opus"
        } else {
            &image.media_type
        };
        let upload = tracing::info_span!(
            "whatsapp.image_upload",
            media = kind,
            bytes,
            duration_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
            reason = tracing::field::Empty
        );
        let started = Instant::now();
        let result = async {
            let bytes = axum::body::Bytes::from(image.bytes);
            let uploaded = self
                .post(RateLimitRetry::Once, None, || {
                    let part = reqwest::multipart::Part::stream_with_length(
                        bytes.clone(),
                        bytes.len() as u64,
                    )
                    .file_name(image.filename.clone())
                    .mime_str(mime)?;
                    let form = reqwest::multipart::Form::new()
                        .text("messaging_product", "whatsapp")
                        .part("file", part);
                    Ok(self
                        .http
                        .post(format!(
                            "{}/{}/{}/media",
                            self.endpoint, self.version, self.phone_number_id
                        ))
                        .multipart(form))
                })
                .await?;
            uploaded
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| media_id(id))
                .map(str::to_owned)
                .ok_or_else(|| unreadable("upload-id"))
        }
        .instrument(upload.clone())
        .await;
        record_media_result(&upload, started, &result);
        let id = result.map_err(|error| TransportError::MediaUpload(Box::new(error)))?;
        let send = tracing::info_span!(
            "whatsapp.image_send",
            media = kind,
            bytes,
            duration_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
            reason = tracing::field::Empty
        );
        let started = Instant::now();
        let result = async {
            let mut payload = json!({
                "messaging_product": "whatsapp", "recipient_type": "individual", "to": recipient,
                "type": kind,
            });
            payload[kind] = json!({"id": id});
            if voice {
                payload[kind]["voice"] = json!(true);
            }
            if let Some(caption) = caption {
                payload[kind]["caption"] = json!(caption);
            }
            self.send_message(&payload, Some(&mut sending)).await
        }
        .instrument(send.clone())
        .await;
        record_media_result(&send, started, &result);
        sending.finish(result)
    }
}

fn record_media_result<T>(
    span: &tracing::Span,
    started: Instant,
    result: &Result<T, TransportError>,
) {
    span.record("duration_ms", started.elapsed().as_millis() as u64);
    span.record(
        "outcome",
        if result.is_ok() { "accepted" } else { "failed" },
    );
    if let Err(error) = result {
        span.record("reason", error.category());
    }
}

impl AssetFetcher for WhatsappDriver {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::WhatsApp { media_id: id, mime } = source else {
            return Box::pin(async { Err(failure("asset-source")) });
        };
        let (id, mime) = (id.clone(), mime.clone());
        Box::pin(async move {
            let Some(kind) = Media::of(&mime).filter(|_| media_id(&id)) else {
                return Err(failure("asset-metadata"));
            };
            let limit = usize::try_from(kind.limit(max_bytes)).unwrap_or(usize::MAX);
            let response = self
                .http
                .get(format!("{}/{}/{}", self.endpoint, self.version, id))
                .query(&[("phone_number_id", &self.phone_number_id)])
                .bearer_auth(self.access_token.expose())
                .send()
                .await
                .map_err(request_failed)?;
            if !response.status().is_success() {
                let status = response.status().as_u16();
                return Err(kind.body_failure(BodyFailure::Status(status), limit));
            }
            let metadata = json_response(response).await?;
            if metadata.get("id").and_then(Value::as_str) != Some(&id)
                || mime_type(&metadata).as_deref() != Some(mime.as_str())
            {
                return Err(failure("asset-metadata"));
            }
            let size = metadata
                .get("file_size")
                .and_then(|size| size.as_u64().or_else(|| size.as_str()?.parse::<u64>().ok()))
                .ok_or_else(|| failure("media-size"))?;
            if size == 0 || size > limit as u64 {
                return Err(kind.oversized(size, limit));
            }
            let url = self.download_url(
                metadata
                    .get("url")
                    .and_then(Value::as_str)
                    .ok_or_else(|| failure("media-url"))?,
            )?;
            let response = self
                .http
                .get(url)
                .bearer_auth(self.access_token.expose())
                .send()
                .await
                .map_err(request_failed)?;
            let bytes = bounded_body(response, limit)
                .await
                .map_err(|failure| kind.body_failure(failure, limit))?;
            if bytes.len() as u64 != size {
                return Err(failure("media-size-mismatch"));
            }
            kind.validate_signature(&bytes, &mime)?;
            Ok(bytes)
        })
    }
}

pub(super) struct WhatsappResolver;
impl Resolve for WhatsappResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            if !matches!(name.as_str(), "graph.facebook.com" | DOWNLOAD_HOST) {
                return Err(io::Error::other("WhatsApp DNS host refused").into());
            }
            let addresses: Vec<_> = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::net::lookup_host((name.as_str(), 443)),
            )
            .await
            .map_err(|source| io::Error::new(io::ErrorKind::TimedOut, source))??
            .take(33)
            .collect();
            if addresses.is_empty()
                || addresses.len() > 32
                || addresses
                    .iter()
                    .any(|address| !public_address(address.ip()))
            {
                return Err(
                    io::Error::other("WhatsApp DNS non-public or excessive addresses").into(),
                );
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn public_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || a == 10
                || a == 127
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 169 && b == 254)
                || (a == 172 && (16..=31).contains(&b))
                || (a == 192
                    && ((b == 0 && (c == 0 || c == 2)) || (b == 88 && c == 99) || b == 168))
                || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                || (a == 203 && b == 0 && c == 113))
        }
        IpAddr::V6(ip) => {
            let s = ip.segments();
            (s[0] & 0xe000) == 0x2000
                && !(s[0] == 0x2001 && ((s[1] & 0xfe00) == 0 || s[1] == 0xdb8))
                && s[0] != 0x2002
                && !(s[0] == 0x3fff && (s[1] & 0xf000) == 0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heic_brand_must_fit_inside_the_file_type_box() {
        assert!(has_heic_brand(b"\0\0\0\x14ftypmif1\0\0\0\0heix"));
        for bytes in [
            b"\0\0\0\x10ftypmif1\0\0\0\0heix".as_slice(),
            b"\0\0\0\x14ftypheic\0\0\0\0",
            b"\0\0\0\x14ftypmif1heicmif1",
        ] {
            assert!(!has_heic_brand(bytes));
        }
    }

    #[test]
    fn dns_addresses_refuse_private_transition_and_documentation_ranges() {
        for value in [
            "127.0.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "192.0.2.1",
            "198.18.0.1",
            "203.0.113.1",
            "224.0.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "fc00::1",
            "fe80::1",
            "2001:db8::1",
            "2002:7f00:1::1",
        ] {
            assert!(!public_address(value.parse().expect("IP")), "{value}");
        }
        for value in ["8.8.8.8", "2606:4700:4700::1111"] {
            assert!(public_address(value.parse().expect("IP")), "{value}");
        }
    }
}
