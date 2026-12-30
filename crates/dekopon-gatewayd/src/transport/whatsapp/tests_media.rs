use super::*;
use crate::transport::{PostFate, limits::whatsapp::MAX_IMAGE_BYTES, webhook::hmac_sha256};
use axum::{body::Body, http::HeaderMap, response::IntoResponse as _};
use dekopon_agent::attachment::GeneratedImage;
use parking_lot::Mutex;
use tokio::sync::oneshot;

pub(crate) const PNG: &[u8] = b"\x89PNG\r\n\x1a\nfake-png-pixels";
pub(crate) const JPEG: &[u8] = b"\xff\xd8\xfffake-jpeg-pixels";
pub(crate) const HEIC: &[u8] = include_bytes!("../../../tests/fixtures/media/solid-color.heic");
pub(crate) const PDF: &[u8] = b"%PDF-1.7\n1 0 obj << /Total (4,217.50) >> endobj\n%%EOF\n";

pub(crate) struct MediaRequest {
    pub path: String,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

pub(crate) struct MediaPeer {
    pub origin: String,
    pub requests: Arc<Mutex<Vec<MediaRequest>>>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl MediaPeer {
    pub async fn new(reply: impl Fn(&str, usize) -> Response + Send + Sync + 'static) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("media mock binds");
        let origin = format!("http://{}", listener.local_addr().expect("address"));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let records = Arc::clone(&requests);
        let base = origin.clone();
        let reply = Arc::new(reply);
        let app = Router::new().fallback(move |request: Request| {
            let (records, base, reply) = (Arc::clone(&records), base.clone(), Arc::clone(&reply));
            async move {
                let (parts, body) = request.into_parts();
                let bytes = to_bytes(body, 6_000_000)
                    .await
                    .expect("bounded fixture request");
                let mut records = records.lock();
                let index = records.len();
                records.push(MediaRequest {
                    path: parts.uri.to_string(),
                    headers: parts.headers,
                    body: bytes.to_vec(),
                });
                reply(&base, index)
            }
        });
        let (stop, signal) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(dekopon_test_support::shutdown_on(signal))
                .await
                .expect("media mock serves");
        });
        Self {
            origin,
            requests,
            stop: Some(stop),
            task: Some(task),
        }
    }
    pub async fn finish(mut self) {
        self.stop
            .take()
            .expect("stop sender")
            .send(())
            .expect("mock running");
        self.task.take().expect("task").await.expect("mock joins");
    }
}
impl Drop for MediaPeer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub(crate) fn json_reply(value: Value) -> Response {
    (StatusCode::OK, value.to_string()).into_response()
}
pub(crate) fn bytes_reply(bytes: &[u8]) -> Response {
    Response::new(Body::from_stream(futures_util::stream::iter(vec![Ok::<
        _,
        io::Error,
    >(
        bytes.to_vec(),
    )])))
}
pub(crate) fn metadata(origin: &str, mime: &str, bytes: &[u8]) -> Response {
    json_reply(
        json!({"id":"789", "mime_type":mime, "file_size":bytes.len().to_string(),
        "url":format!("{origin}/whatsapp_business/attachments/?mid=789&signed=URL_SENTINEL")}),
    )
}
pub(crate) fn accepted() -> Response {
    json_reply(json!({"messaging_product":"whatsapp", "messages":[{"id":"wamid.accepted"}]}))
}
fn driver(origin: &str) -> WhatsappDriver {
    WhatsappDriver {
        transport: "wa".to_owned(),
        endpoint: origin.to_owned(),
        version: "v25.0".to_owned(),
        phone_number_id: "456".to_owned(),
        access_token: Redacted::new("TOKEN_SENTINEL".to_owned()),
        http: credential_client(Duration::from_secs(1))
            .build()
            .expect("client"),
    }
}
fn source(mime: &str) -> AssetSourceRef {
    AssetSourceRef::WhatsApp {
        media_id: "789".to_owned(),
        mime: mime.to_owned(),
    }
}
fn png() -> GeneratedImage {
    GeneratedImage::from_png(PNG.to_vec()).expect("fixture PNG signature")
}
fn target() -> ReplyTarget {
    ReplyTarget::WhatsApp {
        recipient: "15550000001".to_owned(),
    }
}

pub(crate) fn photo_webhook(mime: &str, caption: Option<&str>) -> Value {
    let mut image = json!({"id":"789", "mime_type":mime, "url":"https://evil.invalid/ignored"});
    if let Some(caption) = caption {
        image["caption"] = json!(caption);
    }
    json!({"object":"whatsapp_business_account", "entry":[{"id":"123", "changes":[{"field":"messages", "value":{
        "messaging_product":"whatsapp", "metadata":{"phone_number_id":"456"}, "contacts":[{"wa_id":"15550000001"}],
        "messages":[{"from":"15550000001", "id":"wamid.photo", "type":"image", "image":image}]
    }}]}]})
}

pub(crate) fn message_webhook(kind: &str, body: Value) -> Value {
    let mut webhook = photo_webhook("image/png", None);
    let message = &mut webhook["entry"][0]["changes"][0]["value"]["messages"][0];
    message["id"] = json!(format!("wamid.{kind}"));
    message["type"] = json!(kind);
    if let Some(object) = message.as_object_mut() {
        object.remove("image");
    }
    message[kind] = body;
    webhook
}

pub(crate) fn document_webhook(document: Value) -> Value {
    message_webhook("document", document)
}

#[tokio::test]
async fn signed_webhooks_trace_bounded_message_types_and_declared_mime_on_refusal() {
    use dekopon_test_support::{CaptureLayer, Record};
    use tracing_subscriber::prelude::*;

    const CAPTION: &str = "synthetic caption";
    const FILENAME: &str = "synthetic.heic";
    const URL: &str = "https://media.invalid/download?sig=synthetic";
    const BODY: &str = "synthetic media body";
    const ODS: &str = "application/vnd.oasis.opendocument.spreadsheet";

    let document = json!({
        "id":"789", "mime_type":"image/heic", "caption":CAPTION,
        "filename":FILENAME, "url":URL, "body":BODY,
    });
    let heic = document_webhook(document.clone());
    let mut off_list = document.clone();
    off_list["mime_type"] = json!(URL);
    let boundary = "A1_+./-xyz".repeat(10);
    let cases = [
        (
            photo_webhook("image/jpeg", Some(CAPTION)),
            ["image", "image/jpeg", "admitted"],
        ),
        (heic, ["document", "image/heic", "admitted"]),
        (
            document_webhook(json!({"id":"789", "mime_type":"Text/CSV; charset=utf-8"})),
            ["document", "text/csv", "admitted"],
        ),
        (
            photo_webhook("image/heif", Some(CAPTION)),
            ["image", "image/heif", "admitted"],
        ),
        (
            message_webhook("sticker", json!({"id":"789", "mime_type":"image/webp"})),
            ["sticker", "image/webp", "admitted"],
        ),
        (
            message_webhook(
                "location",
                json!({"latitude":1.5, "longitude":2.5, "name":CAPTION, "address":BODY}),
            ),
            ["location", "unknown", "admitted"],
        ),
        (
            message_webhook("location", json!({"name":CAPTION})),
            ["location", "unknown", "invalid-location"],
        ),
        (
            message_webhook(
                "contacts",
                json!([{"name":{"formatted_name":CAPTION}, "phones":[{"phone":"15550000001"}]}]),
            ),
            ["contacts", "unknown", "admitted"],
        ),
        (
            message_webhook("contacts", json!([])),
            ["contacts", "unknown", "invalid-contacts"],
        ),
        (
            message_webhook("future-type", document),
            ["future-type", "unknown", "unsupported-message"],
        ),
        (
            message_webhook("order", json!({})),
            ["order", "unknown", "unsupported-message"],
        ),
        (
            message_webhook(&boundary, json!({})),
            [boundary.as_str(), "unknown", "unsupported-message"],
        ),
        (
            document_webhook(json!({"id":"789", "mime_type":ODS})),
            ["document", ODS, "unsupported-mime"],
        ),
        (
            photo_webhook("Application/PDF", None),
            ["image", "Application/PDF", "unsupported-mime"],
        ),
        (
            message_webhook("audio", json!({"id":"789", "mime_type":"audio/flac"})),
            ["audio", "unknown", "admitted"],
        ),
        (
            document_webhook(off_list),
            ["document", "unknown", "unsupported-mime"],
        ),
    ];

    let invalid_types = ["two words", "a:b", &"a".repeat(101), "café", ""].map(|kind| {
        let mut webhook = message_webhook("order", json!({}));
        webhook["entry"][0]["changes"][0]["value"]["messages"][0]["type"] = json!(kind);
        (webhook, ["unknown", "unknown", "unsupported-message"])
    });
    for (body, expected) in cases.into_iter().chain(invalid_types) {
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let (state, _receiver) = super::tests::state_and_receiver();
        let body = body.to_string();
        let response =
            receive_webhook(State(state), super::tests::signed_request(body.as_bytes())).await;
        assert_eq!(response.status(), StatusCode::OK);

        let records = capture.records();
        let new_fields = [
            "whatsapp.message.type",
            "whatsapp.message.declared_mime",
            "whatsapp.message.disposition_reason",
        ];
        for (field, expected) in new_fields.into_iter().zip(expected) {
            let values = records
                .iter()
                .filter_map(|record| match record {
                    Record::Span {
                        name: "transport.receive",
                        ..
                    } => record.field(field),
                    Record::Span { .. } | Record::Event { .. } => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(values, [expected], "{field}");
            for value in values {
                for sentinel in [
                    "15550000001",
                    "789",
                    CAPTION,
                    FILENAME,
                    URL,
                    "https://evil.invalid/ignored",
                    BODY,
                ] {
                    assert!(!value.contains(sentinel), "{field} contains fixture data");
                }
            }
        }
    }
}

#[tokio::test]
async fn signed_png_and_jpeg_captions_are_lazy_and_optional() {
    for mime in ["image/png", "image/jpeg"] {
        for caption in [None, Some(""), Some("Edit the sky 🟣")] {
            let (state, mut receiver) = super::tests::state_and_receiver();
            let body = photo_webhook(mime, caption).to_string();
            let response =
                receive_webhook(State(state), super::tests::signed_request(body.as_bytes())).await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut delivery = receiver
                .try_recv()
                .expect("photo enqueued without fetching");
            let message = delivery.messages.pop_front().expect("message");
            assert_eq!(message.text, caption.unwrap_or_default());
            assert_eq!(message.assets.len(), 1);
            assert_eq!(message.assets[0].mime, mime);
            assert_eq!(message.assets[0].size, None);
            assert_eq!(message.assets[0].source, Some(source(mime)));
        }
    }
}

#[tokio::test]
async fn png_and_jpeg_downloads_validate_metadata_signature_and_phone_scope() {
    for (mime, bytes) in [("image/png", PNG), ("image/jpeg", JPEG)] {
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, mime, bytes),
            1 => bytes_reply(bytes),
            _ => panic!("unexpected request"),
        })
        .await;
        let driver = driver(&peer.origin);
        assert_eq!(
            driver
                .fetch(&source(mime), 8_000_000)
                .await
                .expect("download"),
            bytes
        );
        {
            let requests = peer.requests.lock();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].path, "/v25.0/789?phone_number_id=456");
            for request in requests.iter() {
                assert_eq!(request.headers["authorization"], "Bearer TOKEN_SENTINEL");
            }
        }
        peer.finish().await;
    }
}

#[tokio::test]
async fn hostile_metadata_urls_never_receive_a_token_or_second_request() {
    for url in [
        "https://lookaside.fbsbx.com.evil.test/whatsapp_business/attachments/",
        "http://lookaside.fbsbx.com/whatsapp_business/attachments/",
        "https://lookaside.fbsbx.com@evil.test/whatsapp_business/attachments/",
        "https://user@lookaside.fbsbx.com/whatsapp_business/attachments/",
        "https://lookaside.fbsbx.com:444/whatsapp_business/attachments/",
        "https://127.0.0.1/whatsapp_business/attachments/",
        "https://lookaside.fbsbx.com/wrong/",
        "https://lookaside.fbsbx.com/whatsapp_business/attachments/#token",
    ] {
        let peer = MediaPeer::new(move |_, index| {
            assert_eq!(index, 0);
            json_reply(
                json!({"id":"789", "mime_type":"image/png", "file_size":PNG.len(), "url":url}),
            )
        })
        .await;
        let error = driver(&peer.origin)
            .fetch(&source("image/png"), 8_000_000)
            .await
            .expect_err("host trap refused");
        assert!(error.to_string().contains("media-destination"), "{error:?}");
        assert!(!format!("{error:?}").contains(url));
        assert_eq!(peer.requests.lock().len(), 1);
        peer.finish().await;
    }
}

#[tokio::test]
async fn redirects_at_metadata_and_download_are_not_followed() {
    for redirect_at in [0, 1] {
        let peer = MediaPeer::new(move |origin, index| {
            if index == redirect_at {
                (
                    StatusCode::FOUND,
                    [(header::LOCATION, format!("{origin}/trap"))],
                    "raw secret service body",
                )
                    .into_response()
            } else {
                assert_eq!(index, 0);
                metadata(origin, "image/png", PNG)
            }
        })
        .await;
        let error = driver(&peer.origin)
            .fetch(&source("image/png"), 8_000_000)
            .await
            .expect_err("redirect refused");
        assert!(error.to_string().contains("http-302"));
        assert!(!format!("{error:?}").contains("secret"));
        assert_eq!(peer.requests.lock().len(), redirect_at + 1);
        peer.finish().await;
    }
}

#[tokio::test]
async fn media_errors_are_bounded_and_name_the_failed_check() {
    for (case, reason) in [
        ("status", "http-401"),
        ("metadata-large", "response-too-large"),
        ("length", "5000001 bytes"),
        ("mime", "asset-metadata"),
        ("id", "asset-metadata"),
        ("signature", "image-signature"),
        ("stream", "5000001 bytes"),
        ("size", "media-size-mismatch"),
        ("json", "valid JSON"),
    ] {
        let peer = MediaPeer::new(move |origin,index| {
            if index == 0 {
                match case {
                    "status" => return (StatusCode::UNAUTHORIZED,"TOKEN_SENTINEL URL_SENTINEL raw response").into_response(),
                    "metadata-large" => return bytes_reply(&vec![b' '; MAX_GRAPH_RESPONSE_BYTES+1]),
                    "json" => return bytes_reply(b"<html>"),
                    _ => {}
                }
                let mut value = json!({"id":"789", "mime_type":"image/png", "file_size":PNG.len(), "url":format!("{origin}/whatsapp_business/attachments/?signed=URL_SENTINEL")});
                match case { "length" => value["file_size"]=json!(5_000_001), "mime" => value["mime_type"]=json!("image/jpeg"), "id" => value["id"]=json!("999"), _ => {} }
                json_reply(value)
            } else {
                assert_eq!(index,1);
                match case { "stream" => bytes_reply(&vec![0;5_000_001]), "signature" => bytes_reply(&vec![0;PNG.len()]), "size" => bytes_reply(b"short"), _=>panic!("unexpected download") }
            }
        }).await;
        let error = driver(&peer.origin)
            .fetch(&source("image/png"), 8_000_000)
            .await
            .expect_err(case);
        let debug = format!("{error:?}");
        assert!(error.to_string().contains(reason), "{case}: {error}");
        assert!(
            !debug.contains("TOKEN_SENTINEL") && !debug.contains("URL_SENTINEL"),
            "{debug}"
        );
        peer.finish().await;
    }
}

#[tokio::test]
async fn whatsapp_heif_refuses_wrong_brands_and_oversized_downloads() {
    const AVIF: &[u8] = b"\0\0\0\x14ftypavif\0\0\0\0mif1";
    let oversized = vec![0; MAX_IMAGE_BYTES + 1];
    for (advertised, body, requests) in [
        (AVIF, AVIF, 2),
        (oversized.as_slice(), HEIC, 1),
        (HEIC, oversized.as_slice(), 2),
    ] {
        let wrong_brand = advertised == AVIF;
        let (advertised, body) = (advertised.to_vec(), body.to_vec());
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, "image/heif", &advertised),
            1 => bytes_reply(&body),
            _ => panic!("no request after a refusal"),
        })
        .await;
        let result = driver(&peer.origin)
            .fetch(&source("image/heif"), 8_000_000)
            .await;
        if wrong_brand {
            assert!(
                matches!(result, Err(TransportError::Service { code }) if code == "image-signature")
            );
        } else {
            assert!(matches!(
                result,
                Err(TransportError::AssetTooLarge {
                    size: 5_000_001,
                    limit: 5_000_000
                })
            ));
        }
        assert_eq!(peer.requests.lock().len(), requests);
        peer.finish().await;
    }
}

#[tokio::test]
async fn image_upload_is_multipart_and_only_message_acceptance_is_delivery() {
    let png = &include_bytes!("../../../tests/fixtures/media/cat-two-kittens-1914.png")[..];
    let jpeg = &include_bytes!("../../../tests/fixtures/media/cat-black-kitten-nala.jpg")[..];
    for (caption, label, bytes, filename) in [
        (String::new(), "image/png", png, "asset-1.png"),
        ("🟣".repeat(1024), "image/png", png, "asset-1.png"),
        ("🟣".repeat(1025), "image/png", png, "asset-1.png"),
        (String::new(), "image/jpeg", jpeg, "asset-1.jpg"),
    ] {
        let peer = MediaPeer::new(|_, index| {
            if index == 0 {
                json_reply(json!({"id":"987"}))
            } else {
                accepted()
            }
        })
        .await;
        driver(&peer.origin)
            .reply(
                &target(),
                OutboundReply::with_images(
                    &caption,
                    vec![GeneratedImage::new(
                        dekopon_model::asset::DiskBlob::from_bytes(bytes).unwrap(),
                        label.to_owned(),
                        dekopon_broker_protocol::AssetEncoding::Identity,
                    )],
                ),
            )
            .await
            .expect("image accepted");
        {
            let requests = peer.requests.lock();
            assert_eq!(requests[0].path, "/v25.0/456/media");
            assert!(
                requests[0].headers["content-type"]
                    .to_str()
                    .expect("type")
                    .starts_with("multipart/form-data; boundary=")
            );
            let upload = String::from_utf8_lossy(&requests[0].body);
            assert!(upload.contains("name=\"messaging_product\"\r\n\r\nwhatsapp"));
            assert!(
                upload.contains(&format!("filename=\"{filename}\""))
                    && upload.contains(&format!("Content-Type: {label}"))
            );
            assert!(
                requests[0]
                    .body
                    .windows(bytes.len())
                    .any(|part| part == bytes)
            );
            let sent: Value = serde_json::from_slice(&requests[1].body).expect("message");
            assert_eq!(sent["to"], "15550000001");
            assert_eq!(sent["image"]["id"], "987");
            assert!(sent["image"].get("link").is_none());
            if caption.chars().count() == 1024 {
                assert_eq!(sent["image"]["caption"], caption);
            } else {
                assert!(sent["image"].get("caption").is_none());
            }
            if caption.chars().count() > 1024 {
                let sent: Value = serde_json::from_slice(&requests[2].body).expect("text");
                assert_eq!(sent["text"]["body"], caption);
            }
        }
        peer.finish().await;
    }
}

#[tokio::test]
async fn whatsapp_retries_only_the_throttled_upload_message_or_text_part() {
    let peer = MediaPeer::new(|_, index| match index {
        0 => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "0")]).into_response(),
        1 => json_reply(json!({"id":"987"})),
        2 | 5 => (
            StatusCode::BAD_REQUEST,
            [("retry-after", "0")],
            json_reply(json!({
                "error": {"code": if index == 2 { 130429 } else { 131056 }}
            })),
        )
            .into_response(),
        _ => accepted(),
    })
    .await;
    let text = format!("{}tail", "a".repeat(4096));
    driver(&peer.origin)
        .reply(
            &target(),
            OutboundReply::with_images(text.clone(), vec![png()]),
        )
        .await
        .expect("the image and both parts arrive");
    {
        let requests = peer.requests.lock();
        assert_eq!(requests.len(), 7);
        for request in &requests[..2] {
            assert_eq!(request.path, "/v25.0/456/media");
            assert!(request.body.windows(PNG.len()).any(|part| part == PNG));
        }
        let messages = requests[2..]
            .iter()
            .map(|request| {
                assert_eq!(request.path, "/v25.0/456/messages");
                serde_json::from_slice::<Value>(&request.body).expect("message")
            })
            .collect::<Vec<_>>();
        assert_eq!(messages[0], messages[1]);
        assert_eq!(messages[1]["image"]["id"], "987");
        assert_eq!(messages[3], messages[4]);
        assert_eq!(messages[2]["text"]["body"], &text[..4096]);
        assert_eq!(messages[4]["text"]["body"], "tail");
        assert_eq!(messages[4]["to"], "15550000001");
        assert_eq!(messages[4]["text"]["preview_url"], false);
        let headers = &requests[6].headers;
        assert_eq!(headers["authorization"], "Bearer TOKEN_SENTINEL");
        assert_eq!(headers["content-type"], "application/json");
    }
    peer.finish().await;
}

#[tokio::test]
async fn a_file_only_whatsapp_reply_names_missing_files_after_the_first_arrives() {
    let peer = MediaPeer::new(|_, index| match index {
        0 | 2 => json_reply(json!({"id":"987"})),
        1 => accepted(),
        3 => StatusCode::BAD_REQUEST.into_response(),
        _ => panic!("no further posts"),
    })
    .await;
    let reply = OutboundReply::with_images(String::new(), vec![png(), png()]);
    let delivery = crate::progress::Delivery::send(&driver(&peer.origin), &target(), reply).await;
    assert!(delivery.accepted(), "{delivery:?}");
    assert_eq!(delivery.owed.as_deref(), Some("Not attached: asset-2.png"));
    peer.finish().await;
}

#[tokio::test]
async fn whatsapp_logs_the_last_refusal_and_does_not_retry_other_failures() {
    use tracing_subscriber::prelude::*;

    for (status, code, attempts) in [
        (StatusCode::TOO_MANY_REQUESTS, 130429, 2),
        (StatusCode::BAD_REQUEST, 100, 1),
    ] {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let peer = MediaPeer::new(move |_, index| {
            let message = if index + 1 == attempts {
                "final refusal TOKEN_SENTINEL"
            } else {
                "first refusal"
            };
            (
                status,
                json_reply(json!({"error":{"code":code, "message":message}, "unused":"raw body"})),
            )
                .into_response()
        })
        .await;
        let error = driver(&peer.origin)
            .reply(&target(), OutboundReply::text("answer"))
            .await
            .expect_err("refused");
        assert!(matches!(error, TransportError::ReplyRefused { .. }));
        assert_eq!(peer.requests.lock().len(), attempts);
        let refused =
            capture.events_where("dekopon_gatewayd", &[("message", "gateway.reply.refused")]);
        assert_eq!(refused.len(), 1);
        let code = code.to_string();
        assert_eq!(refused[0].field("service_code"), Some(code.as_str()));
        let log = capture.events_text();
        for withheld in ["refusal", "TOKEN_SENTINEL", "raw body"] {
            assert!(!log.contains(withheld), "{withheld} in {log}");
        }
        peer.finish().await;
    }
}

#[tokio::test]
async fn upload_success_is_not_delivery_and_later_failures_are_partial() {
    for fail_at in [0, 1, 2, 3, 4] {
        let peer = MediaPeer::new(move |_, index| {
            if index == fail_at {
                return (StatusCode::BAD_REQUEST, "secret service error").into_response();
            }
            if index % 2 == 0 {
                json_reply(json!({"id":"987"}))
            } else {
                accepted()
            }
        })
        .await;
        let reply = OutboundReply::with_images("x".repeat(1025), vec![png(), png()]);
        let mut receipt = Receipt::of(&reply);
        let error = driver(&peer.origin)
            .send(&target(), reply, &mut receipt)
            .await
            .expect_err("failure");
        assert_eq!(
            receipt.has_confirmed(),
            fail_at >= 2,
            "failure at {fail_at}: {error}"
        );
        assert_eq!(
            receipt
                .files()
                .iter()
                .filter(|file| **file == Attempt::Confirmed)
                .count(),
            fail_at / 2
        );
        assert_eq!(peer.requests.lock().len(), fail_at + 1, "no retry");
        peer.finish().await;
    }
}

fn encoded_image(bytes: &[u8], encoding: dekopon_broker_protocol::AssetEncoding) -> GeneratedImage {
    use dekopon_broker_protocol::AssetEncoding;
    use dekopon_core::base64::{Engine as _, STANDARD};
    let stored = match encoding {
        AssetEncoding::Identity => bytes.to_vec(),
        AssetEncoding::Base64 => STANDARD.encode(bytes).into_bytes(),
    };
    GeneratedImage::new(
        dekopon_model::asset::DiskBlob::from_bytes(&stored).unwrap(),
        "image/png".to_owned(),
        encoding,
    )
}

#[tokio::test]
async fn identity_and_base64_outputs_at_the_decoded_ceiling_upload_identical_bytes() {
    use dekopon_broker_protocol::AssetEncoding;
    let mut bytes = PNG.to_vec();
    bytes.resize(MAX_IMAGE_BYTES, 0);
    for encoding in [AssetEncoding::Identity, AssetEncoding::Base64] {
        let peer = MediaPeer::new(|_, index| match index {
            0 => json_reply(json!({"id":"987"})),
            1 => accepted(),
            _ => panic!("one upload and one captioned image, never a retry"),
        })
        .await;
        driver(&peer.origin)
            .reply(
                &target(),
                OutboundReply::with_images("answer", vec![encoded_image(&bytes, encoding)]),
            )
            .await
            .unwrap();
        {
            let requests = peer.requests.lock();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].path, "/v25.0/456/media");
            let body = &requests[0].body;
            let start = body
                .windows(PNG.len())
                .position(|part| part == PNG)
                .unwrap();
            assert_eq!(&body[start..start + bytes.len()], bytes);
            assert!(
                body[start + bytes.len()..].starts_with(b"\r\n--"),
                "no extra payload bytes"
            );
            let message: Value = serde_json::from_slice(&requests[1].body).unwrap();
            assert_eq!(message["image"]["caption"], "answer");
        }
        peer.finish().await;
    }
}

const VOICE: &[u8] = include_bytes!("../../../tests/fixtures/media/cat-meow-opus.ogg");
const AUDIO: &[u8] = include_bytes!("../../../tests/fixtures/media/cat-meow.m4a");
const VIDEO: &[u8] = include_bytes!("../../../tests/fixtures/media/cat-gallop.mp4");

fn attachment(label: &str, bytes: &[u8]) -> GeneratedImage {
    GeneratedImage::new(
        dekopon_model::asset::DiskBlob::from_bytes(bytes).unwrap(),
        label.to_owned(),
        dekopon_broker_protocol::AssetEncoding::Identity,
    )
}

#[tokio::test]
async fn whatsapp_audio_and_video_upload_and_send_with_their_message_kind() {
    let mut stereo = VOICE.to_vec();
    stereo[28 + 9] = 2;
    let mut vorbis = VOICE[..27].to_vec();
    vorbis.extend_from_slice(b"\x1e\x01vorbis\0\0\0\0\x01\x80\xbb\0\0");
    vorbis.extend_from_slice(&[0; 12]);
    vorbis.extend_from_slice(&[0xb8, 1]);
    for (label, bytes, filename, kind, voice) in [
        ("audio/ogg", VOICE, "asset-1.ogg", "audio", true),
        ("audio/ogg", &stereo, "asset-1.ogg", "audio", false),
        ("audio/ogg", &vorbis, "asset-1.ogg", "audio", false),
        ("audio/ogg", &VOICE[..46], "asset-1.ogg", "audio", false),
        ("audio/mpeg", VOICE, "asset-1.mp3", "audio", false),
        ("audio/mp4", AUDIO, "asset-1.m4a", "audio", false),
        ("audio/aac", b"aac", "asset-1.aac", "audio", false),
        ("audio/amr", b"#!AMR\n", "asset-1.amr", "audio", false),
        ("video/mp4", VIDEO, "asset-1.mp4", "video", false),
    ] {
        let peer = MediaPeer::new(|_, index| match index {
            0 => json_reply(json!({"id":"987"})),
            1 | 2 => accepted(),
            _ => panic!("no extra request"),
        })
        .await;
        driver(&peer.origin)
            .reply(
                &target(),
                OutboundReply::with_images("Cat media", vec![attachment(label, bytes)]),
            )
            .await
            .expect("upload and message accepted");
        {
            let requests = peer.requests.lock();
            assert_eq!(requests[0].path, "/v25.0/456/media");
            let upload = String::from_utf8_lossy(&requests[0].body);
            assert!(upload.contains(&format!("filename=\"{filename}\"")));
            let mime = if voice {
                "audio/ogg; codecs=opus"
            } else {
                label
            };
            assert!(upload.contains(&format!("Content-Type: {mime}\r\n")));
            assert!(
                requests[0]
                    .body
                    .windows(bytes.len())
                    .any(|part| part == bytes)
            );
            assert_eq!(requests[1].path, "/v25.0/456/messages");
            let sent: Value = serde_json::from_slice(&requests[1].body).unwrap();
            assert_eq!(sent["type"], kind);
            assert_eq!(sent[kind]["id"], "987");
            assert_eq!(sent[kind].get("voice"), voice.then_some(&Value::Bool(true)));
            if kind == "audio" {
                assert_eq!(requests.len(), 3);
                assert!(sent[kind].get("caption").is_none());
                assert_eq!(requests[2].path, "/v25.0/456/messages");
                let text: Value = serde_json::from_slice(&requests[2].body).unwrap();
                assert_eq!(text["text"]["body"], "Cat media");
            } else {
                assert_eq!(requests.len(), 2);
                assert_eq!(sent[kind]["caption"], "Cat media");
            }
        }
        peer.finish().await;
    }
}

#[tokio::test]
async fn whatsapp_gif_and_either_webp_shape_refuse_before_any_requests() {
    use dekopon_agent::attachment::{AttachmentReference, MediaSendRefusal};
    let asset = AttachmentReference::ReplyAttachment(1);
    let accepted =
        "image/png, image/jpeg, audio/ogg, audio/mpeg, audio/mp4, audio/aac, audio/amr, video/mp4";
    let unsupported = MediaSendRefusal::UnsupportedType {
        asset,
        platform: "WhatsApp",
        accepted: accepted.to_owned(),
    };
    let unsupported_text = format!(
        "WhatsApp cannot send attachment 1 with this MIME type. Ask the user for a copy in one of these formats ({accepted})."
    );
    for (label, bytes, reason, expected) in [
        (
            "image/gif",
            &include_bytes!("../../../tests/fixtures/media/cat-gallop-animated.gif")[..],
            MediaSendRefusal::WhatsappGif { asset },
            "WhatsApp has no GIF type. Send a video of it instead: raster convert attachment 1 --format mp4. Without raster, ask the user for an MP4 copy.",
        ),
        (
            "image/webp",
            &include_bytes!("../../../tests/fixtures/media/cat-gallop-animated.webp")[..],
            MediaSendRefusal::WhatsappWebp { asset },
            "WhatsApp cannot send WebP replies. Ask the user for an MP4 copy of attachment 1.",
        ),
        (
            "image/webp",
            &include_bytes!("../../../tests/fixtures/media/cat-siamese-still.webp")[..],
            MediaSendRefusal::WhatsappWebp { asset },
            "WhatsApp cannot send WebP replies. Ask the user for an MP4 copy of attachment 1.",
        ),
        (
            "image/heic",
            HEIC,
            unsupported.clone(),
            unsupported_text.as_str(),
        ),
        ("image/heif", HEIC, unsupported, unsupported_text.as_str()),
    ] {
        let peer = MediaPeer::new(|_, _| panic!("preflight sends nothing")).await;
        let error = driver(&peer.origin)
            .reply(
                &target(),
                OutboundReply::with_images("Cat media", vec![attachment(label, bytes)]),
            )
            .await
            .expect_err("unsupported media refused");
        assert!(matches!(&error, TransportError::MediaSend(actual) if actual == &reason));
        assert_eq!(error.to_string(), expected);
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn oversized_whatsapp_media_names_the_cap_before_any_upload_or_text() {
    use dekopon_agent::attachment::{AttachmentReference, MediaSendRefusal};
    use dekopon_broker_protocol::AssetEncoding;
    let mut bytes = PNG.to_vec();
    bytes.resize(MAX_IMAGE_BYTES + 1, 0);
    for encoding in [AssetEncoding::Identity, AssetEncoding::Base64] {
        let peer = MediaPeer::new(|_, _| panic!("preflight must send nothing")).await;
        let error = driver(&peer.origin)
            .reply(
                &target(),
                OutboundReply::with_images(
                    "x".repeat(MAX_CAPTION_CHARS + 1),
                    vec![png(), encoded_image(&bytes, encoding)],
                ),
            )
            .await
            .expect_err("too large");
        assert!(matches!(
            error,
            TransportError::MediaSend(MediaSendRefusal::WhatsappSize {
                asset: AttachmentReference::ReplyAttachment(2),
                size: 5_000_001,
                limit: 5_000_000,
                ..
            })
        ));
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }

    let peer = MediaPeer::new(|_, _| panic!("oversized MP4 must not reach the peer")).await;
    let mut bytes = VIDEO.to_vec();
    bytes.resize(16_000_001, 0);
    let error = driver(&peer.origin)
        .reply(
            &target(),
            OutboundReply::with_images("clip", vec![attachment("video/mp4", &bytes)]),
        )
        .await
        .expect_err("video over the 16 MB cap");
    assert!(matches!(
        error,
        TransportError::MediaSend(MediaSendRefusal::WhatsappSize {
            asset: AttachmentReference::ReplyAttachment(1),
            size: 16_000_001,
            limit: 16_000_000,
            ..
        })
    ));
    assert_eq!(
        error.to_string(),
        "WhatsApp cannot send attachment 1 (16000001 bytes). The limit for audio and video is 16000000 bytes. Ask for a smaller copy."
    );
    assert!(peer.requests.lock().is_empty());
    peer.finish().await;
}

pub(crate) struct SignedCallback {
    state: WebhookState,
    receiver: dekopon_concurrency::Receiver<QueuedDelivery>,
}
impl SignedCallback {
    pub fn new() -> Self {
        let (state, receiver) = super::tests::state_and_receiver();
        Self { state, receiver }
    }
    pub async fn deliver(&mut self, webhook: &Value) -> InboundMessage {
        let request = super::tests::signed_request(webhook.to_string().as_bytes());
        let response = receive_webhook(State(self.state.clone()), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut delivery = self.receiver.try_recv().expect("signed delivery queued");
        delivery.messages.pop_front().expect("one message")
    }
}

pub(crate) async fn admitted_photo(
    origin: &str,
    mime: &str,
    caption: Option<&str>,
) -> (WhatsappTransport, InboundMessage) {
    admitted(origin, &photo_webhook(mime, caption)).await
}

pub(crate) async fn admitted(origin: &str, webhook: &Value) -> (WhatsappTransport, InboundMessage) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let mut transport = WhatsappTransport::new(
        "wa".to_owned(),
        address,
        "/wa".to_owned(),
        "123".to_owned(),
        "456".to_owned(),
        "v25.0".to_owned(),
        origin.to_owned(),
        "secret".to_owned(),
        "verify".to_owned(),
        "TOKEN_SENTINEL".to_owned(),
    )
    .expect("transport");
    webhook::serve(
        listener,
        transport.router(),
        transport.name.clone(),
        webhook::WEBHOOK_REQUEST_TIMEOUT,
        &mut transport.server,
    );
    let body = webhook.to_string();
    let digest = hmac_sha256(b"secret", body.as_bytes());
    let signature: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let response = credential_client(Duration::from_secs(2))
        .build()
        .expect("webhook client")
        .post(format!("http://{address}/wa"))
        .header("x-hub-signature-256", format!("sha256={signature}"))
        .body(body)
        .send()
        .await
        .expect("webhook");
    assert_eq!(response.status(), StatusCode::OK);
    let TransportEvent::Message(message) = transport.next().await.expect("photo") else {
        panic!("photo message")
    };
    (transport, *message)
}

#[tokio::test]
async fn invalid_image_envelopes_and_unsigned_photos_enqueue_nothing() {
    for case in [
        "unsigned", "scope", "phone", "group", "contact", "self", "reaction",
    ] {
        let (state, mut receiver) = super::tests::state_and_receiver();
        let mut body = photo_webhook("image/png", Some("edit"));
        let value = &mut body["entry"][0]["changes"][0]["value"];
        match case {
            "phone" => value["metadata"]["phone_number_id"] = json!("999"),
            "reaction" => {
                value["messages"][0]["type"] = json!("reaction");
                value["messages"][0]["reaction"] = json!({"message_id":"wamid.x", "emoji":"👍"});
            }
            "group" => value["messages"][0]["group_id"] = json!("group"),
            "contact" => value["contacts"] = json!([{"wa_id":"15550000002"}]),
            "self" => value["metadata"]["display_phone_number"] = json!("+1 555 000 0001"),
            _ => {}
        }
        if case == "scope" {
            body["entry"][0]["id"] = json!("999");
        }
        let body = body.to_string();
        let mut request = super::tests::signed_request(body.as_bytes());
        if case == "unsigned" {
            request.headers_mut().remove("x-hub-signature-256");
        }
        let response = receive_webhook(State(state), request).await;
        assert_eq!(
            response.status(),
            if case == "unsigned" {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::OK
            }
        );
        assert!(receiver.try_recv().is_err(), "{case}");
    }
}

#[tokio::test]
async fn malformed_upload_or_message_success_is_not_delivery() {
    for (case, fate) in [
        ("upload-id", PostFate::Refused),
        ("upload-large", PostFate::Refused),
        ("message-id", PostFate::Unconfirmed),
        ("message-html", PostFate::Unconfirmed),
    ] {
        let peer = MediaPeer::new(move |_, index| match (case, index) {
            ("upload-id", 0) => json_reply(json!({"id":"../invalid"})),
            ("upload-large", 0) => bytes_reply(&vec![b' '; MAX_GRAPH_RESPONSE_BYTES + 1]),
            ("message-id" | "message-html", 0) => json_reply(json!({"id":"987"})),
            ("message-html", 1) => bytes_reply(b"<html><body>Forbidden</body></html>"),
            ("message-id", 1) => json_reply(json!({"messaging_product":"whatsapp","messages":[]})),
            _ => panic!("must not retry malformed acceptance"),
        })
        .await;
        let reply = OutboundReply::with_images("", vec![png()]);
        let mut receipt = Receipt::of(&reply);
        let error = driver(&peer.origin)
            .send(&target(), reply, &mut receipt)
            .await
            .expect_err("not delivery");
        assert_eq!(error.fate(), fate, "{case}: {error}");
        let expected = if case.starts_with("upload") {
            Attempt::Held
        } else {
            Attempt::Unconfirmed
        };
        assert_eq!(receipt.files(), [expected]);
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_stalled_download_times_out_without_exposing_the_signed_url() {
    let peer = MediaPeer::new(|origin, index| match index {
        0 => metadata(origin, "image/png", PNG),
        1 => Response::new(Body::from_stream(futures_util::stream::pending::<
            Result<Vec<u8>, io::Error>,
        >())),
        _ => panic!("no automatic retry"),
    })
    .await;
    let mut driver = driver(&peer.origin);
    driver.http = credential_client(Duration::from_millis(30))
        .build()
        .expect("short deadline client");
    let error = driver
        .fetch(&source("image/png"), 8_000_000)
        .await
        .expect_err("download timeout");
    let debug = format!("{error:?}");
    assert!(matches!(error, TransportError::Request(_)), "{debug}");
    assert!(
        debug.contains("TimedOut") || debug.contains("timeout"),
        "{debug}"
    );
    assert!(
        !debug.contains("URL_SENTINEL") && !debug.contains("TOKEN_SENTINEL"),
        "{debug}"
    );
    assert_eq!(peer.requests.lock().len(), 2);
    drop(peer);
}

#[tokio::test]
async fn a_signed_pdf_document_becomes_one_message_with_one_lazy_asset_and_its_caption() {
    let long = format!("{}.pdf", "é".repeat(100));
    for (caption, filename, text, name) in [
        (
            Some("What is the total?"),
            Some("Q3 invoice.pdf"),
            "What is the total?",
            "Q3 invoice.pdf",
        ),
        (None, None, "", "document.pdf"),
        (None, Some(""), "", "document.pdf"),
        (None, Some("../../etc/pass\u{0}wd.pdf"), "", "passwd.pdf"),
        (None, Some(r"C:\Users\x\..\.."), "", "document.pdf"),
        (None, Some(long.as_str()), "", &long[..128]),
    ] {
        let peer = MediaPeer::new(|_, _| panic!("admission must not call Graph or download")).await;
        let mut document = json!({"id":"789", "mime_type":"application/pdf",
            "sha256":"ignored", "url":"https://evil.invalid/ignored"});
        if let Some(caption) = caption {
            document["caption"] = json!(caption);
        }
        if let Some(filename) = filename {
            document["filename"] = json!(filename);
        }
        let (_transport, message) = admitted(&peer.origin, &document_webhook(document)).await;
        assert_eq!(message.text, text);
        assert_eq!(message.input_refusal, None);
        assert_eq!(message.assets.len(), 1);
        assert_eq!(message.assets[0].name, name);
        assert_eq!(message.assets[0].mime, "application/pdf");
        assert_eq!(message.assets[0].size, None);
        assert_eq!(message.assets[0].source, Some(source("application/pdf")));
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_pdf_is_fetched_through_graph_metadata_then_the_trusted_download_once_each() {
    let mut bytes = PDF.to_vec();
    bytes.resize(MAX_IMAGE_BYTES + 1, b' ');
    let served = bytes.clone();
    let peer = MediaPeer::new(move |origin, index| match index {
        0 => metadata(origin, "application/pdf", &served),
        1 => bytes_reply(&served),
        _ => panic!("one metadata and one download request"),
    })
    .await;
    let fetched = driver(&peer.origin)
        .fetch(&source("application/pdf"), 8 * 1024 * 1024)
        .await
        .expect("PDF over the image limit and within the asset limit downloads");
    assert_eq!(fetched, bytes);
    {
        let requests = peer.requests.lock();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].path, "/v25.0/789?phone_number_id=456");
        assert_eq!(
            requests[1].path,
            "/whatsapp_business/attachments/?mid=789&signed=URL_SENTINEL"
        );
        for request in requests.iter() {
            assert_eq!(request.headers["authorization"], "Bearer TOKEN_SENTINEL");
        }
    }
    peer.finish().await;
}

#[tokio::test]
async fn pdf_fetch_refusals_carry_their_typed_cause_without_the_token_url_or_body() {
    const LIMIT: u64 = 8 * 1024 * 1024;
    for case in [
        "signature",
        "advertised",
        "streamed",
        "not-found",
        "download-refused",
    ] {
        let peer = MediaPeer::new(move |origin, index| match (case, index) {
            ("not-found", 0) => (
                StatusCode::NOT_FOUND,
                "TOKEN_SENTINEL URL_SENTINEL raw body",
            )
                .into_response(),
            ("advertised", 0) => json_reply(json!({"id":"789", "mime_type":"application/pdf",
                "file_size": LIMIT + 1,
                "url":format!("{origin}/whatsapp_business/attachments/?signed=URL_SENTINEL")})),
            (_, 0) => metadata(origin, "application/pdf", PDF),
            ("signature", 1) => bytes_reply(&vec![b'X'; PDF.len()]),
            ("streamed", 1) => bytes_reply(&vec![b'%'; usize::try_from(LIMIT).unwrap() + 1]),
            ("download-refused", 1) => {
                (StatusCode::FORBIDDEN, "TOKEN_SENTINEL raw body").into_response()
            }
            _ => panic!("no request after a refusal"),
        })
        .await;
        let error = driver(&peer.origin)
            .fetch(&source("application/pdf"), LIMIT)
            .await
            .expect_err(case);
        let expected = match case {
            "advertised" | "streamed" => TransportError::AssetTooLarge {
                size: LIMIT + 1,
                limit: LIMIT,
            },
            "signature" => TransportError::AssetRefused {
                cause: MediaRefusal::Signature,
            },
            "not-found" => TransportError::AssetRefused {
                cause: MediaRefusal::Gone,
            },
            _ => TransportError::AssetRefused {
                cause: MediaRefusal::Download { status: 403 },
            },
        };
        assert_eq!(format!("{error:?}"), format!("{expected:?}"), "{case}");
        let debug = format!("{error:?} {error}");
        assert!(
            !debug.contains("TOKEN_SENTINEL")
                && !debug.contains("URL_SENTINEL")
                && !debug.contains("raw body"),
            "{debug}"
        );
        peer.finish().await;
    }
}

#[tokio::test]
async fn an_unreadable_signed_document_is_marked_for_refusal_and_never_fetched() {
    for case in ["archive", "media-id", "no-mime", "caption"] {
        let peer = MediaPeer::new(|_, _| panic!("a refused document is never fetched")).await;
        let mut document = json!({"id":"789", "mime_type":"application/pdf", "filename":"a.pdf"});
        match case {
            "archive" => document["mime_type"] = json!("application/zip"),
            "media-id" => document["id"] = json!("../trap?token"),
            "no-mime" => document = json!({"id":"789"}),
            _ => document["caption"] = json!(32),
        }
        let (_transport, message) = admitted(&peer.origin, &document_webhook(document)).await;
        assert_eq!(
            message.input_refusal,
            Some(InputRefusal::Unsupported),
            "{case}"
        );
        assert!(message.assets.is_empty(), "{case}");
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_signed_location_or_contact_card_becomes_one_message_holding_its_values() {
    for (kind, content, text) in [
        (
            "location",
            json!({"latitude":37.483307, "longitude":-122.148981, "name":"Example Cafe",
                "address":"1 Example Way, Springfield", "url":"https://example.invalid/cafe"}),
            "Shared location: latitude 37.483307, longitude -122.148981\n\
             Name: Example Cafe\n\
             Address: 1 Example Way, Springfield",
        ),
        (
            "location",
            json!({"latitude":-33, "longitude":151.25, "name":"", "address":null}),
            "Shared location: latitude -33, longitude 151.25",
        ),
        (
            "contacts",
            json!([
                {"name":{"formatted_name":"Ada Example", "first_name":"Ada"},
                 "phones":[{"phone":"+1 (555) 000-0002", "wa_id":"15550000002", "type":"CELL"},
                           {"phone":"+1 555 000 0003", "type":"HOME"}]},
                {"name":{"formatted_name":"Grace Sample"}, "phones":[{"phone":"+44 20 7946 0000"}]}
            ]),
            "Shared contact: Ada Example (phone: +1 (555) 000-0002, +1 555 000 0003)\n\
             Shared contact: Grace Sample (phone: +44 20 7946 0000)",
        ),
        (
            "contacts",
            json!([{"name":{"formatted_name":"Ada Example"}}, {"phones":[{"phone":"+1 555 000 0003"}]}]),
            "Shared contact: Ada Example (no phone number)\n\
             Shared contact: no name (phone: +1 555 000 0003)",
        ),
    ] {
        let (state, mut receiver) = super::tests::state_and_receiver();
        let body = message_webhook(kind, content).to_string();
        let response =
            receive_webhook(State(state), super::tests::signed_request(body.as_bytes())).await;
        assert_eq!(response.status(), StatusCode::OK);
        let delivery = receiver.try_recv().expect("enqueued");
        let [message] = delivery.messages.as_slices().0 else {
            panic!("one message");
        };
        assert_eq!(message.text, text);
        assert_eq!(message.input_refusal, None);
        assert!(message.assets.is_empty());
    }
}

#[tokio::test]
async fn an_unhandled_message_kind_or_refused_image_is_marked_for_refusal_and_never_fetched() {
    for (kind, body) in [
        (
            "sticker",
            json!({"id":"../trap?token", "mime_type":"image/webp"}),
        ),
        ("sticker", json!({"id":"789", "mime_type":"image/svg+xml"})),
        ("location", json!({"latitude":1.5, "name":"Example Cafe"})),
        ("location", json!("1.5, 2.5")),
        ("contacts", json!([])),
        ("contacts", json!({"name":{"formatted_name":"A"}})),
        (
            "interactive",
            json!({"type":"button_reply", "button_reply":{"id":"yes", "title":"Yes"}}),
        ),
        ("button", json!({"payload":"yes", "text":"Yes"})),
        ("image", json!({"id":"789", "mime_type":"image/svg+xml"})),
        ("image", json!({"id":"789", "mime_type":"image/gif"})),
        (
            "image",
            json!({"id":"../trap?token", "mime_type":"image/png"}),
        ),
        (
            "image",
            json!({"id":"789", "mime_type":"image/png", "caption":32}),
        ),
    ] {
        let peer = MediaPeer::new(|_, _| panic!("a refused message is never fetched")).await;
        let (_transport, message) = admitted(&peer.origin, &message_webhook(kind, body)).await;
        assert_eq!(
            message.input_refusal,
            Some(InputRefusal::Unsupported),
            "{kind}"
        );
        assert!(message.assets.is_empty(), "{kind}");
        assert_eq!(message.text, "", "{kind}");
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_whatsapp_footer_that_outgrows_the_caption_leaves_the_answer_on_the_image() {
    let peer = MediaPeer::new(|_, index| {
        if index == 0 {
            json_reply(json!({"id":"987"}))
        } else {
            accepted()
        }
    })
    .await;
    let text = "🐈".repeat(1020);
    driver(&peer.origin)
        .reply(
            &target(),
            OutboundReply::with_images(&text, vec![png()]).with_footer(Some(
                crate::progress::Footer::new(&["model-a".into()], 1, Duration::from_secs(7)),
            )),
        )
        .await
        .unwrap();
    {
        let requests = peer.requests.lock();
        assert_eq!(requests.len(), 3);
        let image: Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(image["type"], "image");
        assert_eq!(image["image"], json!({"id":"987","caption":text}));
        let footer: Value = serde_json::from_slice(&requests[2].body).unwrap();
        assert_eq!(footer["type"], "text");
        assert_eq!(footer["text"]["body"], "_model-a · 1 step · 7 s_");
    }
    peer.finish().await;
}
