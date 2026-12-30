use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn unauthorized_and_unrouted_whatsapp_photos_fetch_nothing() {
    use crate::transport::whatsapp::tests_media::{MediaPeer, admitted_photo};
    for (routed, mime) in [
        (true, "image/png"),
        (false, "image/png"),
        (true, "image/heic"),
        (false, "image/heic"),
    ] {
        let peer = MediaPeer::new(|_, _| {
            panic!("denied or unrouted photo must fetch no metadata or bytes")
        })
        .await;
        let (transport, inbound) = admitted_photo(&peer.origin, mime, None).await;
        assert_eq!(inbound.assets.len(), 1);
        let directory = temporary();
        let (broker, mut observed) = stub_broker(
            directory.path(),
            if routed {
                vec![ResponseEnvelope::capabilities(
                    Vec::new(),
                    Vec::new(),
                    BTreeMap::new(),
                )]
            } else {
                Vec::new()
            },
        )
        .await;
        let models = ModelScript::forbidden();
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .expect("unique")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        if routed {
            let mut route = route(model_config());
            route.transport = "wa".to_owned();
            run_session(runner, route, inbound, Arc::new(RecordingDriver::default())).await;
            assert!(matches!(
                observed.recv().await.expect("auth check").request,
                BrokerRequest::Capabilities { .. }
            ));
        } else {
            let routes = Arc::new(RoutingTable::default());
            let mut dispatcher = Dispatcher::new(&runner, &routes);
            dispatcher.dispatch(&[], inbound);
            assert!(dispatcher.sessions.is_empty());
            assert!(observed.try_recv().is_err());
        }
        assert_eq!(models.requests(), 0);
        assert!(peer.requests.lock().is_empty());
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_whatsapp_heic_or_heif_upload_resolves_to_an_original_chat_asset() {
    use crate::transport::whatsapp::tests_media::{
        HEIC, MediaPeer, admitted, bytes_reply, document_webhook, metadata, photo_webhook,
    };
    use dekopon_agent::attachment::ChatAssetSource as _;

    for (mime, file) in [("image/heic", "photo.heic"), ("image/heif", "photo.heif")] {
        for webhook in [
            photo_webhook(mime, Some("Convert this")),
            document_webhook(
                json!({"id":"789", "mime_type":mime, "caption":"Convert this",
                "filename":format!("../../{file}")}),
            ),
        ] {
            let peer = MediaPeer::new(move |origin, index| match index {
                0 => metadata(origin, mime, HEIC),
                1 => bytes_reply(HEIC),
                _ => panic!("one metadata and one download request"),
            })
            .await;
            let (transport, inbound) = admitted(&peer.origin, &webhook).await;
            assert_eq!(inbound.input_refusal, None);
            assert_eq!(inbound.text, "Convert this");
            assert_eq!(inbound.assets.len(), 1);
            assert_eq!(inbound.assets[0].name, file);
            assert!(peer.requests.lock().is_empty(), "admission must be lazy");

            let store = Arc::new(asset_store());
            let key = private_conversation_key("wa", "one", "drn:whatsapp:number::15550000001");
            let access = AssetAccess::one_shot(key, String::new());
            let registered = store.assets_for_access(&access, inbound.assets, Instant::now());
            let [id] = registered.arrived[..] else {
                panic!("one registered asset");
            };
            let assets = SessionAssets::new(
                store,
                access,
                transport.asset_fetcher(),
                tokio::runtime::Handle::current(),
                asset::NativeInputs {
                    images: false,
                    documents: true,
                    audio: crate::asset::AudioFormats::NONE,
                    listener: crate::asset::AudioFormats::NONE,
                },
            );
            let input = assets
                .resolve_input(id)
                .await
                .expect("provider reads original");
            assert_eq!(input.row.id, id);
            assert_eq!(input.row.origin, "chat");
            assert_eq!(input.row.content_type, mime);
            assert_eq!(input.row.bytes, Some(HEIC.len() as u64));
            assert_eq!(input.blob.read().unwrap(), HEIC);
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
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whatsapp_sticker_or_webp_photo_is_fetched_only_when_the_model_opens_it() {
    use crate::transport::whatsapp::tests_media::{
        MediaPeer, admitted, bytes_reply, message_webhook, metadata, photo_webhook,
    };
    const STILL: &[u8] = include_bytes!("../../tests/fixtures/media/cat-siamese-still.webp");
    const ANIMATED: &[u8] = include_bytes!("../../tests/fixtures/media/cat-gallop-animated.webp");
    for (webhook, name, text, bytes) in [
        (
            message_webhook(
                "sticker",
                json!({"id":"789", "mime_type":"image/webp", "sha256":"ignored", "animated":true}),
            ),
            "sticker.webp",
            "",
            ANIMATED,
        ),
        (
            photo_webhook("image/webp", Some("What breed?")),
            "photo.webp",
            "What breed?",
            STILL,
        ),
    ] {
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, "image/webp", bytes),
            1 => bytes_reply(bytes),
            _ => panic!("one metadata and one download request"),
        })
        .await;
        let (transport, upload) = admitted(&peer.origin, &webhook).await;
        assert_eq!(upload.input_refusal, None, "{name}");
        assert_eq!(upload.text, text, "{name}");
        let [asset] = upload.assets.as_slice() else {
            panic!("{name}: one asset");
        };
        assert_eq!(
            (asset.name.as_str(), asset.mime.as_str()),
            (name, "image/webp")
        );
        assert!(peer.requests.lock().is_empty(), "admission must be lazy");

        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let models = ModelScript::new([
            answer("Received."),
            fetch_asset_call(1),
            answer("It is a cat."),
        ]);
        models.capture_images.store(true, Ordering::SeqCst);
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        let mut model = model_config();
        if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
            *modalities = vec![crate::config::Modality::Image];
        }
        let mut route = persistent_route(model, window());
        route.transport = "wa".to_owned();
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            upload,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert!(
            models
                .prompt(0)
                .iter()
                .any(|(role, text)| role == "user" && text.contains(name)),
            "{name}"
        );
        assert!(peer.requests.lock().is_empty(), "{name}: nobody opened it");

        let (_, question) = admitted(
            &peer.origin,
            &message_webhook("text", json!({"body":"What is in it?"})),
        )
        .await;
        run_session(
            runner,
            route,
            question,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(*models.image_bytes.lock(), [bytes], "{name}");
        assert_eq!(
            driver.replies().last().map(String::as_str),
            Some("It is a cat.")
        );
        assert_eq!(peer.requests.lock().len(), 2, "{name}");
        peer.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whatsapp_documents_reach_the_model_on_demand_with_a_caption_or_follow_up() {
    use crate::transport::whatsapp::tests_media::PDF;
    for (name, mime, bytes) in [
        ("invoice.pdf", "application/pdf", PDF),
        (
            "invoice.doc",
            "application/msword",
            include_bytes!("../../tests/fixtures/media/invoice.doc"),
        ),
        (
            "invoice.docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            include_bytes!("../../tests/fixtures/media/invoice.docx"),
        ),
        (
            "invoice.xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            include_bytes!("../../tests/fixtures/media/invoice.xlsx"),
        ),
        (
            "invoice.pptx",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            include_bytes!("../../tests/fixtures/media/invoice.pptx"),
        ),
        (
            "invoice.rtf",
            "application/rtf",
            br"{\rtf1 Invoice total: 4217.50}",
        ),
        (
            "invoice.csv",
            "text/csv",
            b"item,total\r\ninvoice,4217.50\r\n",
        ),
        ("invoice.txt", "text/plain", b"Invoice total: 4217.50\n"),
    ] {
        check_whatsapp_document(name, mime, bytes).await;
    }
}

async fn check_whatsapp_document(name: &str, mime: &'static str, bytes: &'static [u8]) {
    use crate::transport::whatsapp::tests_media::{
        MediaPeer, admitted, bytes_reply, document_webhook, message_webhook, metadata,
    };
    const QUESTION: &str = "What is the total?";
    for captioned in [true, false] {
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, mime, bytes),
            1 => bytes_reply(bytes),
            _ => panic!("one metadata and one download request"),
        })
        .await;
        let mut document = json!({"id":"789", "mime_type":mime, "filename":name});
        if captioned {
            document["caption"] = json!(QUESTION);
        }
        let (transport, upload) = admitted(&peer.origin, &document_webhook(document)).await;
        assert_eq!(upload.input_refusal, None, "{name}");
        assert_eq!(upload.text, if captioned { QUESTION } else { "" });
        assert!(peer.requests.lock().is_empty());
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let models = ModelScript::new(if captioned {
            vec![fetch_asset_call(1), answer("The total is 4,217.50.")]
        } else {
            vec![
                answer("Received."),
                fetch_asset_call(1),
                answer("The total is 4,217.50."),
            ]
        });
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        let mut route = persistent_route(model_config(), window());
        route.transport = "wa".to_owned();
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            upload,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        if !captioned {
            assert!(
                peer.requests.lock().is_empty(),
                "fetch waits for the question"
            );
            let (_, question) = admitted(
                &peer.origin,
                &message_webhook("text", json!({"body":QUESTION})),
            )
            .await;
            run_session(
                Arc::clone(&runner),
                route,
                question,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let read = models.requests() - 1;
        assert!(
            models.prompt(read - 1).iter().any(|(role, text)| {
                role == "user" && text.contains(QUESTION) && text.contains(name)
            }),
            "{name} captioned={captioned}"
        );
        if mime.starts_with("text/") {
            assert_eq!(tool_message(&models, read).as_bytes(), bytes, "{name}");
            assert!(model_files(&models, read).is_empty());
        } else {
            assert_eq!(
                model_files(&models, read),
                [(name.to_owned(), mime.to_owned(), bytes.to_vec())]
            );
            assert!(tool_message(&models, read).contains("follows in the next message"));
        }
        assert_eq!(
            driver.replies().last().map(String::as_str),
            Some("The total is 4,217.50.")
        );
        assert_eq!(peer.requests.lock().len(), 2);
        peer.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whatsapp_document_fetch_refusal_tells_the_model_its_cause_and_sends_no_file() {
    use crate::transport::whatsapp::tests_media::{
        MediaPeer, PDF, admitted, bytes_reply, document_webhook, json_reply, metadata,
    };
    use axum::{http::StatusCode, response::IntoResponse as _};
    const LIMIT: usize = dekopon_model::asset::MAX_ATTACHMENT_BYTES;
    for (case, mime, requests, expected) in [
        (
            "advertised",
            "application/msword",
            1,
            "The gateway cannot read chat-asset:1. It is at least 104857601 bytes, over the 104857600 byte limit. Ask for a smaller copy or an extract from the original.",
        ),
        (
            "streamed",
            "text/csv",
            2,
            "The gateway cannot read chat-asset:1. It is at least 104857601 bytes, over the 104857600 byte limit. Ask for a smaller copy or an extract from the original.",
        ),
        (
            "signature",
            "application/pdf",
            2,
            "chat-asset:1 cannot be opened: the downloaded file is not the type it was sent as.",
        ),
        (
            "not-found",
            "application/pdf",
            1,
            "chat-asset:1 is unavailable: platform-gone: the platform no longer allows this attachment to be downloaded.",
        ),
        (
            "download-refused",
            "application/pdf",
            2,
            "chat-asset:1 could not be downloaded: WhatsApp answered HTTP 403.",
        ),
    ] {
        let peer = MediaPeer::new(move |origin, index| match (case, index) {
            ("advertised", 0) => json_reply(json!({"id":"789", "mime_type":mime,
                "file_size": LIMIT + 1,
                "url": format!("{origin}/whatsapp_business/attachments/?signed=URL_SENTINEL")})),
            ("not-found", 0) => (StatusCode::NOT_FOUND, "raw body").into_response(),
            (_, 0) => metadata(origin, mime, PDF),
            ("streamed", 1) => bytes_reply(&vec![b'%'; LIMIT + 1]),
            ("signature", 1) => bytes_reply(&vec![b'X'; PDF.len()]),
            ("download-refused", 1) => (StatusCode::FORBIDDEN, "raw body").into_response(),
            _ => panic!("no request after a refusal"),
        })
        .await;
        let document = json!({"id":"789", "mime_type":mime, "caption":"Total?"});
        let (transport, upload) = admitted(&peer.origin, &document_webhook(document)).await;
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([fetch_asset_call(1), answer("I could not read it.")]);
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        let mut route = route(model_config());
        route.transport = "wa".to_owned();
        run_session(runner, route, upload, Arc::new(RecordingDriver::default())).await;
        assert_eq!(tool_message(&models, 1), expected, "{case}");
        assert!(model_files(&models, 1).is_empty(), "{case}");
        assert_eq!(peer.requests.lock().len(), requests, "{case}");
        peer.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsupported_whatsapp_message_gets_one_refusal_only_when_routed() {
    use crate::transport::whatsapp::tests_media::{MediaPeer, admitted, message_webhook};
    let cases = [
        (
            "document",
            json!({"id":"789", "mime_type":"text/html", "filename":"invoice.doc", "caption":"read"}),
        ),
        (
            "interactive",
            json!({"type":"button_reply", "button_reply":{"id":"yes", "title":"Yes"}}),
        ),
        (
            "image",
            json!({"id":"789", "mime_type":"image/svg+xml", "caption":"edit"}),
        ),
        (
            "image",
            json!({"id":"789", "mime_type":"image/gif", "caption":"edit"}),
        ),
    ];
    for (kind, body) in cases {
        for routed in [true, false] {
            let peer = MediaPeer::new(|_, _| panic!("a refused message is never fetched")).await;
            let (_transport, message) =
                admitted(&peer.origin, &message_webhook(kind, body.clone())).await;
            let directory = temporary();
            let mut doc = document(directory.path());
            doc["transports"][0] = json!({
                "name": "wa", "kind": "whatsappCloudApi", "appSecretEnv": "APP",
                "verifyTokenEnv": "VERIFY", "accessTokenEnv": "ACCESS", "bind": "127.0.0.1:9080",
                "callbackPath": "/wa", "wabaId": "123", "phoneNumberId": "456",
                "graphApiVersion": "v25.0"
            });
            doc["routes"] = json!({"/whatsapp/wa/dm": doc["routes"]["/fauxlack/dev/dm"]});
            let routes = if routed {
                let config = resolved(directory.path(), &doc).await;
                Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap())
            } else {
                Arc::new(RoutingTable::default())
            };
            let (broker, mut observed) = stub_broker(directory.path(), Vec::new()).await;
            let models = ModelScript::forbidden();
            let runner = runner(broker, Arc::clone(&models), 4);
            let driver = Arc::new(RecordingDriver::default());
            let drivers =
                BTreeMap::from([("wa".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
            let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
            dispatcher.dispatch(&[], message);
            while dispatcher.sessions.join_next().await.is_some() {}
            assert_eq!(
                driver.replies(),
                if routed {
                    vec![
                        "Please resend as text, a voice note or other audio, a video, a PNG, JPEG, WebP, HEIC or HEIF image, a sticker, a location, a contact card, or a PDF, DOC, DOCX, XLSX, PPTX, RTF, CSV or TXT file."
                            .to_owned(),
                    ]
                } else {
                    Vec::new()
                },
                "{kind} {body} routed={routed}"
            );
            assert_eq!(models.requests(), 0);
            assert!(observed.try_recv().is_err());
            peer.finish().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whatsapp_asset_numbers_cannot_cross_conversations_or_retired_generations() {
    use crate::transport::whatsapp::tests_media::{MediaPeer, admitted_photo};
    use dekopon_agent::attachment::ChatAssetSource as _;
    let peer = MediaPeer::new(|_, _| panic!("invalid scope cannot start media fetch")).await;
    let (transport, inbound) = admitted_photo(&peer.origin, "image/png", None).await;
    let store = Arc::new(asset_store());
    let conversations = ConversationStore::new(8);
    let key = private_conversation_key("wa", "one", "drn:whatsapp:number::15550000001");
    let seed = begin_owned(
        &conversations,
        &key,
        &granted(&["gpt-image.edit"]),
        Instant::now(),
    );
    let registered = store.assets_for_access(&seed.assets, inbound.assets, Instant::now());
    assert_eq!(registered.arrived, vec![1]);
    let accesses = [
        AssetAccess::one_shot(
            private_conversation_key("wa", "other", "drn:whatsapp:number::15550000001"),
            String::new(),
        ),
        seed.assets.clone(),
    ];
    assert!(
        !conversations.remove(&key, crate::conversation::EvictionReason::GrantChanged),
        "pending-only state is retired but has no committed history"
    );
    for access in accesses {
        let assets = SessionAssets::new(
            Arc::clone(&store),
            access,
            transport.asset_fetcher(),
            tokio::runtime::Handle::current(),
            asset::NativeInputs::ALL,
        );
        assert!(assets.resolve_input(1).await.is_err());
    }
    assert!(peer.requests.lock().is_empty());
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_mp4_delivers_on_empty_text_but_not_when_the_model_fails_before_reply() {
    for fail in [false, true] {
        let directory = temporary();
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(upper_proposal("create")),
                asset_response(b"mp4\0frames", "video/mp4"),
                plain_response(upper_proposal("send")),
                queued_response(1),
            ],
        )
        .await;
        let models = ModelScript::scripted([
            Some(script_call("probe upper --text create")),
            Some(script_call("probe upper --text send")),
            (!fail).then(|| answer("")),
        ]);
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner(broker, models, 4),
            route(model_config()),
            message("make a file"),
            Arc::<RecordingDriver>::clone(&driver),
        )
        .await;
        assert_eq!(
            driver.image_bytes(),
            if fail { vec![vec![]] } else { vec![vec![10]] }
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whatsapp_gif_and_webp_refusals_reach_the_agent_before_the_final_reply() {
    use crate::transport::whatsapp::tests_media::{MediaPeer, accepted, admitted, message_webhook};
    for (mime, bytes, refusal) in [
        (
            "image/gif",
            &include_bytes!("../../tests/fixtures/media/cat-gallop-animated.gif")[..],
            "WhatsApp has no GIF type. Send a video of it instead: raster convert chat-asset:1 --format mp4. Without raster, ask the user for an MP4 copy.",
        ),
        (
            "image/webp",
            &include_bytes!("../../tests/fixtures/media/cat-gallop-animated.webp")[..],
            "WhatsApp cannot send WebP replies. Ask the user for an MP4 copy of chat-asset:1.",
        ),
    ] {
        let peer = MediaPeer::new(|_, _| accepted()).await;
        let (transport, message) = admitted(
            &peer.origin,
            &message_webhook("text", json!({"body":"Send the cat"})),
        )
        .await;
        let directory = temporary();
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(upper_proposal("create")),
                asset_response(bytes, mime),
                plain_response(upper_proposal("send")),
                queued_response(1),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("probe upper --text create"),
            script_call("probe upper --text send"),
            answer("Please send an MP4 copy."),
        ]);
        let mut route = route(model_config());
        route.transport = "wa".to_owned();
        route
            .indicators
            .insert(message.conversation.kind, Arc::default());
        run_session(
            runner(broker, Arc::clone(&models), 4),
            route,
            message,
            transport.driver(),
        )
        .await;
        assert!(
            tool_message(&models, 2).lines().any(|line| line
                == format!("[gateway: chat-asset:1 was not added to the reply: {refusal}]"))
        );
        {
            let requests = peer.requests.lock();
            let [typing, request] = requests.as_slice() else {
                panic!("only typing and the text reply should reach WhatsApp");
            };
            let status: Value = serde_json::from_slice(&typing.body).unwrap();
            assert_eq!(status["typing_indicator"]["type"], "text");
            assert_eq!(request.path, "/v25.0/456/messages");
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["type"], "text");
            assert_eq!(
                body["text"]["body"]
                    .as_str()
                    .and_then(|text| text.lines().next()),
                Some("Please send an MP4 copy.")
            );
        }
        peer.finish().await;
    }
}
