use super::*;

#[test]
fn spool_spans_never_record_payload_or_paths() {
    use dekopon_model::asset::DiskBlob;
    let (capture, _guard) = capture_spans();
    let session = tracing::info_span!("gateway.session");
    let blob = session.in_scope(|| DiskBlob::from_bytes(b"secret pixel sentinel").expect("spool"));
    assert_eq!(blob.read().expect("read"), b"secret pixel sentinel");
    drop(blob);
    let text = capture.text();
    for operation in ["write", "read", "cleanup"] {
        assert!(
            text.contains(&format!("operation=\"{operation}\"")),
            "{text}"
        );
    }
    assert!(
        text.contains("bytes=21")
            && text.contains("duration_ms=")
            && text.contains("outcome=\"succeeded\""),
        "{text}"
    );
    assert!(
        !text.contains("secret pixel sentinel") && !text.contains("dekopon-assets-"),
        "{text}"
    );
}

#[test]
fn retained_asset_does_not_hold_its_session_span_open() {
    use dekopon_model::asset::DiskBlob;
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("asset-retention-test")))
        .set_default();

    let message = tracing::info_span!("gateway.message");
    let session = tracing::info_span!(parent: &message, "gateway.session");
    let retained = session.in_scope(|| DiskBlob::from_bytes(b"retained pixels").expect("spool"));
    drop(session);
    drop(message);
    provider.force_flush().unwrap();

    {
        let spans = exported.0.lock();
        for name in ["gateway.message", "gateway.session"] {
            assert!(
                spans.iter().any(|span| span.name == name),
                "{name} waited on the retained asset"
            );
        }
    }
    drop(retained);
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn whatsapp_upload_and_send_spans_remain_children_of_the_message() {
    use crate::transport::whatsapp::tests_media::{
        MediaPeer, PNG, accepted, admitted_photo, json_reply,
    };
    use tracing::Instrument as _;
    let (capture, _guard) = capture_spans();
    let peer = MediaPeer::new(|_, index| match index {
        0 => json_reply(json!({"id": "987"})),
        1 => accepted(),
        _ => panic!("no retry"),
    })
    .await;
    let (transport, inbound) = admitted_photo(&peer.origin, "image/png", None).await;
    let parent = tracing::info_span!("gateway.message");
    let image = parent.in_scope(|| GeneratedImage::from_png(PNG.to_vec()).expect("spool"));
    transport
        .driver()
        .reply(
            &inbound.reply,
            OutboundReply::with_images("edited", vec![image]),
        )
        .instrument(parent)
        .await
        .expect("complete delivery");
    let text = capture.text();
    for name in ["whatsapp.image_upload", "whatsapp.image_send"] {
        assert!(capture.span_parents().iter().any(|(span, parent)| *span == name && parent.as_deref() == Some("gateway.message")), "{text}");
    }
    assert!(
        text.contains("outcome=\"accepted\"") && text.contains("duration_ms="),
        "{text}"
    );
    assert!(
        !text.contains(&STANDARD.encode(PNG)) && !text.contains("dekopon-assets-"),
        "{text}"
    );
    peer.finish().await;
}

async fn answer_once(message: InboundMessage) {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    run_settled(
        runner(broker, ModelScript::new([answer("answered")]), 4),
        route(model_config()),
        message,
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
}

async fn assert_trace_opens_at_receipt(
    capture: &dekopon_test_support::CaptureLayer,
    message: InboundMessage,
    kind: &str,
    message_id: &str,
) {
    assert_eq!(message.message_id.to_string(), message_id);
    answer_once(message).await;
    let received = capture
        .spans()
        .into_iter()
        .filter(|(name, _)| *name == "transport.receive")
        .map(|(_, fields)| fields)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        received.contains(&format!("transport.kind={kind}")),
        "{received}"
    );
    assert!(
        received.contains(&format!("message.id=\"{message_id}\"")),
        "{received}"
    );
    let parents = capture.span_parents();
    let gateway = parents
        .iter()
        .find(|(name, _)| *name == "gateway.message")
        .expect("the session opened gateway.message");
    assert_eq!(
        gateway.1.as_deref(),
        Some("transport.receive"),
        "gateway.message opened a trace of its own instead of nesting under the receipt: {parents:?}"
    );
}

pub(super) fn dispatched_runtime(dispatch: &tracing::Dispatch) -> tokio::runtime::Runtime {
    let worker = dispatch.clone();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(move || std::mem::forget(tracing::dispatcher::set_default(&worker)))
        .build()
        .expect("test runtime")
}

#[test]
fn a_queued_message_links_the_message_that_held_it() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("queued-link-test"))),
    );
    let runtime = dispatched_runtime(&dispatch);
    let _subscriber = tracing::dispatcher::set_default(&dispatch);
    runtime.block_on(async {
        let directory = temporary();
        let (broker, _observed) = stub_broker(
            directory.path(),
            vec![
                ResponseEnvelope::capabilities(
                    vec![capability("cli-probe.upper")],
                    Vec::new(),
                    BTreeMap::new(),
                ),
                ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
            ],
        )
        .await;
        let model = BlockedModel::new("first turn");
        let runner = runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        );
        let owner = Arc::clone(&runner.thread_owner);
        let driver = Arc::new(RecordingDriver::default());
        let running = tokio::spawn(
            run_session(
                Arc::clone(&runner),
                route(model_config()),
                message("first"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .with_current_subscriber(),
        );
        model.wait_until_entered().await;
        run_session(
            runner,
            route(model_config()),
            message_from("drn:tel:number::999", "second"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        model.release();
        running.await.expect("both turns finish");
        owner.drain().await;
        provider.force_flush().unwrap();

        let mut messages = exported
            .0
            .lock()
            .iter()
            .filter(|span| span.name == "gateway.message")
            .cloned()
            .collect::<Vec<_>>();
        messages.sort_by_key(|span| span.start_time);
        let messages = messages
            .iter()
            .map(|span| {
                let outcome = span
                    .attributes
                    .iter()
                    .find(|attribute| attribute.key.as_str() == "outcome")
                    .map(|attribute| attribute.value.to_string());
                (span.span_context.clone(), outcome, span.links.links.clone())
            })
            .collect::<Vec<_>>();
        let [
            (held, _, _),
            (queued, Some(queued_outcome), _),
            (followed, _, links),
        ] = messages.as_slice()
        else {
            panic!("three gateway.message spans: {messages:?}");
        };
        assert_eq!(queued_outcome, "queued");
        assert_ne!(queued.trace_id(), held.trace_id());
        assert_ne!(followed.trace_id(), held.trace_id());
        assert!(
            links
                .iter()
                .any(|link| link.span_context.span_id() == held.span_id()
                    && link.span_context.trace_id() == held.trace_id()),
            "the dequeued message links the turn it waited behind: {links:?}"
        );
        provider.shutdown().unwrap();
    });
}

#[tokio::test]
async fn a_stopped_turn_marks_its_stop_reply_delivered_as_cancelled() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let model = ModelScript::new([script_call("sleep 300")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&model), 4);
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        message("stop me"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    while model.requests() == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("the stopped turn finishes")
        .expect("session task finishes");
    assert_eq!(driver.replies(), [crate::session::STOPPED_REPLY]);
    let delivered = capture.events_where(
        "dekopon_gatewayd::audit",
        &[("audit.event", "reply.delivered")],
    );
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].field("outcome"), Some("cancelled"));
    assert_eq!(delivered[0].parent(), Some("gateway.session"));
}

#[tokio::test]
async fn a_failed_message_exports_an_error_status_and_an_answered_one_none() {
    use opentelemetry::trace::{Status, TracerProvider as _};
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-status-test")))
        .set_default();

    answer_once(message("answer this")).await;
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let driver = Arc::new(RecordingDriver::default());
    run_settled(
        runner(broker, ModelScript::new([]), 4),
        route(model_config()),
        message("fail this"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), vec![FAILURE_REPLY.to_owned()]);
    provider.force_flush().unwrap();

    let spans = exported.0.lock().clone();
    let statuses = spans
        .iter()
        .filter(|span| span.name == "gateway.message")
        .map(|span| span.status.clone())
        .collect::<Vec<_>>();
    assert_eq!(statuses, [Status::Unset, Status::error("")]);
    let delivered = spans
        .iter()
        .filter(|span| span.name == "gateway.session")
        .map(|span| {
            span.events
                .iter()
                .filter(|event| event.name == "reply.delivered")
                .flat_map(|event| &event.attributes)
                .filter(|attribute| attribute.key.as_str() == "outcome")
                .map(|attribute| attribute.value.to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(delivered, [["answered"], ["failed"]]);
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn gateway_session_exports_the_configured_agent_invocation_under_the_message() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("agent-invocation-test")))
        .set_default();

    answer_once(message("identify this invocation")).await;
    provider.force_flush().unwrap();

    {
        let spans = exported.0.lock();
        let invocation = spans
            .iter()
            .find(|span| span.name == "gateway.session")
            .expect("agent invocation span exported");
        let attribute = |key: &str| {
            invocation
                .attributes
                .iter()
                .find(|item| item.key.as_str() == key)
                .map(|item| item.value.to_string())
        };
        assert_eq!(attribute("gen_ai.agent.name").as_deref(), Some("reviewer"));
        assert_eq!(
            attribute("gen_ai.operation.name").as_deref(),
            Some("invoke_agent")
        );

        let message = spans
            .iter()
            .find(|span| span.name == "gateway.message")
            .expect("gateway message span exported");
        assert_eq!(invocation.parent_span_id, message.span_context.span_id());
        assert_eq!(
            invocation.span_context.trace_id(),
            message.span_context.trace_id()
        );
    }

    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_slack_envelope_opens_its_trace_before_it_is_acknowledged() {
    let (capture, _subscriber) = capture_spans();
    let socket = spawn_socket_mock(vec![events_envelope(
        "envelope-traced",
        direct_message("u9xyz", "1700000000.000042", "a real question"),
    )]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");

    let message = next_message(&mut transport).await;
    assert_trace_opens_at_receipt(&capture, message, "slack", "1700000000.000042").await;
}

#[tokio::test]
async fn a_telegram_poll_item_opens_its_trace_before_the_offset_advances() {
    let (capture, _subscriber) = capture_spans();
    let http = spawn_http_mock(telegram_handler(vec![json!({
        "update_id": 900,
        "message": telegram_message(16034700182_i64, false, 77, "a person asked this")
    })]));
    let mut transport = telegram(&http.base);
    transport
        .connect()
        .await
        .expect("telegram transport connects");

    let message = next_message(&mut transport).await;
    assert_trace_opens_at_receipt(&capture, message, "telegram", "77").await;
}

#[tokio::test]
async fn a_discord_gateway_event_opens_its_trace_before_the_payload_is_read() {
    let (capture, _subscriber) = capture_spans();
    let mut event = discord_message(
        DISCORD_MESSAGE,
        DISCORD_CHANNEL,
        Some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        "a real question",
    );
    event["mentions"] = json!([{"id": DISCORD_BOT, "username": "dekopon"}]);
    let socket =
        spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    let mut transport = discord(&http.base);
    transport
        .connect()
        .await
        .expect("Discord transport connects");

    let message = next_message(&mut transport).await;
    assert_trace_opens_at_receipt(&capture, message, "discord", DISCORD_MESSAGE).await;
}

#[tokio::test]
async fn a_whatsapp_delivery_opens_its_trace_around_the_signature_check() {
    use tokio::io::AsyncWriteExt as _;

    let (capture, _subscriber) = capture_spans();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe binds");
    let address = probe.local_addr().expect("probe address");
    drop(probe);
    let mut transport = whatsapp_transport(
        "support-whatsapp",
        address,
        "http://127.0.0.1:9",
        "secret",
        LivenessSettings::default(),
    );
    transport
        .connect()
        .await
        .expect("the webhook listener binds");

    let body = serde_json::to_vec(&json!({
        "object": "whatsapp_business_account",
        "entry": [{"id": "123", "changes": [{"field": "messages", "value": {
            "messaging_product": "whatsapp",
            "metadata": {"phone_number_id": "456"},
            "contacts": [{"wa_id": "16034700182"}],
            "messages": [{
                "id": "wamid.traced",
                "from": "16034700182",
                "type": "text",
                "text": {"body": "a person asked this"}
            }]
        }}]}]
    }))
    .expect("the delivery serializes");
    let signature = signature_hex(b"secret", &body);
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("the callback accepts a connection");
    let head = format!(
        "POST /wa HTTP/1.1\r\nHost: {address}\r\nx-hub-signature-256: sha256={signature}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(head.as_bytes())
        .await
        .expect("the request head is written");
    stream
        .write_all(&body)
        .await
        .expect("the signed body is written");
    stream.flush().await.expect("the delivery is flushed");

    let message = next_message(&mut transport).await;
    assert_trace_opens_at_receipt(&capture, message, "whatsapp", "wamid.traced").await;
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn whatsapp_multi_message_webhook_exports_distinct_receipts_links_and_mixed_dispositions() {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::SpanData;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("whatsapp-ingress-test")))
        .set_default();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = probe.local_addr().unwrap();
    drop(probe);
    let mut transport = whatsapp_transport(
        "dev",
        address,
        "http://127.0.0.1:9",
        "secret",
        liveness_settings(LivenessMode::Off),
    );
    transport.connect().await.unwrap();
    let body = serde_json::to_vec(&json!({
        "object": "whatsapp_business_account",
        "entry": [{"id": "123", "changes": [{"field": "messages", "value": {
            "messaging_product": "whatsapp", "metadata": {"phone_number_id": "456"},
            "contacts": [{"wa_id": "16034700182"}],
            "messages": (0..9).map(|index| json!({
                "id": format!("wamid.burst-{index}"), "from": "16034700182", "type": "image",
                "image": {"id": format!("{}", index + 1), "mime_type": "image/png", "caption": format!("reference {index}")}
            })).collect::<Vec<_>>()
        }}]}]
    })).unwrap();
    let response = post_signed(
        &reqwest::Client::new(),
        format!("http://{address}/wa"),
        b"secret",
        body,
        &[],
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    drop(response);

    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Collected answer.")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = BTreeMap::from([("dev".into(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_drivers(drivers)
        .with_collector(burst_collector(None));
    for _ in 0..9 {
        let input = next_message(&mut transport).await;
        dispatcher.dispatch(&[], input);
    }
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(models.requests(), 0);
    assert_eq!(driver.replies().len(), 1, "only the ninth input is refused");
    let batch = dispatcher
        .collector
        .take_due(dispatcher.collector.deadline().unwrap())
        .remove(0);
    assert_eq!(batch.assets.len(), 8);
    run_settled(runner, route(model_config()), batch, driver).await;
    assert_eq!(models.requests(), 1);
    drop(transport);
    provider.force_flush().unwrap();
    {
        let spans = exported.0.lock();
        let attribute = |span: &SpanData, key: &str| {
            span.attributes
                .iter()
                .find(|item| item.key.as_str() == key)
                .map(|item| item.value.to_string())
        };
        let execution = spans
            .iter()
            .find(|span| span.name == "gateway.message")
            .expect("exported execution");
        assert_eq!(execution.links.links.len(), 8);
        let mut receipt_ids = std::collections::HashSet::new();
        let mut delivery_id = None;
        for index in 0..9 {
            let id = format!("wamid.burst-{index}");
            let receipt = spans
                .iter()
                .find(|span| {
                    span.name == "transport.receive"
                        && attribute(span, "message.id").as_deref() == Some(&id)
                })
                .expect("message receipt");
            assert!(
                receipt_ids.insert(receipt.span_context.span_id()),
                "every message has its own receipt"
            );
            assert_eq!(
                *delivery_id.get_or_insert(receipt.parent_span_id),
                receipt.parent_span_id
            );
            assert_eq!(
                receipt.span_context.trace_id(),
                execution.span_context.trace_id()
            );
            assert_eq!(
                execution
                    .links
                    .links
                    .iter()
                    .any(|link| link.span_context == receipt.span_context),
                index < 8
            );
            if index == 0 {
                assert_eq!(execution.parent_span_id, receipt.span_context.span_id());
            }
            let outcomes: Vec<_> = receipt
                .events
                .events
                .iter()
                .flat_map(|event| &event.attributes)
                .filter(|item| item.key.as_str() == "outcome")
                .map(|item| item.value.to_string())
                .collect();
            assert_eq!(
                outcomes,
                [if index < 8 { "answered" } else { "batch-limit" }],
                "{id}"
            );
            assert!(
                receipt
                    .events
                    .events
                    .iter()
                    .any(|event| event
                        .attributes
                        .iter()
                        .any(|item| item.key.as_str() == "audit.event"
                            && item.value.to_string() == "gateway.message.received")),
                "original input event for {id}"
            );
        }
        let delivery = spans
            .iter()
            .find(|span| Some(span.span_context.span_id()) == delivery_id)
            .expect("signed delivery parent exported");
        assert_eq!(delivery.name, "transport.receive");
        assert_eq!(
            delivery.parent_span_id,
            opentelemetry::trace::SpanId::INVALID
        );
        assert!(attribute(delivery, "message.id").is_none());
    }
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_local_request_opens_its_trace_on_the_line_it_arrived_on() {
    use tokio::io::AsyncWriteExt as _;

    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let socket_path = directory.path().join("dev.sock");
    let mut transport = crate::transport::local::LocalTransport::new(
        "dev".to_owned(),
        socket_path.clone(),
        [subject()].into(),
        LivenessSettings::default(),
    );
    transport
        .connect()
        .await
        .expect("the development transport binds");
    let mut client = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("a local caller connects");
    let request = json!({"subject": SUBJECT, "text": "a question"});
    client
        .write_all(format!("{request}\n").as_bytes())
        .await
        .expect("the request is written");

    let message = next_message(&mut transport).await;
    let message_id = message.message_id.to_string();
    assert_trace_opens_at_receipt(&capture, message, "local", &message_id).await;
}
