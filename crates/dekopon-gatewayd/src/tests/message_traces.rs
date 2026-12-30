use super::*;

#[test]
fn conversation_ids_separate_private_histories_and_skip_refused_turns() {
    let other = "drn:tel:number::16035550100";
    let journal = temporary();
    let spans = Messages::of(traced(async {
        let directory = temporary();
        let mut replies = listings(2, &["cli-probe.upper"]);
        replies.extend(listings(1, &[]));
        let (broker, _) = stub_broker(directory.path(), replies).await;
        let vendor = memory::vendor(vec![
            memory::router_answer("first"),
            memory::router_answer("second"),
        ])
        .await;
        let runner = journaled_runner(
            broker,
            Arc::new(memory::Router::new(&vendor)),
            journal.path(),
        );
        let driver = Arc::new(RecordingDriver::default());
        for sender in [SUBJECT, other, SUBJECT] {
            run_settled(
                Arc::clone(&runner),
                journal_route(),
                message_from(sender, "hello"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(driver.replies(), ["first", "second", UNAUTHORIZED_REPLY]);
    }));
    let sessions = spans.named("gateway.session");
    let calls = spans.named("model.complete");
    assert_eq!(sessions.len(), 3);
    assert_eq!(calls.len(), 2);
    assert_eq!(attribute(sessions[2], "gen_ai.conversation.id"), None);
    let stems = [SUBJECT, other]
        .map(|sender| private_conversation_key("dev", "dev", sender).journal_stem());
    assert_ne!(stems[0], stems[1]);
    for ((session, call), stem) in sessions.into_iter().zip(calls).zip(stems) {
        let path = journal.path().join(&stem).with_extension("jsonl");
        assert_eq!(journal_records(&path).len(), 1);
        for span in [session, call] {
            assert_eq!(
                attribute(span, "gen_ai.conversation.id").as_deref(),
                Some(stem.as_str())
            );
        }
    }
}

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
                probe_listing(),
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
            received(message_from("drn:tel:number::999", "second")),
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
        for span in &messages {
            summary(span);
        }
        let receipt = exported
            .0
            .lock()
            .iter()
            .find(|span| span.name == "transport.receive")
            .cloned()
            .unwrap();
        assert_eq!(
            messages[2].span_context.trace_id(),
            receipt.span_context.trace_id()
        );
        assert_eq!(
            field(summary(&messages[2]), "summary.answered"),
            Some(&"first turn".into())
        );
        let disposition = receipt
            .events
            .iter()
            .find(|event| event.name == "gateway.input.disposition")
            .unwrap();
        assert!(field(disposition, "answered_by.trace_id").is_none());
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

#[test]
fn the_summary_reports_the_stop_sent_before_the_session_unwinds() {
    use super::slack_removals::{Reply, ScriptedSlack};
    use crate::session::STOPPED_REPLY;

    for (response, silent, delivered, id) in [
        (Some(Reply::Taken), false, true, Some("1700000000.000100")),
        (None, false, true, None),
        (
            Some(Reply::Refused("channel_not_found")),
            false,
            false,
            None,
        ),
        (Some(Reply::Taken), true, false, None),
    ] {
        let spans = traced(async {
            let directory = temporary();
            let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
            let mut runner = runner(broker, ModelScript::forbidden(), 4);
            let local = Arc::new(RecordingDriver::default());
            let http = response.map(|reply| ScriptedSlack::start(move |_, _| reply.clone()));
            let (mut incoming, driver) = match &http {
                Some(http) => (wakes::slack_message("stop me"), slack(&http.base).driver()),
                None => (
                    message("stop me"),
                    Arc::clone(&local) as Arc<dyn ChatDriver>,
                ),
            };
            if silent {
                incoming.thread_continuation = Some(slack_thread_continuation(true));
            }
            let (model, session) =
                begin_parked_turn(&mut runner, route(model_config()), incoming, driver).await;
            assert_eq!(
                runner
                    .gate
                    .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
                    .running,
                CancelOutcome::Cancelled
            );
            if let Some(http) = &http {
                http.reached("chat.postMessage", usize::from(!silent)).await;
            } else {
                yield_until("the worker posts the Stop", || !local.replies().is_empty()).await;
            }
            model.release_next();
            session.await.unwrap();
            runner.thread_owner.drain().await;
            if let Some(http) = http {
                assert_eq!(http.thread().len(), usize::from(delivered));
                let posts = http.of("chat.postMessage");
                assert_eq!(posts.len(), usize::from(!silent));
                for post in posts {
                    assert_eq!(post["text"], STOPPED_REPLY);
                }
            } else {
                assert_eq!(local.replies(), [STOPPED_REPLY]);
            }
        });
        let audits = spans
            .iter()
            .flat_map(|span| span.events.iter())
            .filter(|event| event.name == "reply.delivered")
            .map(|event| field(event, "outcome").unwrap().to_string());
        assert!(audits.eq(delivered.then_some("cancelled")));
        let messages = Messages::of(spans);
        let [message] = messages.named("gateway.message")[..] else {
            panic!("expected one message");
        };
        let row = summary(message);
        assert_eq!(field(row, "summary.outcome"), Some(&"cancelled".into()));
        assert_eq!(field(row, "summary.delivered"), Some(&delivered.into()));
        assert_eq!(field(row, "summary.reply_id"), id.map(Into::into).as_ref());
        if delivered {
            assert_eq!(field(row, "summary.answered"), Some(&STOPPED_REPLY.into()));
        }
    }
}

#[tokio::test]
async fn a_failed_message_exports_an_error_status_and_an_answered_one_none() {
    use opentelemetry::trace::{Status, TracerProvider as _};
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-trace-test")))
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
        assert_eq!(attribute("folder").as_deref(), Some("/fauxlack/dev/dm"));
        assert_eq!(attribute("route"), None);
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
    let mut transport =
        whatsapp_transport("support-whatsapp", address, "http://127.0.0.1:9", "secret");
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
    let mut transport = whatsapp_transport("dev", address, "http://127.0.0.1:9", "secret");
    transport.connect().await.unwrap();
    let body = serde_json::to_vec(&json!({
        "object": "whatsapp_business_account",
        "entry": [{"id": "123", "changes": [{"field": "messages", "value": {
            "messaging_product": "whatsapp", "metadata": {"phone_number_id": "456"},
            "contacts": [{"wa_id": "16034700182"}],
            "messages": (0..3).map(|index| json!({
                "id": format!("wamid.burst-{index}"), "from": "16034700182", "type": "image",
                "image": {
                    "id": format!("{}", index + 1),
                    "mime_type": if index < 2 { "image/png" } else { "image/gif" },
                    "caption": format!("reference {index}")
                }
            })).collect::<Vec<_>>()
        }}]}]
    }))
    .unwrap();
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
    let models = ModelScript::new([answer("One answer.")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = BTreeMap::from([("dev".into(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
    for _ in 0..3 {
        let input = next_message(&mut transport).await;
        dispatcher.dispatch(&[], input);
    }
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies().len(), 2, "one answer and one refusal");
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
        let mut receipt_ids = std::collections::HashSet::new();
        let mut delivery_id = None;
        for (index, outcome) in ["answered", "steered", "unsupported-message"]
            .into_iter()
            .enumerate()
        {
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
            let executions: Vec<_> = spans
                .iter()
                .filter(|span| {
                    span.name == "gateway.message"
                        && span.parent_span_id == receipt.span_context.span_id()
                })
                .collect();
            assert_eq!(executions.len(), usize::from(index < 2), "{id}");
            for execution in executions {
                assert_eq!(
                    execution.span_context.trace_id(),
                    receipt.span_context.trace_id()
                );
                let links: Vec<_> = execution
                    .links
                    .links
                    .iter()
                    .map(|link| link.span_context.span_id())
                    .collect();
                assert_eq!(links, [receipt.span_context.span_id()], "{id}");
            }
            let outcomes: Vec<_> = receipt
                .events
                .iter()
                .filter(|event| event.name == "gateway.input.disposition")
                .flat_map(|event| &event.attributes)
                .filter(|item| item.key.as_str() == "outcome")
                .map(|item| item.value.to_string())
                .collect();
            assert_eq!(outcomes, [outcome], "{id}");
            if index == 2 {
                assert_eq!(
                    receipt
                        .events
                        .iter()
                        .filter(|event| {
                            field(event, "audit.event").is_some_and(|value| {
                                value.to_string() == "gateway.message.received"
                            })
                        })
                        .count(),
                    1,
                    "original input event for {id}"
                );
            }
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
async fn a_fauxlack_message_opens_its_trace_at_receipt() {
    let (capture, _subscriber) = capture_spans();
    let chat =
        crate::fauxlack::Fauxlack::from_manifest(include_str!("../../tests/gateway/team.yaml"))
            .unwrap();
    let server = chat.server("acme");
    let mut transport = crate::transport::fauxlack::FauxlackTransport::new(
        "dev".into(),
        server.clone(),
        "udekopon".into(),
    );
    transport.connect().await.unwrap();
    let post = server
        .user("ualice")
        .post("dalice", "a question")
        .await
        .unwrap();
    let message = next_message(&mut transport).await;
    assert_trace_opens_at_receipt(&capture, message, "fauxlack", post.id()).await;
}

pub(super) fn summary(span: &opentelemetry_sdk::trace::SpanData) -> &opentelemetry::trace::Event {
    let events: Vec<_> = span
        .events
        .iter()
        .filter(|event| event.name.ends_with(".summary"))
        .collect();
    let [event] = events.as_slice() else {
        panic!("expected one summary for {}: {events:?}", span.name)
    };
    assert_eq!(event.name, format!("{}.summary", span.name));
    assert_eq!(
        field(event, "summary.outcome").unwrap().to_string(),
        attribute(span, "outcome").unwrap()
    );
    event
}

pub(super) fn field<'a>(
    event: &'a opentelemetry::trace::Event,
    name: &str,
) -> Option<&'a opentelemetry::Value> {
    event
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == name)
        .map(|kv| &kv.value)
}

pub(super) fn strings(event: &opentelemetry::trace::Event, name: &str) -> Vec<String> {
    let Some(opentelemetry::Value::Array(opentelemetry::Array::String(values))) =
        field(event, name)
    else {
        panic!("{name} missing from {event:?}")
    };
    values.iter().map(ToString::to_string).collect()
}

fn priced(mut turn: AssistantTurn, tokens: u64, dollars: f64) -> AssistantTurn {
    use dekopon_model_token_governor::{Cost, ModelUsage};
    turn.usage = Some(ModelUsage {
        total_tokens: Some(tokens),
        cost: Cost::from_dollars(dollars),
        ..Default::default()
    });
    turn
}

#[test]
fn the_summary_counts_checked_failures_and_points_to_the_commands_that_ended_first() {
    let spans = traced(async {
        let directory = temporary();
        let mut responses = vec![ResponseEnvelope::capabilities(
            Vec::new(),
            vec!["gh".into(), "rg".into()],
            BTreeMap::new(),
        )];
        for line in ["one\nnext", "two", "three", "four", "five"] {
            responses.push(rendered("", line, 3));
        }
        responses.push(rendered("", "", 1));
        responses.push(rendered("", "stopped", 130));
        responses.push(rendered("", "reader closed", 141));
        let (broker, _observed) = jobs_e2e::host_stub_broker(directory.path(), responses).await;
        let mut tools = script_call("gh X || true; gh Y; gh Z; true");
        tools.tool_calls.extend(
            tool_call(
                "second",
                "bash",
                json!({"command":"gh A; gh B; rg missing; gh stopped; gh pipe; true"}),
            )
            .tool_calls,
        );
        let model = ModelScript::new([
            priced(tools, 12, 0.25),
            priced(answer("the\nanswer"), 8, 0.5),
        ]);
        run_settled(
            runner(broker, model, 4),
            route(model_config()),
            message("the\nquestion"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
    });
    let row = summary(spans.iter().find(|s| s.name == "gateway.message").unwrap());
    let delivered = spans
        .iter()
        .flat_map(|span| span.events.iter())
        .find(|event| event.name == "reply.delivered")
        .unwrap();
    assert!(row.timestamp >= delivered.timestamp);
    for (name, value) in [
        ("asked", "the question".into()),
        ("answered", "the answer".into()),
        ("outcome", "answered".into()),
        ("delivered", true.into()),
        ("steps", 2_i64.into()),
        ("tool_calls", 2_i64.into()),
        ("failed_tool_calls", 0_i64.into()),
        ("failed_commands", 5_i64.into()),
        ("exited_nonzero", 1_i64.into()),
        ("tokens", 20_i64.into()),
        ("cost_usd", 0.75.into()),
        ("cost_complete", true.into()),
    ] {
        assert_eq!(
            field(row, &format!("summary.{name}")),
            Some(&value),
            "{row:?}"
        );
    }
    assert_eq!(strings(row, "summary.models"), ["portable"]);
    assert_eq!(
        strings(row, "summary.failure.commands"),
        ["gh X", "gh Y", "gh Z"]
    );
    assert_eq!(
        strings(row, "summary.failure.reasons"),
        ["exit 3: one", "exit 3: two", "exit 3: three"]
    );
    let ids = strings(row, "summary.failure.spans");
    assert_eq!(ids.len(), 3);
    for (id, arg) in ids.iter().zip(["X", "Y", "Z"]) {
        let cmd = spans
            .iter()
            .find(|s| s.name == "shell.command" && s.span_context.span_id().to_string() == *id)
            .unwrap();
        assert!(cmd.end_time <= delivered.timestamp);
        assert_eq!(
            attribute(cmd, "shell.command.arguments").unwrap(),
            json!([arg]).to_string()
        );
    }
}

#[test]
fn slack_summaries_keep_the_first_post_and_distinguish_unknown_usage_from_zero() {
    use super::slack_removals::{Reply, ScriptedSlack};
    for (size, posts) in [(12, 1), (13_000, 2), (0, 0)] {
        let spans = traced(async {
            let http = ScriptedSlack::start(move |_, _| {
                if posts == 0 {
                    Reply::Refused("channel_not_found")
                } else {
                    Reply::Taken
                }
            });
            let directory = temporary();
            let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
            let response = answer(&"a".repeat(size.max(1)));
            let model = match posts {
                2 => ModelScript::new([
                    priced(script_call("false"), 6, 0.25),
                    fetch_asset_call(1),
                    response,
                ]),
                1 => ModelScript::new([priced(response, 0, 0.0)]),
                _ => ModelScript::new([response]),
            };
            run_settled(
                runner(broker, model, 4),
                route(model_config()),
                wakes::slack_message("hello"),
                slack(&http.base).driver(),
            )
            .await;
            let attempts = http.of("chat.postMessage").len();
            if posts == 0 {
                assert!(attempts > 0);
            } else {
                assert_eq!(attempts, posts);
            }
        });
        let row = summary(spans.iter().find(|s| s.name == "gateway.message").unwrap());
        assert_eq!(
            field(row, "summary.reply_id")
                .map(ToString::to_string)
                .as_deref(),
            (posts > 0).then_some("1700000000.000100")
        );
        assert_eq!(field(row, "summary.delivered"), Some(&(posts > 0).into()));
        assert_eq!(
            field(row, "summary.cost_complete"),
            Some(&(posts == 1).into())
        );
        let (tokens, cost) = match posts {
            2 => {
                assert_eq!(field(row, "summary.tool_calls"), Some(&2_i64.into()));
                assert_eq!(field(row, "summary.failed_tool_calls"), Some(&2_i64.into()));
                assert_eq!(
                    field(row, "summary.answered").unwrap().to_string(),
                    format!("{}…", "a".repeat(199))
                );
                (Some(6_i64.into()), Some(0.25.into()))
            }
            1 => (Some(0_i64.into()), Some(0.0.into())),
            _ => (None, None),
        };
        assert_eq!(field(row, "summary.tokens"), tokens.as_ref());
        assert_eq!(field(row, "summary.cost_usd"), cost.as_ref());
    }
}

fn received(mut incoming: InboundMessage) -> InboundMessage {
    incoming.receive_span = tracing::info_span!(parent: None,"transport.receive");
    incoming
}

#[test]
fn a_steered_receipt_names_the_turn_that_took_it() {
    let spans = traced(async {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let models = InterruptibleModel::new([answer("final")]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let running = tokio::spawn(run_session(
            Arc::clone(&runner),
            route(model_config()),
            received(message("first")),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_entered().await;
        let mut follow = received(message("second"));
        follow.message_id = MessageId::Native("second".into());
        run_session(runner, route(model_config()), follow, driver).await;
        running.await.unwrap();
    });
    let find = |word| {
        spans
            .iter()
            .find(|s| {
                s.name == "gateway.message" && attribute(s, "outcome").as_deref() == Some(word)
            })
            .unwrap()
    };
    let answered = find("answered");
    let steered = find("steered");
    assert_eq!(
        field(summary(steered), "summary.asked"),
        Some(&"second".into())
    );
    assert_eq!(
        field(summary(answered), "summary.answered"),
        Some(&"final".into())
    );
    let receipt = spans
        .iter()
        .find(|s| s.span_context.span_id() == steered.parent_span_id)
        .unwrap();
    let event = receipt
        .events
        .iter()
        .find(|event| event.name == "gateway.input.disposition")
        .unwrap();
    assert_eq!(
        field(event, "answered_by.trace_id").unwrap().to_string(),
        answered.span_context.trace_id().to_string()
    );
}
