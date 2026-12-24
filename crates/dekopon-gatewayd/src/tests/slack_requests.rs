use super::*;
use opentelemetry::trace::{SpanId, TracerProvider as _};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData};
use tracing::Instrument as _;
use tracing_subscriber::prelude::*;

const POSTED: &str = "1700000000.000100";
const BOT_TOKEN: &str = "xoxb-test-bot-token";

pub(super) fn exporting() -> (
    SdkTracerProvider,
    SpanSink,
    tracing::subscriber::DefaultGuard,
) {
    let (provider, exported) = exporting_provider();
    let guard = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("slack-request-test")))
        .set_default();
    (provider, exported, guard)
}

fn field(attributes: &[opentelemetry::KeyValue], name: &str) -> Option<String> {
    attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == name)
        .map(|attribute| attribute.value.to_string())
}

pub(super) fn requests(exported: &SpanSink) -> Vec<SpanData> {
    exported
        .0
        .lock()
        .iter()
        .filter(|span| span.name == "slack.request")
        .cloned()
        .collect()
}

fn outcomes(exported: &SpanSink) -> Vec<(String, String)> {
    requests(exported)
        .iter()
        .map(|span| {
            (
                field(&span.attributes, "slack.method").expect("a request names its method"),
                field(&span.attributes, "outcome").expect("a request ends with an outcome"),
            )
        })
        .collect()
}

fn response(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

fn slack_answer(body: &Value) -> Vec<u8> {
    response("200 OK", "", body.to_string().as_bytes())
}

fn posted() -> Vec<u8> {
    slack_answer(&json!({"ok": true, "channel": "d0123abc", "ts": POSTED}))
}

fn agent(endpoint: &str) -> crate::transport::slack::SlackTransport {
    slack_with(endpoint, SlackExperience::Agent, LivenessConfig::default())
}

fn target() -> LivenessTarget {
    target_in("d0123abc")
}

fn target_in(channel: &str) -> LivenessTarget {
    LivenessTarget::Slack {
        channel_id: channel.to_owned(),
        thread_ts: "1700000000.000001".to_owned(),
        message_ts: "1700000000.000001".to_owned(),
        initiator_user_id: "u9xyz".to_owned(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: format!("{channel}:1700000000.000001"),
    }
}

fn thread() -> ReplyTarget {
    thread_in("d0123abc")
}

fn thread_in(channel: &str) -> ReplyTarget {
    ReplyTarget::Slack {
        channel: channel.to_owned(),
        thread_ts: Some("1700000000.000001".to_owned()),
    }
}

async fn serve_turn(driver: &Arc<dyn ChatDriver>, message: InboundMessage) {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    run_settled(
        runner(broker, ModelScript::new([answer("answered")]), 4),
        route(model_config()),
        message,
        Arc::clone(driver),
    )
    .await;
}

#[tokio::test]
async fn a_turn_exports_its_status_and_reply_calls_and_a_connection_open_is_a_root() {
    let (provider, exported, _guard) = exporting();
    let socket = spawn_socket_mock(vec![events_envelope(
        "envelope-1",
        direct_message("u9xyz", "1700000000.000001", "hello"),
    )]);
    let connect = slack_handler(vec![socket.url.clone()]);
    let http = spawn_http_mock(move |path, body| match path {
        "/api/agents.sessions.setStatus" => json!({"ok": true}),
        _ => connect(path, body),
    });
    let mut transport = agent(&http.base);
    transport.connect().await.expect("Slack connects");
    let message = next_message(&mut transport).await;
    serve_turn(&transport.driver(), message).await;
    provider.force_flush().unwrap();

    let spans = exported.0.lock().clone();
    let session = spans
        .iter()
        .find(|span| span.name == "gateway.session")
        .expect("the turn exports its session");
    assert_eq!(
        field(&session.attributes, "progress.cooldown_skips"),
        None,
        "nothing was skipped"
    );
    let calls = requests(&exported);
    let of = |method: &str| {
        calls
            .iter()
            .filter(|span| field(&span.attributes, "slack.method").as_deref() == Some(method))
            .collect::<Vec<_>>()
    };
    for (method, count) in [("agents.sessions.setStatus", 2), ("chat.postMessage", 1)] {
        let calls = of(method);
        assert_eq!(calls.len(), count, "{method}");
        for call in calls {
            assert_eq!(
                call.span_context.trace_id(),
                session.span_context.trace_id()
            );
            assert_eq!(call.parent_span_id, session.span_context.span_id());
            assert_eq!(
                field(&call.attributes, "http.response.status_code").as_deref(),
                Some("200")
            );
            assert_eq!(field(&call.attributes, "outcome").as_deref(), Some("ok"));
            assert_eq!(field(&call.attributes, "slack.error"), None);
            assert_eq!(field(&call.attributes, "retry_after_ms"), None);
        }
    }
    for method in ["auth.test", "apps.connections.open"] {
        let calls = of(method);
        assert_eq!(calls.len(), 1, "{method}");
        assert_eq!(calls[0].parent_span_id, SpanId::INVALID, "{method}");
    }
    provider.shutdown().unwrap();
}

#[test]
fn a_429_exports_its_wait_and_starts_one_cooldown_that_the_next_turn_counts() {
    let (provider, exported, _guard) = exporting();
    let runtime = tracing::dispatcher::get_default(message_traces::dispatched_runtime);
    runtime.block_on(async {
        let driver = agent(&paused_slack("agents.sessions.setStatus")).driver();
        for channel in ["d0123abc", "d0456def"] {
            let mut inbound = message("question");
            inbound.conversation.id = channel.to_owned();
            inbound.reply = thread_in(channel);
            inbound.liveness = Some(target_in(channel));
            let directory = temporary();
            let (broker, _observed) =
                stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
            let model = BlockedModel::new("answered");
            let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
            let turn = tokio::spawn(run_settled(
                runner,
                route(model_config()),
                inbound,
                Arc::clone(&driver),
            ));
            model.wait_until_entered().await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while requests(&exported).is_empty() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the first turn's status starts the cooldown");
            // The turn still has its reaction to try once Slack has refused the status.
            tokio::time::sleep(Duration::from_millis(100)).await;
            model.release();
            turn.await.expect("the turn finishes");
        }
    });
    drop(runtime);
    provider.force_flush().unwrap();

    let spans = exported.0.lock().clone();
    let sessions = spans
        .iter()
        .filter(|span| span.name == "gateway.session")
        .collect::<Vec<_>>();
    assert_eq!(sessions.len(), 2);
    let refused = requests(&exported)
        .into_iter()
        .filter(|span| {
            field(&span.attributes, "slack.method").as_deref() == Some("agents.sessions.setStatus")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        refused.len(),
        1,
        "the cooldown holds back every later status"
    );
    let [refused] = &refused[..] else {
        unreachable!()
    };
    assert_eq!(
        refused.span_context.trace_id(),
        sessions[0].span_context.trace_id()
    );
    for (name, value) in [
        ("http.response.status_code", "429"),
        ("retry_after_ms", "7000"),
        ("outcome", "rate-limited"),
    ] {
        assert_eq!(field(&refused.attributes, name).as_deref(), Some(value));
    }
    let cooldowns = spans
        .iter()
        .flat_map(|span| span.events.iter())
        .filter(|event| {
            field(&event.attributes, "event").as_deref() == Some("gateway_slack_cooldown_started")
        })
        .collect::<Vec<_>>();
    assert_eq!(cooldowns.len(), 1);
    assert_eq!(
        field(&cooldowns[0].attributes, "cooldown_ms").as_deref(),
        Some("7000")
    );
    assert_eq!(
        field(&cooldowns[0].attributes, "slack.method").as_deref(),
        Some("agents.sessions.setStatus")
    );
    let skipped = sessions
        .iter()
        .map(|span| {
            field(&span.attributes, "progress.cooldown_skips")
                .expect("each turn counts its own skips")
                .parse::<u32>()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        skipped,
        [2, 3],
        "both turns make three status calls, and only the first turn's opening status was sent"
    );
    assert!(
        !spans
            .iter()
            .flat_map(|span| span.events.iter())
            .any(|event| {
                field(&event.attributes, "event").as_deref() == Some("gateway_progress_rendered")
                    && field(&event.attributes, "category").as_deref() == Some("progress-cooldown")
            }),
        "a skipped call is counted, not logged"
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn no_exported_span_holds_the_reply_the_token_or_a_file_address() {
    let (provider, exported, _guard) = exporting();
    let base = Arc::new(std::sync::OnceLock::<String>::new());
    let own = Arc::clone(&base);
    let endpoint = serve_http(move |path, _, _| {
        let base = own.get().expect("the endpoint is bound");
        match path {
            "/api/files.getUploadURLExternal" => slack_answer(&json!({
                "ok": true,
                "upload_url": format!("{base}/upload/signedupload?token=signedupload"),
                "file_id": "F0123"
            })),
            "/upload/signedupload?token=signedupload" => response("200 OK", "", b"OK"),
            "/api/files.completeUploadExternal" => {
                slack_answer(&json!({"ok": true, "files": [{"id": "F0123"}]}))
            }
            "/files/signedfile?t=signedfile" => response(
                "302 Found",
                &format!("Location: {base}/files/signedhop?t=signedhop\r\n"),
                b"",
            ),
            "/files/signedhop?t=signedhop" => response("200 OK", "", b"pixels"),
            "/api/chat.postMessage" => posted(),
            "/api/agents.sessions.setStatus" => {
                slack_answer(&json!({"ok": false, "error": "invalid text: marigold"}))
            }
            _ if path.starts_with("/api/files.info?") => slack_answer(&json!({
                "ok": true,
                "file": {"shares": {"private": {
                    "d0123abc": [{"ts": POSTED, "thread_ts": "1700000000.000001"}]
                }}}
            })),
            other => panic!("unexpected Slack call: {other}"),
        }
    });
    base.set(endpoint.clone()).expect("bound once");
    let transport = agent(&endpoint);
    let driver = transport.driver();
    async {
        driver
            .reply(&thread(), OutboundReply::text("marigold"))
            .await
            .expect("the text is posted");
        driver
            .reply(
                &thread(),
                OutboundReply::with_images("marigold", generated_images(1)),
            )
            .await
            .expect("the file is shared");
        driver
            .status()
            .expect("the agent experience has a status")
            .set(&target(), Status::Working)
            .await
            .expect_err("Slack refuses the status");
        let bytes = transport
            .asset_fetcher()
            .expect("Slack fetches files")
            .fetch(
                &AssetSourceRef::Slack {
                    file_id: "F0456".to_owned(),
                    url: format!("{endpoint}/files/signedfile?t=signedfile"),
                },
                1024,
            )
            .await
            .expect("the redirected file is read");
        assert_eq!(bytes, b"pixels");
    }
    .instrument(tracing::info_span!("gateway.session"))
    .await;
    provider.force_flush().unwrap();

    let calls = outcomes(&exported);
    for expected in [
        ("chat.postMessage", "ok"),
        ("files.getUploadURLExternal", "ok"),
        ("file.upload", "ok"),
        ("files.completeUploadExternal", "ok"),
        ("agents.sessions.setStatus", "refused"),
        ("file.download", "redirected"),
        ("file.download", "ok"),
    ] {
        assert_eq!(
            calls
                .iter()
                .filter(|(method, outcome)| (method.as_str(), outcome.as_str()) == expected)
                .count(),
            1,
            "{expected:?} in {calls:?}"
        );
    }
    let spans = format!("{:?}", exported.0.lock());
    for private in [
        "marigold",
        BOT_TOKEN,
        "signedupload",
        "signedfile",
        "signedhop",
        "u9xyz",
    ] {
        assert!(!spans.contains(private), "{private} in {spans}");
    }
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn each_failed_answer_ends_its_span_with_what_went_wrong() {
    for (answer, status, error, outcome) in [
        (
            slack_answer(&json!({"ok": false, "error": "is_archived"})),
            Some("200"),
            Some("is_archived"),
            "refused",
        ),
        (
            slack_answer(&json!({"ok": false, "error": "marigold"})),
            Some("200"),
            Some("[8 bytes of remote text]"),
            "refused",
        ),
        (
            response("200 OK", "", b"<html>"),
            Some("200"),
            None,
            "malformed-response",
        ),
        (
            slack_answer(&json!({"channel": "d0123abc"})),
            Some("200"),
            None,
            "malformed-response",
        ),
        (
            response("503 Service Unavailable", "", b"busy"),
            Some("503"),
            None,
            "http-error",
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 90\r\n\r\n{".to_vec(),
            Some("200"),
            None,
            "failed",
        ),
        (Vec::new(), None, None, "failed"),
    ] {
        let (provider, exported, _guard) = exporting();
        let endpoint = serve_http(move |_, _, _| answer.clone());
        agent(&endpoint)
            .driver()
            .reply(&thread(), OutboundReply::text("hello"))
            .await
            .expect_err("Slack did not take the post");
        provider.force_flush().unwrap();
        let calls = requests(&exported);
        assert_eq!(calls.len(), 1, "{outcome}");
        let value = |name| field(&calls[0].attributes, name);
        assert_eq!(value("outcome").as_deref(), Some(outcome));
        assert_eq!(value("http.response.status_code").as_deref(), status);
        assert_eq!(value("slack.error").as_deref(), error);
        provider.shutdown().unwrap();
    }
}

#[tokio::test]
async fn a_file_over_its_limit_ends_its_span_as_too_large() {
    let (provider, exported, _guard) = exporting();
    let endpoint = serve_http(|_, _, _| response("200 OK", "", b"pixels"));
    let refused = agent(&endpoint)
        .asset_fetcher()
        .expect("Slack fetches files")
        .fetch(
            &AssetSourceRef::Slack {
                file_id: "F0456".to_owned(),
                url: format!("{endpoint}/files/shot.png"),
            },
            2,
        )
        .await;
    assert!(matches!(refused, Err(TransportError::AssetTooLarge { .. })));
    provider.force_flush().unwrap();
    assert_eq!(
        outcomes(&exported),
        [("file.download".to_owned(), "too-large".to_owned())]
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_post_tried_again_exports_one_span_a_try() {
    let (provider, exported, _guard) = exporting();
    let limited = AtomicBool::new(true);
    let endpoint = serve_http(move |_, _, _| {
        if limited.swap(false, Ordering::SeqCst) {
            response("429 Too Many Requests", "Retry-After: 0\r\n", b"")
        } else {
            posted()
        }
    });
    agent(&endpoint)
        .driver()
        .reply(&thread(), OutboundReply::text("hello"))
        .await
        .expect("the second try is taken");
    provider.force_flush().unwrap();
    assert_eq!(
        outcomes(&exported),
        [
            ("chat.postMessage".to_owned(), "rate-limited".to_owned()),
            ("chat.postMessage".to_owned(), "ok".to_owned()),
        ]
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_call_that_never_connects_ends_its_span_without_a_status() {
    let (provider, exported, _guard) = exporting();
    let driver = agent("http://127.0.0.1:1").driver();
    let status = driver.status().expect("the agent experience has a status");
    status
        .set(&target(), Status::Working)
        .await
        .expect_err("nothing listens there");
    provider.force_flush().unwrap();
    assert_eq!(
        outcomes(&exported),
        [("agents.sessions.setStatus".to_owned(), "connect".to_owned())]
    );
    assert_eq!(
        field(
            &requests(&exported)[0].attributes,
            "http.response.status_code"
        ),
        None
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_429_that_names_no_wait_exports_none_and_the_cooldown_says_the_length_used() {
    let (provider, exported, _guard) = exporting();
    let endpoint = serve_http(|_, _, _| response("429 Too Many Requests", "", b""));
    let driver = agent(&endpoint).driver();
    let status = driver.status().expect("the agent experience has a status");
    status
        .set(&target(), Status::Working)
        .await
        .expect_err("Slack refuses the status");
    provider.force_flush().unwrap();
    let calls = requests(&exported);
    assert_eq!(calls.len(), 1);
    assert_eq!(field(&calls[0].attributes, "retry_after_ms"), None);
    let cooldowns = calls[0]
        .events
        .iter()
        .filter_map(|event| field(&event.attributes, "cooldown_ms"))
        .collect::<Vec<_>>();
    assert_eq!(cooldowns, ["5000"]);
    provider.shutdown().unwrap();
}

#[test]
fn a_message_posted_mid_turn_exports_its_call_under_the_turn() {
    let (provider, exported, _guard) = exporting();
    let runtime = tracing::dispatcher::get_default(message_traces::dispatched_runtime);
    runtime.block_on(async {
        let endpoint = serve_http(|path, _, _| match path {
            "/api/chat.postMessage" => {
                slack_answer(&json!({"ok": true, "channel": "c0123abc", "ts": POSTED}))
            }
            _ => slack_answer(&json!({"ok": true, "permalink": "https://example.slack.com/x"})),
        });
        let directory = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                reply_attachments::post_listing(),
                reply_attachments::post_proposal("one"),
                ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                reply_attachments::post_listing(),
            ],
        )
        .await;
        let model = ModelScript::new([script_call("chat slack message post one"), answer("two")]);
        run_settled(
            runner(broker, model, 4),
            persistent_route(model_config(), window()),
            owned_slack_message("Count to two", false),
            slack(&endpoint).driver(),
        )
        .await;
    });
    drop(runtime);
    provider.force_flush().unwrap();
    let session = exported
        .0
        .lock()
        .iter()
        .find(|span| span.name == "gateway.session")
        .expect("the turn exports its session")
        .span_context
        .trace_id();
    let posts = requests(&exported)
        .into_iter()
        .filter(|span| {
            field(&span.attributes, "slack.method").as_deref() == Some("chat.postMessage")
        })
        .map(|span| span.span_context.trace_id())
        .collect::<Vec<_>>();
    assert_eq!(
        posts,
        [session, session],
        "the mid-turn post and the answer"
    );
    provider.shutdown().unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_stopped_call_is_cancelled_however_close_it_was_to_its_limit() {
    for (stopped_after, outcome) in [(500, "cancelled"), (1_990, "cancelled"), (5_000, "timeout")] {
        let (provider, exported, _guard) = exporting();
        let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("a silent endpoint binds");
        let endpoint = format!("http://{}", silent.local_addr().expect("silent address"));
        let driver = agent(&endpoint).driver();
        let status = driver.status().expect("the agent experience has a status");
        let ended = tokio::time::timeout(
            Duration::from_millis(stopped_after),
            status.set(&target(), Status::Working),
        )
        .await;
        assert!(!matches!(ended, Ok(Ok(()))), "nobody answers");
        provider.force_flush().unwrap();
        assert_eq!(
            outcomes(&exported),
            [("agents.sessions.setStatus".to_owned(), outcome.to_owned())]
        );
        provider.shutdown().unwrap();
    }
}

fn paused_slack(paused: &'static str) -> String {
    serve_http(
        move |path, _, body| match path.trim_start_matches("/api/") {
            method if method == paused => {
                response("429 Too Many Requests", "Retry-After: 7\r\n", b"")
            }
            "chat.postMessage" => {
                let post: Value = serde_json::from_str(body).expect("a post is JSON");
                slack_answer(&json!({"ok": true, "channel": post["channel"], "ts": POSTED}))
            }
            _ => slack_answer(&json!({"ok": true})),
        },
    )
}

#[test]
fn a_steer_acknowledgement_held_back_by_a_cooldown_is_counted_on_its_own_message() {
    let (provider, exported, _guard) = exporting();
    let runtime = tracing::dispatcher::get_default(message_traces::dispatched_runtime);
    runtime.block_on(async {
        let driver = slack(&paused_slack("reactions.add")).driver();
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let model = BlockedModel::new("finished");
        let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
        let mut route = route(model_config());
        route.steering = crate::config::Steering::Boundary;
        let inbound = |text| {
            let mut inbound = message(text);
            inbound.reply = thread();
            inbound.liveness = Some(target());
            inbound
        };
        let held = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound("first"),
            Arc::clone(&driver),
        ));
        model.wait_until_entered().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while ending(&exported, "reactions.add").is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the held turn's reaction starts the cooldown");
        run_session(runner, route, inbound("next"), Arc::clone(&driver)).await;
        provider.force_flush().unwrap();
        let steered = exported
            .0
            .lock()
            .iter()
            .find(|span| span.name == "gateway.message")
            .cloned()
            .expect("the steering message ends first");
        assert_eq!(
            field(&steered.attributes, "outcome").as_deref(),
            Some("steered")
        );
        assert_eq!(
            field(&steered.attributes, "progress.cooldown_skips").as_deref(),
            Some("1")
        );
        model.release();
        held.await.expect("the held turn finishes");
    });
    drop(runtime);
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_message_edit_held_back_by_a_cooldown_still_tells_the_model_it_was_ratelimited() {
    let (provider, exported, _guard) = exporting();
    let driver = agent(&paused_slack("chat.update")).driver();
    driver
        .reply(&thread(), OutboundReply::text("hello"))
        .await
        .expect("the post is taken");
    let progress = crate::transport::MessageRef {
        target: target(),
        id: POSTED.to_owned(),
    };
    driver
        .progress()
        .expect("Slack edits its progress")
        .finalize(&progress, &OutboundReply::text("answered"))
        .await
        .expect_err("Slack asks for a pause");
    let edited = driver
        .slack()
        .expect("a Slack driver")
        .act_on_message(
            &thread(),
            dekopon_agent::attachment::MessageAction::Edit {
                ts: POSTED,
                text: "hello again",
            },
        )
        .await;
    assert!(
        matches!(
            &edited,
            Err(dekopon_agent::attachment::MessageError::Refused { code }) if code == "ratelimited"
        ),
        "{edited:?}"
    );
    provider.force_flush().unwrap();
    let edits = outcomes(&exported)
        .into_iter()
        .filter(|(method, _)| method == "chat.update")
        .count();
    assert_eq!(edits, 1, "the second edit was held back, not refused");
    provider.shutdown().unwrap();
}

struct Stall {
    base: String,
    reached: Arc<tokio::sync::Notify>,
}

impl Stall {
    async fn pass(&self, time: Duration) {
        tokio::time::timeout(Duration::from_secs(30), self.reached.notified())
            .await
            .expect("the stalled call is made");
        tokio::time::sleep(Duration::from_millis(100)).await;
        tokio::time::pause();
        tokio::time::advance(time).await;
        tokio::time::resume();
    }
}

fn stalling(stalled: &'static str, begun: &'static [u8]) -> Stall {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("mock endpoint binds");
    listener
        .set_nonblocking(true)
        .expect("mock endpoint is pollable");
    let base = format!("http://{}", listener.local_addr().expect("mock address"));
    let listener = tokio::net::TcpListener::from_std(listener).expect("mock endpoint adopts");
    let reached = Arc::new(tokio::sync::Notify::new());
    let arrived = Arc::clone(&reached);
    let first = Arc::new(AtomicBool::new(true));
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        while let Ok((mut stream, _)) = listener.accept().await {
            let (arrived, first) = (Arc::clone(&arrived), Arc::clone(&first));
            tokio::spawn(async move {
                let Some((path, _, _)) = read_http_request_parts(&mut stream).await else {
                    return;
                };
                if path.starts_with(stalled) && first.swap(false, Ordering::SeqCst) {
                    stream.write_all(begun).await.expect("the answer begins");
                    arrived.notify_one();
                    std::future::pending::<()>().await;
                }
                if path == "/api/auth.test" {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                let answer = slack_answer(&json!({
                    "ok": true, "channel": "c0123abc", "ts": POSTED, "user_id": BOT_USER,
                    "team_id": TEAM, "url": "https://example.slack.com/",
                    "permalink": "https://example.slack.com/x"
                }));
                stream.write_all(&answer).await.expect("the answer is sent");
            });
        }
    });
    Stall { base, reached }
}

fn ending(exported: &SpanSink, method: &str) -> Option<String> {
    outcomes(exported)
        .into_iter()
        .find_map(|(called, outcome)| (called == method).then_some(outcome))
}

#[tokio::test]
async fn a_stalled_history_read_ends_as_a_timeout_at_the_turns_own_deadline() {
    let (provider, exported, _guard) = exporting();
    let slack_api = stalling("/api/conversations.history", b"");
    let directory = temporary();
    let journal = temporary();
    let registered = ResponseEnvelope::chat_capabilities(
        vec![capability("cli-probe.upper")],
        Vec::new(),
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    );
    let (broker, _observed) = stub_broker(directory.path(), vec![registered]).await;
    let runner = journaled_runner(
        broker,
        Arc::new(ModelScript::new([answer("answered")])),
        journal.path(),
    );
    tokio::join!(
        run_session(
            runner,
            slack_room_journal::room_route(),
            slack_room_journal::room_message(
                "u1",
                "1700000000.000002",
                "1700000000.000001",
                "hello"
            ),
            slack(&slack_api.base).driver(),
        ),
        slack_api.pass(Duration::from_secs(5)),
    );
    provider.force_flush().unwrap();
    assert_eq!(
        ending(&exported, "conversations.history").as_deref(),
        Some("timeout")
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_stalled_move_lookup_ends_as_a_timeout_at_the_lookups_deadline() {
    let (provider, exported, _guard) = exporting();
    let slack_api = stalling("/api/users.conversations", b"");
    let driver = slack(&slack_api.base).driver();
    let conversation = slack_room_journal::room_message("u1", POSTED, POSTED, "").conversation;
    let marker = crate::transport::MoveMarker {
        at: POSTED.to_owned(),
        actor: "U1".to_owned(),
        history: crate::transport::MoveHistory::All,
        existing: vec!["U1".to_owned()],
        new: Vec::new(),
    };
    let looked_up = driver
        .history()
        .expect("Slack has history")
        .moved_from(
            &conversation,
            &marker,
            std::time::UNIX_EPOCH,
            tokio::time::Instant::now() + Duration::from_millis(200),
        )
        .await;
    assert!(
        matches!(&looked_up, Ok(crate::transport::MoveLookup::Unconfirmed(reason)) if reason == "deadline"),
        "{looked_up:?}"
    );
    provider.force_flush().unwrap();
    assert_eq!(
        ending(&exported, "users.conversations").as_deref(),
        Some("timeout")
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_stalled_connection_open_ends_as_a_timeout_at_the_attempts_deadline() {
    let (provider, exported, _guard) = exporting();
    let slack_api = stalling("/api/apps.connections.open", b"");
    let mut transport =
        crate::transport::recovery::RecoveringTransport::new(Box::new(slack(&slack_api.base)));
    let connecting = async {
        tokio::select! {
            _ = transport.connect() => panic!("the socket never opens"),
            () = async {
                while ending(&exported, "apps.connections.open").is_none() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            } => {}
        }
    };
    tokio::join!(connecting, slack_api.pass(Duration::from_millis(29_600)));
    assert_eq!(
        ending(&exported, "apps.connections.open").as_deref(),
        Some("timeout")
    );
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn a_body_that_never_finishes_decides_the_outcome_and_keeps_the_status() {
    let (provider, exported, _guard) = exporting();
    let slack_api = stalling(
        "/api/agents.sessions.setStatus",
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 9\r\n\r\n",
    );
    let driver = agent(&slack_api.base).driver();
    let status = driver.status().expect("the agent experience has a status");
    let target = target();
    let (ended, ()) = tokio::join!(
        crate::progress::bounded(status.set(&target, Status::Working)),
        slack_api.pass(Duration::from_secs(2)),
    );
    ended.expect_err("the body never arrives");
    provider.force_flush().unwrap();
    let calls = requests(&exported);
    assert_eq!(calls.len(), 1);
    let value = |name| field(&calls[0].attributes, name);
    assert_eq!(value("outcome").as_deref(), Some("timeout"));
    assert_eq!(value("http.response.status_code").as_deref(), Some("503"));
    provider.shutdown().unwrap();
}

#[test]
fn a_mid_turn_call_ends_as_a_timeout_at_the_scripts_deadline() {
    for (capability_name, input, stalled) in [
        (
            "chat.slack.message.post",
            json!({"text": "one"}),
            "/api/chat.postMessage",
        ),
        (
            "chat.slack.message.post",
            json!({"text": "one"}),
            "/api/chat.getPermalink",
        ),
        (
            "chat.slack.message.permalink",
            json!({"ts": POSTED}),
            "/api/chat.getPermalink",
        ),
        (
            "chat.slack.asset.import",
            json!({"message_ts": POSTED, "file_id": "F0123"}),
            "/api/conversations.replies",
        ),
    ] {
        let (provider, exported, _guard) = exporting();
        let runtime = tracing::dispatcher::get_default(message_traces::dispatched_runtime);
        runtime.block_on(async {
            let slack_api = stalling(stalled, b"");
            let listing = || {
                ResponseEnvelope::capabilities(
                    vec![capability("cli-probe.upper"), capability(capability_name)],
                    vec!["probe".into(), "chat".into()],
                    BTreeMap::new(),
                )
            };
            let proposal = ResponseEnvelope::command_run(
                serde_json::from_value(json!({
                    "outcome": "proposed", "capability": capability_name, "input": input
                }))
                .unwrap(),
            );
            let directory = temporary();
            let (broker, _) = stub_broker(
                directory.path(),
                vec![
                    listing(),
                    proposal,
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                    listing(),
                ],
            )
            .await;
            let model = ModelScript::new([script_call("chat slack message"), answer("two")]);
            let mut route = persistent_route(model_config(), window());
            route.script_timeout = Duration::from_millis(700);
            run_settled(
                runner(broker, model, 4),
                route,
                owned_slack_message("Count to two", false),
                slack(&slack_api.base).driver(),
            )
            .await;
        });
        drop(runtime);
        provider.force_flush().unwrap();
        assert_eq!(
            ending(&exported, stalled.trim_start_matches("/api/")).as_deref(),
            Some("timeout"),
            "{capability_name} {stalled}"
        );
        provider.shutdown().unwrap();
    }
}
