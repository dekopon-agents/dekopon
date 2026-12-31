use super::*;
use crate::{
    error::AuthError,
    http::Progress,
    mock::{MockResponse, MockServer, ModelCall},
    model::{LiveText, ModelKey, assistant_message},
    stream::ModelText,
};
use serde_json::json;
use tokio::{sync::watch, time};

struct CancelledBeforeModel;

impl ReplayModel for CancelledBeforeModel {
    fn resolved_key(&self, _: &CompletionOptions) -> ModelKey {
        ModelKey::fixture()
    }

    async fn exchange<'a>(
        &'a self,
        _request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        _control: &'a TurnControl,
        _progress: &'a mut Progress,
        _identity: &'a ModelKey,
    ) -> Result<AssistantTurn, InferenceError> {
        for text in ["partial ", "answer canary"] {
            assert!(
                observe(StreamEvent::Text(ModelText::from_model(text.to_owned()))).is_continue()
            );
        }
        Err(InferenceError::Cancelled)
    }
}

#[tokio::test]
async fn cancellation_with_admitted_opaque_reasoning_flushes_all_held_text_once() {
    let turn = AssistantTurn::new(None, Vec::new(), None).with_codex_continuation(
        vec![serde_json::json!({"type":"reasoning","encrypted_content":"synthetic-opaque"})],
        ModelKey::fixture(),
        None,
    );
    let messages = [assistant_message(&turn)];
    let options = CompletionOptions::default();
    let control = TurnControl::new(
        tokio::sync::watch::channel(false).1,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let mut events = Vec::new();
    let result = retry_opaque(
        &CancelledBeforeModel,
        GenerateRequest {
            messages: &messages,
            tools: &[],
            options: &options,
        },
        &mut |event| {
            events.push(event);
            ControlFlow::Break(())
        },
        &control,
        &mut Progress::new(),
    )
    .await;
    assert!(matches!(result, Err(InferenceError::Cancelled)));
    let [TurnEvent::TextDelta(text)] = events.as_slice() else {
        panic!("one coalesced partial answer");
    };
    assert_eq!(text.as_str(), "partial answer canary");
}

#[tokio::test(start_paused = true)]
async fn held_text_ends_the_retry_before_model_verification() {
    let turn = control(600);
    let attempt = turn.for_attempt(Some(Instant::now() + RETRY_BUDGET));
    let mut stream = ReplayStream::Holding(String::new());
    let mut events = Vec::new();
    let mut collect = |event| {
        events.push(event);
        ControlFlow::Continue(())
    };
    assert!(
        stream
            .observe(
                StreamEvent::Text(ModelText::from_model("answer".into())),
                &attempt,
                &mut collect
            )
            .is_continue()
    );
    time::advance(Duration::from_secs(81)).await;
    attempt.check().unwrap();
    assert!(
        stream
            .observe(StreamEvent::ModelVerified, &attempt, &mut collect)
            .is_continue()
    );
    let [TurnEvent::RetryAnswered, TurnEvent::TextDelta(text)] = events.as_slice() else {
        panic!("one notice followed by verified text");
    };
    assert_eq!(text.as_str(), "answer");
}

struct MismatchAfterVerification(std::sync::atomic::AtomicUsize);

impl ReplayModel for MismatchAfterVerification {
    fn resolved_key(&self, _: &CompletionOptions) -> ModelKey {
        ModelKey::fixture()
    }
    async fn exchange<'a>(
        &'a self,
        _request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        _control: &'a TurnControl,
        _progress: &'a mut Progress,
        _identity: &'a ModelKey,
    ) -> Result<AssistantTurn, InferenceError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _flow = observe(StreamEvent::ModelVerified);
        let _flow = observe(StreamEvent::Text(ModelText::from_model(
            "visible".to_owned(),
        )));
        Err(crate::error::ProtocolFailure::ContinuationMismatch.into())
    }
}

#[tokio::test]
async fn a_mismatch_after_verification_never_appends_a_second_attempt() {
    let model = MismatchAfterVerification(std::sync::atomic::AtomicUsize::new(0));
    let turn = AssistantTurn::new(None, Vec::new(), None).with_codex_continuation(
        vec![serde_json::json!({"type":"reasoning"})],
        ModelKey::fixture(),
        None,
    );
    let messages = [assistant_message(&turn)];
    let options = CompletionOptions::default();
    let control = TurnControl::new(
        tokio::sync::watch::channel(false).1,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let mut seen = String::new();
    let result = retry_opaque(
        &model,
        GenerateRequest {
            messages: &messages,
            tools: &[],
            options: &options,
        },
        &mut |event| {
            let TurnEvent::TextDelta(text) = event else {
                panic!("unexpected retry")
            };
            seen.push_str(text.as_str());
            ControlFlow::Continue(())
        },
        &control,
        &mut Progress::new(),
    )
    .await;
    assert!(matches!(
        result,
        Err(InferenceError::Protocol(
            crate::error::ProtocolFailure::ContinuationMismatch
        ))
    ));
    assert_eq!(seen, "visible");
    assert_eq!(model.0.load(std::sync::atomic::Ordering::Relaxed), 1);
}

const ANSWER: &str = include_str!("../fixtures/openrouter-answer.sse");
const PARTIAL: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n";

fn compatible_client(server: &MockServer) -> OpenAiClient {
    OpenAiClient::new(
        server.base_url(),
        "fixture",
        None,
        Duration::from_secs(10),
        &[],
    )
    .unwrap()
}

fn compatible(server: &MockServer) -> ModelClient {
    ModelClient::OpenAiCompatible(compatible_client(server))
}

fn failure(status: u16) -> MockResponse {
    MockResponse::failure(status, json!({"error":{"message":"temporary"}}))
}

fn control(seconds: u64) -> TurnControl {
    TurnControl::new(watch::channel(false).1, Duration::from_secs(seconds)).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_520_repeats_the_same_request_and_delivers_one_answer() {
    let server = MockServer::start(vec![
        failure(520).header("x-request-id", "first"),
        MockResponse::sse(ANSWER).header("x-request-id", "second"),
    ]);
    let mut call = ModelCall::default();
    let turn = call
        .run(&compatible(&server), &control(30), &[2])
        .await
        .unwrap();
    assert_eq!(turn.content.as_deref(), Some("done"));
    assert_eq!(call.text, ["done"]);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    let body: serde_json::Value =
        serde_json::from_str(requests[0].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["prompt_cache_key"], "conversation");
    let trace = call.trace.text();
    for field in [
        "http.response.status_code=520",
        "provider.request_id=\"first\"",
        "http.response.status_code=200",
        "provider.request_id=\"second\"",
    ] {
        assert!(trace.contains(field), "{trace}");
    }
}

#[tokio::test(start_paused = true)]
async fn three_520s_return_the_last_failure_with_its_cause() {
    let server = MockServer::start(vec![
        failure(520),
        failure(520),
        MockResponse::failure(
            520,
            json!({"error":{"message":"last failure","code":"busy"}}),
        )
        .header("x-request-id", "last"),
        MockResponse::sse(ANSWER),
    ]);
    let mut call = ModelCall::default();
    let error = call
        .run(&compatible(&server), &control(30), &[2, 5])
        .await
        .unwrap_err();
    let InferenceError::Provider(context) = error else {
        panic!("{error:?}")
    };
    assert_eq!(context.status, Some(520));
    assert_eq!(context.request_id.as_deref(), Some("last"));
    assert_eq!(context.diagnostic, "last failure");
    assert_eq!(context.code.as_deref(), Some("busy"));
    assert!(call.text.is_empty());
    assert_eq!(server.connections(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_stream_failure_after_observed_text_ends_the_call() {
    let server = MockServer::start(vec![
        failure(503),
        MockResponse::sse(PARTIAL),
        MockResponse::sse(ANSWER),
    ]);
    let mut call = ModelCall::default();
    let result = call.run(&compatible(&server), &control(30), &[2]).await;
    assert!(matches!(
        result,
        Err(InferenceError::Protocol(ProtocolFailure::MissingTerminal))
    ));
    assert_eq!(call.text, ["partial"]);
    assert_eq!(server.connections(), 2);
}

fn hidden_call() -> ModelCall {
    ModelCall {
        live_text: LiveText::Hidden,
        ..ModelCall::default()
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_failure_after_hidden_text_repeats_the_same_request() {
    for broken in [
        MockResponse::sse(PARTIAL),
        MockResponse::sse(&format!("{PARTIAL}{ANSWER}")).interrupted_at(PARTIAL.len()),
    ] {
        let server = MockServer::start(vec![broken, MockResponse::sse(ANSWER)]);
        let mut call = hidden_call();
        let turn = call
            .run(&compatible(&server), &control(30), &[2])
            .await
            .unwrap();
        assert_eq!(turn.content.as_deref(), Some("done"));
        assert_eq!(call.text, ["partial", "done"]);
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
    }
}

#[tokio::test(start_paused = true)]
async fn hidden_text_lost_past_the_retry_limit_ends_the_call_without_announcing_a_retry() {
    let body = format!("{PARTIAL}{PARTIAL}");
    let (answer, _ready, release) = MockResponse::sse(&body).stalled_after(PARTIAL.len());
    let server = MockServer::start(vec![failure(503), answer, MockResponse::sse(ANSWER)]);
    let client = compatible(&server);
    let control = control(600);
    let mut call = hidden_call();
    let trace = call.trace.clone();
    let (result, ()) = tokio::join!(call.run(&client, &control, &[2]), async {
        while trace.field("timing.first_event_ms").is_none() {
            tokio::task::yield_now().await;
        }
        time::advance(RETRY_BUDGET).await;
        release.send(()).unwrap();
    });
    assert!(result.unwrap_err().allows_failover());
    assert_eq!(call.retries.len(), 1);
    assert_eq!(server.connections(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_content_filter_error_keeps_its_trace_and_overrides_retryable_statuses() {
    let body = json!({"error":{"code":"content_filter","message":"blocked"}});
    for status in [200, 429, 503] {
        let response = if status == 200 {
            MockResponse::sse(&format!("data: {body}\n\n"))
        } else {
            MockResponse::failure(status, body.clone())
        };
        let server = MockServer::start(vec![
            response.header("x-request-id", "filtered"),
            MockResponse::sse(ANSWER),
        ]);
        let mut call = ModelCall::default();
        let error = call
            .run(&compatible(&server), &control(30), &[])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), crate::error::InferenceErrorKind::Declined);
        crate::trace_capture::assert_http_outcome(
            &call.attempts[0],
            status,
            "refused_by_service",
            opentelemetry::trace::Status::Unset,
        );
        assert_eq!(server.connections(), 1);
        assert_eq!(
            call.trace.field("http.response.status_code"),
            Some(status.to_string())
        );
        assert_eq!(
            call.trace.field("provider.code").as_deref(),
            Some("\"content_filter\"")
        );
        assert_eq!(
            call.trace.field("provider.request_id").as_deref(),
            Some("\"filtered\"")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_permanent_status_stops_retries_even_if_its_body_breaks() {
    for status in [400, 401, 402] {
        for response in [failure(status), failure(status).interrupted_at(1)] {
            let server = MockServer::start(vec![failure(500), response, MockResponse::sse(ANSWER)]);
            let mut call = ModelCall::default();
            let error = call
                .run(&compatible(&server), &control(30), &[2])
                .await
                .unwrap_err();
            let (InferenceError::Provider(context)
            | InferenceError::Authentication(AuthError::Provider(context))
            | InferenceError::Transport(TransportFailure::Http { context, .. })) = error
            else {
                panic!("{error:?}");
            };
            assert_eq!(context.status, Some(status));
            assert_eq!(server.connections(), 2);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_connections_and_silent_streams_retry_with_the_longer_delay() {
    let quota =
        |status| MockResponse::failure(status, json!({"error":{"code":"insufficient_quota"}}));
    for (response, delay) in [
        (MockResponse::hang_up(), 2),
        (
            MockResponse::sse(ANSWER)
                .interrupted_at(1)
                .header("retry-after", "4"),
            4,
        ),
        (
            MockResponse::sse(": waiting\n\n").header("retry-after", "6"),
            6,
        ),
        (failure(429).header("retry-after", "7"), 7),
        (failure(429).header("retry-after", "300"), 300),
        (quota(429).header("retry-after", "7"), 7),
        (quota(429).header("retry-after", "0"), 2),
        (quota(503), 2),
        (failure(599).header("retry-after", "1"), 2),
        (failure(502).header("retry-after", "invalid"), 2),
        (failure(503).header("retry-after", "8").interrupted_at(1), 8),
    ] {
        let server = MockServer::start(vec![response, MockResponse::sse(ANSWER)]);
        let mut call = ModelCall::default();
        call.run(&compatible(&server), &control(600), &[delay])
            .await
            .unwrap();
        assert_eq!(call.text, ["done"]);
        assert_eq!(server.connections(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_long_retry_after_returns_the_failure_without_waiting() {
    use crate::error::InferenceErrorKind;
    for (response, kind) in [
        (failure(429), InferenceErrorKind::RateLimited),
        (failure(503), InferenceErrorKind::Provider),
        (
            failure(503).interrupted_at(1),
            InferenceErrorKind::Transport,
        ),
        (
            MockResponse::sse(": waiting\n\n"),
            InferenceErrorKind::Protocol,
        ),
    ] {
        let server = MockServer::start(vec![
            response.header("retry-after", "301"),
            MockResponse::sse(ANSWER),
        ]);
        let started = time::Instant::now();
        let error = ModelCall::default()
            .run(&compatible(&server), &control(600), &[])
            .await
            .unwrap_err();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(server.connections(), 1);
        assert_eq!(error.long_retry_after(), Some(Duration::from_secs(301)));
        assert_eq!(error.kind(), kind);
        if let InferenceError::Protocol(ProtocolFailure::RetryAfter { source, .. }) = error {
            assert!(matches!(*source, ProtocolFailure::MissingTerminal));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_retry_returns_the_latest_cause_at_the_original_limit_plus_provider_waits() {
    let (answer, accepted, release) = MockResponse::sse(ANSWER).held_before_headers();
    let server = MockServer::start(vec![
        failure(503).header("retry-after", "60"),
        failure(429)
            .header("retry-after", "10")
            .header("x-request-id", "last"),
        answer,
    ]);
    let started = Instant::now();
    let client = compatible(&server);
    let control = control(600);
    let mut call = ModelCall::default();
    let deadline = started + Duration::from_secs(150);
    let (result, ()) = tokio::join!(call.run(&client, &control, &[60, 10]), async {
        accepted.await.unwrap();
        time::advance(deadline - Instant::now()).await;
    });
    drop(release);
    assert_eq!(Instant::now(), deadline);
    assert_eq!(call.retries, [started + Duration::from_secs(140), deadline]);
    assert!(
        matches!(result, Err(InferenceError::RateLimited(RateLimitError(context)))
        if context.request_id.as_deref() == Some("last"))
    );
    assert_eq!(server.connections(), 3);
}

const TOOL_START: &str = concat!(
    r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call","type":"function","function":{"name":"run","arguments":"{"}}]}}]}"#,
    "\n\n"
);
const TOOL_END: &str = concat!(
    r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}"#,
    "\n\ndata: [DONE]\n\n"
);

#[tokio::test(start_paused = true)]
async fn a_tool_only_retry_can_finish_past_the_retry_limit() {
    let (answer, _ready, release) =
        MockResponse::sse(&format!("{TOOL_START}{TOOL_END}")).stalled_after(TOOL_START.len());
    let server = MockServer::start(vec![failure(503), answer]);
    let mut call = ModelCall::default();
    let turn = call.finish_slow_retry(&compatible(&server), release).await;
    assert!(call.text.is_empty());
    assert_eq!(turn.tool_calls.len(), 1);
    assert_eq!(turn.tool_calls[0].function.arguments, "{}");
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_starts_answering_can_finish_past_the_retry_limit() {
    for (prefix, expected) in [
        (PARTIAL, "partialdone"),
        (
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n",
            "done",
        ),
    ] {
        let (answer, _ready, release) =
            MockResponse::sse(&format!("{prefix}{ANSWER}")).stalled_after(prefix.len());
        let server = MockServer::start(vec![failure(503), answer]);
        let mut call = ModelCall::default();
        let turn = call.finish_slow_retry(&compatible(&server), release).await;
        assert_eq!(turn.content.as_deref(), Some(expected));
        assert_eq!(call.text.concat(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn a_dropped_tool_fragment_on_retry_still_allows_the_last_attempt() {
    let server = MockServer::start(vec![
        failure(503),
        MockResponse::sse(TOOL_START),
        MockResponse::sse(ANSWER),
    ]);
    let mut call = ModelCall::default();
    let turn = call
        .run(&compatible(&server), &control(600), &[2, 5])
        .await
        .unwrap();
    assert!(turn.tool_calls.is_empty());
    assert_eq!(call.text, ["done"]);
    assert_eq!(call.answered_retries, 2);
    assert_eq!(server.connections(), 3);
}

#[tokio::test(start_paused = true)]
async fn stop_and_turn_deadline_preempt_a_stalled_retry() {
    for stop in [true, false] {
        let (answer, accepted, release) = MockResponse::sse(ANSWER).held_before_headers();
        let server = MockServer::start(vec![failure(503), answer]);
        let client = compatible(&server);
        let (sender, cancel) = watch::channel(false);
        let started = Instant::now();
        let control = TurnControl::new(cancel, Duration::from_secs(30)).unwrap();
        let mut call = ModelCall::default();
        let (result, ()) = tokio::join!(call.run(&client, &control, &[2]), async {
            accepted.await.unwrap();
            if stop {
                sender.send(true).unwrap();
            } else {
                time::advance(Duration::from_secs(30) - started.elapsed()).await;
            }
        });
        drop(release);
        assert_eq!(call.retries, [started + Duration::from_secs(30)]);
        if stop {
            assert!(matches!(result, Err(InferenceError::Cancelled)));
        } else {
            assert!(matches!(result, Err(InferenceError::DeadlineExceeded)));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_request_can_run_past_five_minutes() {
    let (answer, accepted, release) = MockResponse::sse(ANSWER).held_before_headers();
    let server = MockServer::start(vec![answer]);
    let client = compatible(&server);
    let control = control(600);
    let mut call = ModelCall::default();
    let (turn, ()) = tokio::join!(call.run(&client, &control, &[]), async {
        accepted.await.unwrap();
        time::advance(Duration::from_secs(301)).await;
        release.send(()).unwrap();
    });
    assert_eq!(turn.unwrap().content.as_deref(), Some("done"));
    assert_eq!(server.connections(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_wait_that_cannot_fit_returns_the_failure_immediately() {
    let later = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(3600));
    for retry in ["9", "18446744073709551615", "18446744073709551616", &later] {
        let server = MockServer::start(vec![
            failure(520),
            failure(429).header("retry-after", retry),
        ]);
        let mut call = ModelCall::default();
        let result = call.run(&compatible(&server), &control(10), &[2]).await;
        assert!(matches!(result, Err(InferenceError::RateLimited(_))));
        assert_eq!(server.connections(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn stop_and_deadline_interrupt_backoff_without_another_request() {
    enum Interrupt {
        Stop,
        Deadline,
    }
    for interrupt in [Interrupt::Stop, Interrupt::Deadline] {
        let server = MockServer::start(vec![failure(520), MockResponse::sse(ANSWER)]);
        let client = compatible(&server);
        let (stop, cancel) = watch::channel(false);
        let control = TurnControl::new(cancel, Duration::from_secs(3)).unwrap();
        let mut call = ModelCall::default();
        let trace = call.trace.clone();
        let mut request = std::pin::pin!(call.generate(&client, &control));
        while trace.field("outcome").is_none() {
            assert!(futures_util::poll!(&mut request).is_pending());
            tokio::task::yield_now().await;
        }
        match interrupt {
            Interrupt::Stop => {
                let started = time::Instant::now();
                stop.send(true).unwrap();
                assert!(matches!(request.await, Err(InferenceError::Cancelled)));
                assert_eq!(started.elapsed(), Duration::ZERO);
            }
            Interrupt::Deadline => {
                time::advance(Duration::from_secs(4)).await;
                assert!(matches!(
                    request.await,
                    Err(InferenceError::DeadlineExceeded)
                ));
            }
        }
        assert_eq!(trace.text().matches("model.complete").count(), 1);
        assert_eq!(server.connections(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_connection_retries_and_keeps_the_transport_source() {
    let server = MockServer::start(Vec::new());
    let client = compatible(&server);
    drop(server);
    let error = ModelCall::default()
        .run(&client, &control(30), &[2, 5])
        .await
        .unwrap_err();
    assert!(
        matches!(error, InferenceError::Transport(TransportFailure::Http { source, .. }) if source.is_connect())
    );
}

#[tokio::test(start_paused = true)]
async fn invalid_stream_data_and_in_band_errors_do_not_retry() {
    for data in ["data: invalid\n\n", "data: {\"error\":{\"code\":520}}\n\n"] {
        let server = MockServer::start(vec![
            failure(520),
            MockResponse::sse(data),
            MockResponse::sse(ANSWER),
        ]);
        let result = ModelCall::default()
            .run(&compatible(&server), &control(30), &[2])
            .await;
        assert!(matches!(
            result,
            Err(InferenceError::Protocol(ProtocolFailure::Decode(_)) | InferenceError::Provider(_))
        ));
        assert_eq!(server.connections(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_broken_buffered_response_retries_without_streaming() {
    let answer = json!({"choices":[{"message":{"content":"done"},"finish_reason":"stop"}]});
    let server = MockServer::start(vec![
        MockResponse::json(answer.clone()).interrupted_at(1),
        MockResponse::json(answer),
    ]);
    let client = ModelClient::OpenAiCompatible(compatible_client(&server).with_streaming(false));
    let mut call = ModelCall::default();
    let turn = call.run(&client, &control(30), &[2]).await.unwrap();
    assert_eq!(turn.content.as_deref(), Some("done"));
    assert!(call.text.is_empty());
    assert_eq!(server.connections(), 2);
}

#[tokio::test(start_paused = true)]
async fn only_unframed_truncation_retries_with_the_stream_delay() {
    for partial in [
        b"data: {\"choices\":[".as_slice(),
        b"data: {\"id\":\"\xf0\x9f",
    ] {
        let server = MockServer::start(vec![
            MockResponse::sse_bytes(partial).header("retry-after", "6"),
            MockResponse::sse(ANSWER),
        ]);
        let mut call = ModelCall::default();
        call.run(&compatible(&server), &control(30), &[6])
            .await
            .unwrap();
        assert_eq!(call.text, ["done"]);
        assert_eq!(server.connections(), 2);

        let framed = [partial, b"\n\n"].concat();
        let server = MockServer::start(vec![
            MockResponse::sse_bytes(&framed),
            MockResponse::sse(ANSWER),
        ]);
        let result = ModelCall::default()
            .run(&compatible(&server), &control(30), &[])
            .await;
        assert!(matches!(
            result,
            Err(InferenceError::Protocol(
                ProtocolFailure::Decode(_) | ProtocolFailure::Utf8(_)
            ))
        ));
        assert_eq!(server.connections(), 1);
    }
}

#[tokio::test]
async fn blank_reasoning_details_are_not_first_content() {
    for (delta, content) in [
        (serde_json::json!({"role":"assistant","content":""}), false),
        (
            serde_json::json!({"reasoning":"","reasoning_details":[{"type":"reasoning.text","text":""}]}),
            false,
        ),
        (
            serde_json::json!({"reasoning_details":[{"type":"reasoning.encrypted","data":"opaque"}]}),
            false,
        ),
        (
            serde_json::json!({"reasoning_details":[{"type":"reasoning.summary","summary":"First"}]}),
            true,
        ),
        (serde_json::json!({"reasoning_content":"First"}), true),
        (
            serde_json::json!({"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"run","arguments":""}}]}),
            true,
        ),
    ] {
        let chunk = serde_json::json!({"model":"vendor/model","choices":[{"delta":delta}]});
        let server = MockServer::start(vec![MockResponse::sse(&format!(
            "data: {chunk}\n\ndata: malformed\n\n"
        ))]);
        let mut call = crate::mock::ModelCall::default();
        call.generate(&compatible(&server), &control(20))
            .await
            .unwrap_err();
        assert_eq!(
            call.trace.field("timing.first_content_ms").is_some(),
            content,
            "{chunk}"
        );
    }
}

#[test]
fn signing_retries_and_fails_over_only_on_temporary_failures() {
    use crate::error::AwsAuthError;
    use dekopon_broker_protocol::{
        ClientError, ERROR_BROKER_STOPPING, ERROR_CAPACITY_EXHAUSTED, ERROR_UNAUTHENTICATED,
        ExchangePhase, ProtocolError, aws::AwsRefusal,
    };
    let broker = |error| AwsAuthError::Broker(Box::new(error));
    let remote = |code: &str| {
        broker(ClientError::Remote {
            code: code.into(),
            message: String::new(),
        })
    };
    let refused = AwsAuthError::Refused;
    for (cause, retry) in [
        (refused(AwsRefusal::Timeout), true),
        (refused(AwsRefusal::Unavailable), true),
        (broker(ClientError::ConnectTimeout), true),
        (
            broker(ClientError::SocketMetadata {
                source: std::io::ErrorKind::NotFound.into(),
            }),
            true,
        ),
        (
            broker(ClientError::Protocol {
                phase: ExchangePhase::Response,
                source: ProtocolError::Io {
                    source: std::io::ErrorKind::UnexpectedEof.into(),
                },
            }),
            true,
        ),
        (remote(ERROR_CAPACITY_EXHAUSTED), true),
        (remote(ERROR_BROKER_STOPPING), true),
        (remote(ERROR_UNAUTHENTICATED), false),
        (broker(ClientError::UnsafeSocket), false),
        (
            broker(ClientError::ServerIdentity {
                expected: 1,
                actual: 2,
            }),
            false,
        ),
        (refused(AwsRefusal::Refused), false),
        (refused(AwsRefusal::Invalid), false),
        (refused(AwsRefusal::Agent), false),
        (refused(AwsRefusal::Path), false),
    ] {
        let error = InferenceError::Authentication(AuthError::Aws(cause));
        assert_eq!(
            retry_delay(&error, StreamEnd::Read(None)),
            retry.then_some(Duration::ZERO),
            "{error}"
        );
        assert_eq!(error.allows_failover(), retry, "{error}");
    }
}
