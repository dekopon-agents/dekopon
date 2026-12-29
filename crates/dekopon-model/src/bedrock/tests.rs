use super::*;
use crate::{
    error::{BedrockFailure, ProtocolFailure},
    inference::{InferenceModel, ModelClient},
    mock::{MockResponse, MockServer, ModelCall},
    model::{CompletionOptions, ModelMessage},
};
use aws_smithy_eventstream::frame::write_message_to;
use aws_smithy_types::event_stream::{Header, HeaderValue, Message};
use serde_json::{Value, json};

fn client(server: &MockServer) -> ModelClient {
    let client = BedrockClient::new(
        "chat",
        "demo:1",
        "US-WEST-2",
        Some("fixture-bearer".into()),
        Duration::from_secs(20),
        &[],
    )
    .unwrap();
    assert_eq!(
        client.endpoint(),
        "https://bedrock-runtime.us-west-2.amazonaws.com/model/demo%3A1/converse-stream"
    );
    ModelClient::Bedrock(client.with_loopback_endpoint(&server.base_url()).unwrap())
}

fn control() -> TurnControl {
    TurnControl::new(
        tokio::sync::watch::channel(false).1,
        Duration::from_secs(20),
    )
    .unwrap()
}

fn event(kind: &'static str, value: Value) -> Vec<u8> {
    frame("event", ":event-type", kind, value)
}

fn frame(ty: &'static str, header: &'static str, kind: &'static str, value: Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    let message = Message::new(serde_json::to_vec(&value).unwrap())
        .add_header(Header::new(":message-type", HeaderValue::String(ty.into())))
        .add_header(Header::new(header, HeaderValue::String(kind.into())));
    write_message_to(&message, &mut bytes).unwrap();
    bytes
}

fn text(value: &str) -> Vec<u8> {
    event(
        "contentBlockDelta",
        json!({"contentBlockIndex":0, "delta":{"text":value}}),
    )
}

fn finish(reason: &str) -> Vec<u8> {
    [
        event("contentBlockStop", json!({"contentBlockIndex":0})),
        event("messageStop", json!({"stopReason":reason})),
        event(
            "metadata",
            json!({"usage":{"inputTokens":41,"outputTokens":7,"totalTokens":48}}),
        ),
    ]
    .concat()
}

#[tokio::test]
async fn retained_opening_instructions_stay_with_their_turns() {
    crate::mock::assert_turn_instructions(async |request| request::encode(request).unwrap()).await;
}

#[tokio::test]
async fn bedrock_tool_calls_with_absent_or_empty_input_return_an_empty_object() {
    for delta in [
        Vec::new(),
        event(
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":""}}}),
        ),
    ] {
        let start = event(
            "contentBlockStart",
            json!({"contentBlockIndex":0,"start":{"toolUse":{"toolUseId":"call_1","name":"decline_reply"}}}),
        );
        let server = MockServer::start(vec![MockResponse::event_stream(
            [start, delta, finish("tool_use")].concat(),
        )]);
        let turn = ModelCall::default()
            .generate(&client(&server), &control())
            .await
            .unwrap();
        let [call] = turn.tool_calls.as_slice() else {
            panic!("expected one tool call")
        };
        assert_eq!(call.function.name, "decline_reply");
        assert_eq!(call.function.arguments, "{}");
    }
}

#[tokio::test]
async fn text_reaches_the_observer_before_bedrock_finishes() {
    let prefix = text("first");
    let (response, _, release) =
        MockResponse::event_stream([prefix.clone(), text(" second"), finish("end_turn")].concat())
            .stalled_after(prefix.len());
    let server = MockServer::start(vec![response]);
    let mut deltas = Vec::new();
    let (turn, span) = crate::trace_capture::exported_model_span(client(&server).generate(
        GenerateRequest {
            messages: &[ModelMessage::user("hello")],
            tools: &[],
            options: &CompletionOptions::default(),
        },
        &mut |event| {
            if let TurnEvent::TextDelta(delta) = event {
                if deltas.is_empty() {
                    release.send(()).unwrap();
                }
                deltas.push(delta.as_str().to_owned());
            }
            ControlFlow::Continue(())
        },
        &control(),
    ))
    .await;
    let turn = turn.unwrap();
    crate::trace_capture::assert_answer(
        &span,
        "bedrock",
        "aws.bedrock",
        ("chat", "demo:1"),
        &[
            ("gen_ai.usage.input_tokens", 41),
            ("gen_ai.usage.output_tokens", 7),
            ("usage.total_tokens", 48),
        ],
    );
    assert_eq!(deltas, ["first", " second"]);
    assert_eq!(turn.content.as_deref(), Some("first second"));
    let usage = turn.usage.unwrap();
    assert_eq!(
        (usage.input_tokens, usage.output_tokens),
        (Some(41), Some(7))
    );
}

#[tokio::test(start_paused = true)]
async fn bedrock_retries_before_text_and_skips_unknown_stream_extensions() {
    use crate::trace_capture::{assert_http_outcome, exported};
    use opentelemetry::trace::Status;
    let body = [
        event("futureEvent", json!({})),
        event(
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"future":{"more":1}}}),
        ),
        text("answer"),
        finish("end_turn"),
    ]
    .concat();
    let throttled = frame(
        "exception",
        ":exception-type",
        "throttlingException",
        json!({}),
    );
    let unavailable = frame(
        "error",
        ":error-code",
        "serviceUnavailableException",
        json!({}),
    );
    for (failure, opening, code, word, status) in [
        (
            MockResponse::event_stream([text(""), throttled].concat()),
            200,
            "429",
            "over_limit",
            Status::Unset,
        ),
        (
            MockResponse::event_stream(unavailable),
            200,
            "503",
            "failed",
            Status::error(""),
        ),
        (
            MockResponse::failure(429, json!({})),
            429,
            "429",
            "over_limit",
            Status::Unset,
        ),
    ] {
        let server = MockServer::start(vec![
            failure,
            MockResponse::event_stream(body.clone()).split(11),
        ]);
        let mut call = ModelCall::default();
        call.run(&client(&server), &control(), &[2]).await.unwrap();
        assert_eq!(call.text, ["answer"]);
        assert_eq!(call.answered_retries, 1);
        assert_eq!(server.connections(), 2);
        let [first, retry] = call.attempts.as_slice() else {
            panic!("expected two model attempts")
        };
        assert_http_outcome(first, opening, word, status);
        assert_eq!(exported(first, "error.type"), [code]);
        assert_http_outcome(retry, 200, "succeeded", Status::Unset);
    }
}

#[tokio::test]
async fn a_bedrock_validation_exception_keeps_the_opening_status() {
    let invalid = frame(
        "exception",
        ":exception-type",
        "validationException",
        json!({}),
    );
    let server = MockServer::start(vec![MockResponse::event_stream(invalid)]);
    let mut call = ModelCall::default();
    let error = call
        .generate(&client(&server), &control())
        .await
        .unwrap_err();
    assert!(matches!(error, InferenceError::Provider(_)));
    let [attempt] = call.attempts.as_slice() else {
        panic!("expected one attempt")
    };
    crate::trace_capture::assert_http_outcome(
        attempt,
        200,
        "refused_by_service",
        opentelemetry::trace::Status::Unset,
    );
    assert_eq!(
        crate::trace_capture::exported(attempt, "error.type"),
        ["400"]
    );
}

#[tokio::test]
async fn a_broken_bedrock_stream_never_replays_visible_output_or_accepts_a_partial_tool() {
    let mut broken = finish("end_turn");
    *broken.last_mut().unwrap() ^= 1;
    for (tail, expected) in [
        (broken, "checksum"),
        (
            event("messageStop", json!({"stopReason":"end_turn"})),
            "usage",
        ),
        (
            event(
                "contentBlockDelta",
                json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":"{}"}}}),
            ),
            "tool",
        ),
        (Vec::new(), "terminal"),
    ] {
        let server = MockServer::start(vec![MockResponse::event_stream(
            [text("partial"), tail].concat(),
        )]);
        let mut call = ModelCall::default();
        let error = call
            .generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert!(matches!(
            (expected, error),
            (
                "checksum",
                InferenceError::Protocol(ProtocolFailure::EventStream(_))
            ) | (
                "usage",
                InferenceError::Protocol(ProtocolFailure::Bedrock(BedrockFailure::MissingUsage))
            ) | (
                "tool",
                InferenceError::Protocol(ProtocolFailure::IncompleteToolCall)
            ) | (
                "terminal",
                InferenceError::Protocol(ProtocolFailure::MissingTerminal)
            )
        ));
        assert_eq!(call.text, ["partial"]);
        assert!(call.retries.is_empty());
    }
}

#[tokio::test]
async fn cancelling_a_stalled_bedrock_stream_stops_the_read() {
    crate::mock::assert_stream_cancelled(MockResponse::event_stream(text("late")), client).await;
}

#[tokio::test]
async fn bedrock_auth_failure_redacts_the_reflected_credential() {
    let server = MockServer::start(vec![MockResponse::failure(
        403,
        json!({"message":"refused fixture-bearer"}),
    )]);
    let mut call = ModelCall::default();
    let failure = call
        .generate(&client(&server), &control())
        .await
        .unwrap_err();
    assert!(matches!(
        failure,
        InferenceError::Authentication(AuthError::Provider(_))
    ));
    assert!(!format!("{failure:?} {}", call.trace.text()).contains("fixture-bearer"));
    assert!(call.retries.is_empty());
}

#[tokio::test]
async fn tool_calls_and_reasoning_are_first_content_and_empty_blocks_are_not() {
    let opened = event("messageStart", json!({"role":"assistant"}));
    let tool = event(
        "contentBlockStart",
        json!({"contentBlockIndex":0,"start":{"toolUse":{"toolUseId":"call_1","name":"bash"}}}),
    );
    let malformed = event("contentBlockStop", json!("malformed"));
    let unknown = event(
        "contentBlockStart",
        json!({"contentBlockIndex":0,"start":{}}),
    );
    let reasoning = |text| {
        event(
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"reasoningContent":{"text":text}}}),
        )
    };
    let signature = event(
        "contentBlockDelta",
        json!({"contentBlockIndex":0,"delta":{"reasoningContent":{"signature":"signed"}}}),
    );
    for (first, content) in [
        (Vec::new(), false),
        (text(""), false),
        (unknown, false),
        (reasoning(""), false),
        (signature, false),
        (reasoning("First"), true),
        (tool, true),
    ] {
        let server = MockServer::start(vec![MockResponse::event_stream(
            [opened.clone(), first, malformed.clone()].concat(),
        )]);
        let mut call = ModelCall::default();
        call.generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert!(call.trace.field("timing.first_event_ms").is_some());
        assert_eq!(
            call.trace.field("timing.first_content_ms").is_some(),
            content
        );
    }
}

#[tokio::test]
async fn a_bedrock_size_refusal_is_classed_by_its_status() {
    for (status, class) in [
        (413, Some(crate::error::FailureClass::ContextTooLong)),
        (400, None),
    ] {
        let server = MockServer::start(vec![MockResponse::failure(
            status,
            json!({"message":"refused"}),
        )]);
        let error = ModelCall::default()
            .generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert_eq!(error.class(), class);
    }
}
