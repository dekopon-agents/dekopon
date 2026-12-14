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
    let mut bytes = Vec::new();
    let message = Message::new(serde_json::to_vec(&value).unwrap())
        .add_header(Header::new(
            ":message-type",
            HeaderValue::String("event".into()),
        ))
        .add_header(Header::new(":event-type", HeaderValue::String(kind.into())));
    write_message_to(&message, &mut bytes).unwrap();
    bytes
}

fn text(value: &str) -> Vec<u8> {
    event(
        "contentBlockDelta",
        json!({"contentBlockIndex":0, "delta":{"text":value}}),
    )
}

fn finish() -> Vec<u8> {
    [
        event("contentBlockStop", json!({"contentBlockIndex":0})),
        event("messageStop", json!({"stopReason":"end_turn"})),
        event(
            "metadata",
            json!({"usage":{"inputTokens":41,"outputTokens":7,"totalTokens":48}}),
        ),
    ]
    .concat()
}

#[tokio::test]
async fn text_reaches_the_observer_before_bedrock_finishes() {
    let prefix = text("first");
    let (response, _, release) =
        MockResponse::event_stream([prefix.clone(), text(" second"), finish()].concat())
            .stalled_after(prefix.len());
    let server = MockServer::start(vec![response]);
    let mut deltas = Vec::new();
    let turn = client(&server)
        .generate(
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
        )
        .await
        .unwrap();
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
    let body = [
        event("futureEvent", json!({})),
        event(
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"future":{"more":1}}}),
        ),
        text("answer"),
        finish(),
    ]
    .concat();
    let server = MockServer::start(vec![
        MockResponse::failure(429, json!({})),
        MockResponse::event_stream(body).split(11),
    ]);
    let mut call = ModelCall::default();
    call.run(&client(&server), &control(), &[2]).await.unwrap();
    assert_eq!(call.text, ["answer"]);
    assert_eq!(call.answered_retries, 1);
    assert_eq!(server.connections(), 2);
}

#[tokio::test]
async fn a_broken_bedrock_stream_never_replays_visible_output_or_accepts_a_partial_tool() {
    let mut broken = finish();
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
    let (response, ready, release) = MockResponse::event_stream(text("late")).stalled();
    let server = MockServer::start(vec![response]);
    let (cancel, watch) = tokio::sync::watch::channel(false);
    let control = TurnControl::new(watch, Duration::from_secs(10)).unwrap();
    let client = client(&server);
    let mut call = ModelCall::default();
    let (result, ()) = tokio::join!(call.generate(&client, &control), async {
        ready.await.unwrap();
        cancel.send(true).unwrap();
    });
    drop(release);
    assert!(matches!(result, Err(InferenceError::Cancelled)));
    assert!(call.text.is_empty());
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
