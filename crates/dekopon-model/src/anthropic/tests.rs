use super::*;
use crate::{
    asset::DiskBlob,
    error::ProtocolFailure,
    inference::{InferenceModel, ModelClient},
    mock::{MockResponse, MockServer, ModelCall},
    model::{CompletionOptions, ContentPart, ModelMessage},
};
use serde_json::{Value, json};

fn client(server: &MockServer) -> ModelClient {
    let client = AnthropicClient::new(
        "chat",
        "claude",
        "fixture-key".into(),
        Duration::from_secs(20),
        &[],
    )
    .unwrap();
    assert_eq!(client.endpoint, "https://api.anthropic.com/v1/messages");
    ModelClient::Anthropic(client.with_loopback_endpoint(&server.base_url()).unwrap())
}

fn control() -> TurnControl {
    TurnControl::new(
        tokio::sync::watch::channel(false).1,
        Duration::from_secs(20),
    )
    .unwrap()
}

const START: &str = r#"data: {"type":"message_start","message":{"usage":{"input_tokens":7,"cache_creation_input_tokens":11,"cache_read_input_tokens":101,"output_tokens":1}}}

"#;
const TEXT: &str = r#"data: {"type":"ping"}

data: {"type":"extension"}

data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"new_delta"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"first"}}

"#;
const TAIL: &str = r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" second"}}

data: {"type":"content_block_stop","index":0}

data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":8}}

data: {"type":"message_stop"}

"#;

#[tokio::test]
async fn retained_opening_instructions_stay_with_their_turns() {
    crate::mock::assert_turn_instructions(async |request| {
        request::encode("chat", request).await.unwrap()
    })
    .await;
}

#[tokio::test]
async fn anthropic_streams_before_stop_and_counts_cache_tokens_once() {
    let image = vec![7; 100_001];
    let (response, _, release) =
        MockResponse::sse(&format!("{START}{TEXT}{TAIL}")).stalled_after(START.len() + TEXT.len());
    let server = MockServer::start(vec![response]);
    let mut deltas = Vec::new();
    let (turn, span) = crate::trace_capture::exported_model_span(client(&server).generate(
        GenerateRequest {
            messages: &[ModelMessage::user_with_parts(vec![
                ContentPart::Text("look".into()),
                ContentPart::Image {
                    mime: "image/png".into(),
                    data: DiskBlob::from_bytes(&image).unwrap().into(),
                },
            ])],
            tools: &[],
            options: &CompletionOptions::default(),
        },
        &mut |event| {
            if let TurnEvent::TextDelta(text) = event {
                if deltas.is_empty() {
                    release.send(()).unwrap();
                }
                deltas.push(text.as_str().to_owned());
            }
            ControlFlow::Continue(())
        },
        &control(),
    ))
    .await;
    let turn = turn.unwrap();
    crate::trace_capture::assert_answer(
        &span,
        "anthropic",
        "anthropic",
        ("chat", "claude"),
        &[
            ("gen_ai.usage.input_tokens", 7 + 11 + 101),
            ("gen_ai.usage.cache_read.input_tokens", 101),
            ("gen_ai.usage.cache_write.input_tokens", 11),
            ("gen_ai.usage.output_tokens", 8),
            ("usage.total_tokens", 127),
        ],
    );
    assert_eq!(deltas, ["first", " second"]);
    assert_eq!(turn.content.as_deref(), Some("first second"));
    assert_eq!(
        turn.usage.unwrap(),
        dekopon_model_token_governor::ModelUsage {
            input_tokens: Some(119),
            cached_input_tokens: Some(101),
            cache_write_tokens: Some(11),
            output_tokens: Some(8),
            total_tokens: Some(127),
            reasoning_output_tokens: None,
            cost: None,
        }
    );
    use base64::Engine as _;
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_str(requests[0].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(
        body["messages"][0]["content"][1],
        json!({
            "type":"image","source":{"type":"base64","media_type":"image/png","data":base64::engine::general_purpose::STANDARD.encode(&image)},
            "cache_control":{"type":"ephemeral"}
        })
    );
}

#[tokio::test]
async fn only_anthropic_credit_errors_allow_failover_on_bad_requests() {
    for (message, expected) in [
        (
            "Your credit balance is too low to access the Anthropic API. Please add credits.",
            true,
        ),
        ("invalid request: fixture-key", false),
        ("Your credit balance is too lowish", false),
    ] {
        let server = MockServer::start(vec![
            MockResponse::failure(
                400,
                json!({"error":{"type":"invalid_request_error","message":message}}),
            )
            .header("request-id", "fixture-key"),
        ]);
        let mut call = ModelCall::default();
        let error = call
            .generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert_eq!(error.allows_failover(), expected);
        let class = expected.then_some(crate::error::FailureClass::OutOfCredit);
        assert_eq!(error.class(), class);
        assert_eq!(
            call.trace.field("error.class"),
            class.map(|class| format!("{:?}", class.as_str()))
        );
        assert!(matches!(&error, InferenceError::Provider(failure) if failure.status == Some(400)));
        assert!(!format!("{error:?} {}", call.trace.text()).contains("fixture-key"));
        assert!(call.retries.is_empty());
    }
    assert!(
        !InferenceError::Provider(crate::error::ProviderFailure::new(
            400,
            "Your credit balance is too low"
        ))
        .allows_failover()
    );
}

#[tokio::test]
async fn an_anthropic_billing_or_size_refusal_is_classed_by_its_status() {
    use crate::error::FailureClass::{ContextTooLong, OutOfCredit};
    for (status, kind, class) in [
        (402, "billing_error", OutOfCredit),
        (413, "request_too_large", ContextTooLong),
    ] {
        let server = MockServer::start(vec![MockResponse::failure(
            status,
            json!({"type":"error","error":{"type":kind,"message":"refused"}}),
        )]);
        let error = ModelCall::default()
            .generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert_eq!(error.class(), Some(class));
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_and_ping_keep_the_retry_deadline_and_saved_failure() {
    use tokio::time::{Instant, advance};

    let body = format!("{START}{TEXT}{TAIL}");
    let after_ping_and_extension = body.find(r#"data: {"type":"content_block_start""#).unwrap();
    let (response, _, release) = MockResponse::sse(&body).stalled_after(after_ping_and_extension);
    let server = MockServer::start(vec![MockResponse::failure(503, json!({})), response]);
    let client = client(&server);
    let control = TurnControl::new(
        tokio::sync::watch::channel(false).1,
        Duration::from_secs(300),
    )
    .unwrap();
    let mut call = ModelCall::default();
    let trace = call.trace.clone();
    let deadline = Instant::now() + Duration::from_secs(80);
    let error = {
        let mut run = std::pin::pin!(call.run(&client, &control, &[2]));
        while !trace.text().contains("unknown.anthropic.event") {
            assert!(futures_util::poll!(&mut run).is_pending());
            tokio::task::yield_now().await;
        }
        advance(deadline - Instant::now() - Duration::from_secs(1)).await;
        assert!(futures_util::poll!(&mut run).is_pending());
        advance(Duration::from_secs(1)).await;
        run.await.unwrap_err()
    };
    drop(release);
    assert_eq!(Instant::now(), deadline);
    assert_eq!(call.retries, [deadline]);
    assert_eq!(call.answered_retries, 0);
    assert!(error.allows_failover());
    assert!(matches!(error, InferenceError::Provider(context) if context.status == Some(503)));
}

#[tokio::test(start_paused = true)]
async fn anthropic_retries_a_silent_disconnect_but_never_replays_visible_text() {
    let prefix = format!("{START}{TEXT}");
    let server = MockServer::start(vec![
        MockResponse::sse(START),
        MockResponse::sse(&prefix).split(7),
    ]);
    let mut call = ModelCall::default();
    let result = call.run(&client(&server), &control(), &[2]).await;
    assert!(matches!(
        result,
        Err(InferenceError::Protocol(ProtocolFailure::MissingTerminal))
    ));
    assert_eq!(call.text, ["first"]);
    assert_eq!(server.connections(), 2);
}

#[tokio::test]
async fn cancelling_an_anthropic_stream_stops_the_read() {
    crate::mock::assert_stream_cancelled(MockResponse::sse(START), client).await;
}

#[tokio::test]
async fn malformed_tool_input_never_yields_a_call() {
    let server = MockServer::start(vec![MockResponse::sse(&format!(
        r#"{START}data: {{"type":"content_block_start","index":0,"content_block":{{"type":"tool_use","id":"id","name":"bash","input":{{}}}}}}

data: {{"type":"content_block_delta","index":0,"delta":{{"type":"input_json_delta","partial_json":"["}}}}

data: {{"type":"content_block_stop","index":0}}

"#
    ))]);
    let result = ModelCall::default()
        .generate(&client(&server), &control())
        .await;
    assert!(matches!(
        result,
        Err(InferenceError::Protocol(ProtocolFailure::Decode(_)))
    ));
}

#[tokio::test]
async fn an_anthropic_stream_error_preserves_partial_usage_and_redacts_the_key() {
    let error = r#"data: {"type":"error","error":{"type":"api_error","message":"refused fixture-key"}}

"#;
    let server = MockServer::start(vec![MockResponse::sse(&format!("{START}{TEXT}{error}"))]);
    let ModelClient::Anthropic(client) = client(&server) else {
        panic!("expected Anthropic")
    };
    let attempt = client
        .attempt(
            GenerateRequest {
                messages: &[ModelMessage::user("hi")],
                tools: &[],
                options: &CompletionOptions::default(),
            },
            &mut |_| ControlFlow::Continue(()),
            &control(),
        )
        .await;
    let Err(InferenceError::Provider(failure)) = attempt.result else {
        panic!("expected a stream error")
    };
    assert_eq!(failure.code.as_deref(), Some("api_error"));
    assert!(!format!("{failure:?}").contains("fixture-key"));
    let usage = attempt.usage.unwrap();
    assert_eq!(usage.input_tokens, Some(119));
    assert_eq!(usage.output_tokens, None);
}

#[tokio::test]
async fn tool_calls_and_reasoning_are_first_content_and_empty_blocks_are_not() {
    let opened = |block: serde_json::Value| serde_json::json!({"type":"content_block_start","index":0,"content_block":block});
    let delta = |delta: serde_json::Value| serde_json::json!({"type":"content_block_delta","index":0,"delta":delta});
    let thinking = opened(serde_json::json!({"type":"thinking","thinking":"","signature":""}));
    for (events, content) in [
        (vec![], false),
        (
            vec![opened(serde_json::json!({"type":"text","text":""}))],
            false,
        ),
        (
            vec![opened(serde_json::json!({"type":"later_kind","data":""}))],
            false,
        ),
        (vec![thinking.clone()], false),
        (
            vec![
                thinking.clone(),
                delta(serde_json::json!({"type":"thinking_delta","thinking":""})),
                delta(serde_json::json!({"type":"signature_delta","signature":"signed"})),
            ],
            false,
        ),
        (
            vec![
                thinking,
                delta(serde_json::json!({"type":"thinking_delta","thinking":"First"})),
            ],
            true,
        ),
        (
            vec![opened(
                serde_json::json!({"type":"tool_use","id":"id","name":"bash","input":{}}),
            )],
            true,
        ),
    ] {
        let events: String = events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect();
        let server = MockServer::start(vec![MockResponse::sse(&format!(
            "{START}{events}data: malformed\n\n"
        ))]);
        let mut call = ModelCall::default();
        call.generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert!(call.trace.field("timing.first_event_ms").is_some());
        assert_eq!(
            call.trace.field("timing.first_content_ms").is_some(),
            content,
            "{events}"
        );
    }
}
