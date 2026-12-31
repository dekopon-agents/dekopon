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
    let client = bedrock("demo:1");
    assert_eq!(
        client.endpoint(),
        "https://bedrock-runtime.us-west-2.amazonaws.com/model/demo%3A1/converse-stream"
    );
    ModelClient::Bedrock(client.with_loopback_endpoint(&server.base_url()).unwrap())
}

fn bedrock(model: &str) -> BedrockClient {
    BedrockClient::new(
        "chat",
        model,
        "US-WEST-2",
        Some("fixture-bearer".into()),
        Duration::from_secs(20),
        &[],
    )
    .unwrap()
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
    crate::mock::assert_turn_instructions(async |request| {
        request::encode("demo:1", request).unwrap()
    })
    .await;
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
    let unavailable = frame(
        "error",
        ":error-code",
        "serviceUnavailableException",
        json!({}),
    );
    for (failure, opening, code, word, status) in [
        (
            MockResponse::event_stream([text(""), throttle()].concat()),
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

#[tokio::test]
async fn claude_reuses_the_prompt_through_the_first_checkpoint_on_a_tool_step() {
    use crate::replay::ReplayMessage;
    let start = event(
        "contentBlockStart",
        json!({"contentBlockIndex":0,"start":{"toolUse":{"toolUseId":"call_1","name":"read"}}}),
    );
    let server = MockServer::start(vec![
        MockResponse::event_stream([start, finish("tool_use")].concat()),
        MockResponse::event_stream([text("done"), finish("end_turn")].concat()),
    ]);
    let client = bedrock("us.anthropic.claude-sonnet-4-5-20250929-v1:0")
        .with_loopback_endpoint(&server.base_url())
        .unwrap();
    let tools = [crate::model::ModelTool {
        name: "read".into(),
        description: "Read a note".into(),
        parameters: json!({"type":"object"}),
    }];
    let mut messages = vec![
        ModelMessage::system("fixed"),
        ModelMessage::system("   "),
        ModelMessage::system("notice"),
        ModelMessage::Journal {
            message: ReplayMessage::User(vec!["prior".into()]),
        },
        ModelMessage::Assistant {
            turn: AssistantTurn::new(Some("earlier".into()), vec![], None),
        },
        ModelMessage::user("read \"this\"\nplease"),
    ];
    let options = CompletionOptions::default()
        .with_stable_system(2)
        .with_instruction_prefix(3)
        .with_stable_prefix(5);
    for step in 0..2 {
        let turn = client
            .generate(
                GenerateRequest {
                    messages: &messages,
                    tools: &tools,
                    options: &options,
                },
                &mut |_| ControlFlow::Continue(()),
                &control(),
            )
            .await
            .unwrap();
        if step == 0 {
            messages.push(ModelMessage::Assistant { turn });
            messages.push(ModelMessage::tool("call_1", "result"));
        }
    }
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let point = json!({"cachePoint":{"type":"default"}});
    let first = requests[0].split_once("\r\n\r\n").unwrap().1;
    let second = requests[1].split_once("\r\n\r\n").unwrap().1;
    let (messages, settings) = first.split_once(r#"],"system":"#).unwrap();
    let (prefix, _) = messages.rsplit_once(r#",{"cachePoint":"#).unwrap();
    assert!(prefix.ends_with(r#"{"text":"read \"this\"\nplease"}"#));
    assert!(second.starts_with(prefix));
    assert_eq!(settings, second.split_once(r#"],"system":"#).unwrap().1);
    for (index, body) in [first, second].into_iter().enumerate() {
        let payload: Value = serde_json::from_str(body).unwrap();
        assert_eq!(
            payload["system"],
            json!([{"text":"fixed"}, point, {"text":"notice"}])
        );
        let messages = payload["messages"].as_array().unwrap();
        assert_eq!(messages[0]["content"], json!([{"text":"prior"},point]));
        assert_eq!(messages.last().unwrap()["content"][1], point);
        assert_eq!(body.matches(r#""cachePoint""#).count(), 3);
        if index == 1 {
            assert!(messages[4]["content"][0]["toolResult"].is_object());
        }
    }
}

#[tokio::test]
async fn only_anthropic_ids_get_checkpoints_and_coincident_anchors_share_one() {
    let messages = [
        ModelMessage::system("fixed"),
        ModelMessage::user("question"),
    ];
    let options = CompletionOptions::default().with_stable_prefix(2);
    for (model, cached) in [
        ("anthropic.claude-sonnet-4-5-20250929-v1:0", true),
        ("openai.gpt-oss-20b-1:0", false),
        ("alias", false),
        ("nonanthropic.model", false),
    ] {
        let chunks = request::encode(
            model,
            GenerateRequest {
                messages: &messages,
                tools: &[],
                options: &options,
            },
        )
        .unwrap();
        let body = String::from_utf8(crate::body::collect(&chunks).await.unwrap()).unwrap();
        if cached {
            let point = json!({"cachePoint":{"type":"default"}});
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap(),
                json!({
                    "messages":[{"role":"user","content":[{"text":"question"},point]}],
                    "system":[{"text":"fixed"},point]
                })
            );
        } else {
            assert_eq!(
                body,
                r#"{"messages":[{"role":"user","content":[{"text":"question"}]}],"system":[{"text":"fixed"}]}"#,
                "{model}"
            );
        }
    }
}

fn throttle() -> Vec<u8> {
    frame(
        "exception",
        ":exception-type",
        "throttlingException",
        json!({}),
    )
}

fn cached_usage() -> Vec<u8> {
    event(
        "metadata",
        json!({"usage":{
            "inputTokens":11, "cacheReadInputTokens":90, "cacheWriteInputTokens":10,
            "outputTokens":9, "totalTokens":20
        }}),
    )
}

#[tokio::test(start_paused = true)]
async fn throttles_charge_only_started_attempts_and_the_retry_counts_all_input() {
    use crate::{
        inference::CallBudget,
        model::LiveText,
        trace_capture::{TraceCapture, assert_answer},
    };
    use dekopon_model_token_governor::{
        Budget, Call, Estimate, MeterSpec, Metering, Tokens, UnixMillis, Via,
    };
    use std::sync::Arc;

    let call = Call {
        agent: "reviewer".parse().unwrap(),
        model: "chat".into(),
        backend: "bedrock",
        via: Via::Agent,
        effort: None,
    };
    let answer = [
        text("done"),
        event("messageStop", json!({"stopReason":"end_turn"})),
        cached_usage(),
    ]
    .concat();
    let reasoning = event(
        "contentBlockDelta",
        json!({
            "contentBlockIndex":0,"delta":{"reasoningContent":{"text":"thinking"}}
        }),
    );
    for (before, charge, reported) in [
        (Vec::new(), 0, false),
        (text(""), 0, false),
        (text("12345678"), 1_219, false),
        (reasoning, 1_217, false),
        (cached_usage(), 120, true),
    ] {
        let server = MockServer::start(vec![
            MockResponse::event_stream([before, throttle()].concat()),
            MockResponse::event_stream(answer.clone()),
        ]);
        let budget = Budget::new(
            call.agent.clone(),
            None,
            &[MeterSpec::Rolling {
                limit: Tokens(10_000),
                period: Duration::from_secs(3600),
            }],
            UnixMillis(0),
        );
        let metering = Arc::new(Metering::new(vec![budget], Arc::new(|| UnixMillis(0))));
        let trace = TraceCapture::default();
        let client = client(&server);
        let options = CompletionOptions::default().with_live_text(LiveText::Hidden);
        let control = control();
        let messages = [ModelMessage::user("hello")];
        let mut observe = |_| ControlFlow::Continue(());
        let mut usage = None;
        let mut run = std::pin::pin!(trace.export_attempts(client.generate_with_budget(
            GenerateRequest {
                messages: &messages,
                tools: &[],
                options: &options,
            },
            &mut observe,
            &control,
            Some(CallBudget {
                metering: &metering,
                call: &call,
                estimate: Estimate {
                    input: Tokens(1_217),
                    output_reserve: Tokens(256),
                },
                first: None,
                admitted: &|| Ok(()),
                report: &|_, _, _| {},
            }),
            &mut usage,
        )));
        let used = || metering.statuses(&call.agent).unwrap()[0].1.used.0;
        let waiting = std::time::Instant::now();
        let mut advanced = false;
        let (result, attempts) = loop {
            assert!(waiting.elapsed() < Duration::from_secs(20));
            if let std::task::Poll::Ready(result) = futures_util::poll!(&mut run) {
                break result;
            }
            if !advanced && trace.field("timing.total_ms").is_some() {
                assert_eq!(used(), charge);
                tokio::time::advance(Duration::from_secs(2)).await;
                advanced = true;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(result.unwrap().content.as_deref(), Some("done"));
        assert_eq!(used(), charge + 120);
        assert_eq!(server.connections(), 2);
        let [failed, retry] = attempts.as_slice() else {
            panic!("expected exactly one retry")
        };
        assert_eq!(
            crate::trace_capture::exported(failed, "error.type"),
            ["429"]
        );
        let counts = [
            ("gen_ai.usage.input_tokens", 111),
            ("gen_ai.usage.cache_read.input_tokens", 90),
            ("gen_ai.usage.cache_write.input_tokens", 10),
            ("gen_ai.usage.output_tokens", 9),
            ("usage.total_tokens", 120),
        ];
        assert_answer(retry, "bedrock", "aws.bedrock", ("chat", "demo:1"), &counts);
        if reported {
            assert_answer(
                failed,
                "bedrock",
                "aws.bedrock",
                ("chat", "demo:1"),
                &counts,
            );
        }
    }
}

#[tokio::test]
async fn throttling_after_visible_text_preserves_the_error_without_replaying() {
    let server = MockServer::start(vec![MockResponse::event_stream(
        [text("12345678"), throttle()].concat(),
    )]);
    let mut call = ModelCall::default();
    let error = call
        .generate(&client(&server), &control())
        .await
        .unwrap_err();
    assert!(matches!(error, InferenceError::RateLimited(_)));
    assert!(error.allows_failover());
    assert_eq!(call.text, ["12345678"]);
    assert!(call.retries.is_empty());
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn malformed_usage_is_a_protocol_failure() {
    for field in [
        "cacheReadInputTokens",
        "cacheWriteInputTokens",
        "totalTokens",
    ] {
        let usage = event(
            "metadata",
            json!({"usage":{"inputTokens":1,"outputTokens":2,field:"bad"}}),
        );
        let server = MockServer::start(vec![MockResponse::event_stream(
            [
                text("done"),
                event("messageStop", json!({"stopReason":"end_turn"})),
                usage,
            ]
            .concat(),
        )]);
        let error = ModelCall::default()
            .generate(&client(&server), &control())
            .await
            .unwrap_err();
        assert!(
            matches!(error, InferenceError::Protocol(ProtocolFailure::Decode(_))),
            "{field}"
        );
    }
}
