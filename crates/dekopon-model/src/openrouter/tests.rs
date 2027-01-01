use super::*;
use crate::{
    inference::InferenceModel,
    mock::{MockResponse, MockServer},
    model::{CompletionOptions, ModelTool, assistant_message},
};
use serde_json::json;
use std::num::NonZeroU32;
use tracing::instrument::WithSubscriber as _;

const TOOL: &str = include_str!("../fixtures/openrouter-tool.sse");
const ANSWER: &str = include_str!("../fixtures/openrouter-answer.sse");
const BEDROCK_SERVER_ERROR: &str = concat!(
    "data: {\"error\":{\"message\":\"Upstream error from Amazon Bedrock: ",
    "The server had an error while processing your request. Sorry about that!\"}}\n\n",
);

fn control() -> TurnControl {
    TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(3)).unwrap()
}
fn client(server: &MockServer, settings: Settings) -> OpenRouterClient {
    OpenRouterClient::new(
        "vendor/model",
        "synthetic-key".into(),
        Duration::from_secs(3),
        settings,
        &[],
    )
    .unwrap()
    .with_endpoint(server.base_url())
}
fn tool() -> ModelTool {
    ModelTool {
        name: "run".into(),
        description: "Run a synthetic script".into(),
        parameters: json!({"type":"object"}),
    }
}
async fn generate(
    client: &OpenRouterClient,
    messages: &[ModelMessage],
) -> Result<AssistantTurn, InferenceError> {
    generate_with_effort(client, messages, None).await
}
async fn generate_with_effort(
    client: &OpenRouterClient,
    messages: &[ModelMessage],
    effort: Option<dekopon_core::Effort>,
) -> Result<AssistantTurn, InferenceError> {
    client
        .generate(
            GenerateRequest {
                messages,
                tools: &[tool()],
                options: &CompletionOptions::default()
                    .with_prompt_cache_key("conversation-7")
                    .with_effort(effort),
            },
            &mut |_| ControlFlow::Continue(()),
            &control(),
        )
        .await
}
fn request_json(request: &str) -> Value {
    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap()
}
fn requests_have_only_the_authored_headers(server: &MockServer) {
    for request in server.requests() {
        let headers = request
            .split_once("\r\n\r\n")
            .unwrap()
            .0
            .to_ascii_lowercase();
        for header in headers.lines().skip(1) {
            let name = header.split_once(':').unwrap().0;
            assert!(
                matches!(
                    name,
                    "authorization"
                        | "content-type"
                        | "accept"
                        | "user-agent"
                        | "x-openrouter-cache"
                        | "content-length"
                        | "host"
                ),
                "unexpected header: {name}"
            );
        }
        assert!(headers.contains("x-openrouter-cache: false"));
        assert!(headers.contains("authorization: bearer synthetic-key"));
        assert!(headers.contains("content-type: application/json"));
        assert!(headers.contains("accept: text/event-stream"));
        assert!(headers.lines().any(|header| {
            header == concat!("user-agent: dekopon-model/", env!("CARGO_PKG_VERSION"))
        }));
        assert!(headers.contains(&format!(
            "content-length: {}",
            request.split_once("\r\n\r\n").unwrap().1.len()
        )));
        for forbidden in [
            "traceparent:",
            "http-referer:",
            "x-title:",
            "transfer-encoding:",
        ] {
            assert!(!headers.contains(forbidden));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn reasoning_details_lift_the_retry_limit_before_tool_calls() {
    let (answer, _ready, release) =
        MockResponse::sse(TOOL).stalled_after(TOOL.find("\n\n").unwrap() + 2);
    let server = MockServer::start(vec![MockResponse::failure(503, json!({})), answer]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let mut call = crate::mock::ModelCall::default();
    let turn = call.finish_slow_retry(&client, release).await;
    assert_eq!(turn.tool_calls.len(), 1);
    assert!(call.text.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_silent_retry_discards_unfinished_tool_calls() {
    let delta = json!({"tool_calls":[{"index":0,"id":"partial","type":"function",
        "function":{"name":"run","arguments":"{"}}]});
    let chunk = json!({"model":"vendor/model","choices":[{"delta":delta}]});
    let server = MockServer::start(vec![
        MockResponse::sse(&format!("data: {chunk}\n\n")).header("retry-after", "4"),
        MockResponse::sse(ANSWER),
    ]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let control = TurnControl::new(
        tokio::sync::watch::channel(false).1,
        Duration::from_secs(30),
    )
    .unwrap();
    let mut call = crate::mock::ModelCall::default();
    let turn = call.run(&client, &control, &[4]).await.unwrap();
    assert!(turn.tool_calls.is_empty());
    assert_eq!(call.text, ["done"]);
    assert_eq!(server.connections(), 2);
}

#[tokio::test]
async fn two_turns_merge_native_reasoning_and_replay_the_exact_second_request() {
    let server = MockServer::start(vec![
        MockResponse::sse(TOOL).split(1),
        MockResponse::sse(ANSWER),
    ]);
    let cold = client(&server, Settings::default());
    let client = client(&server, Settings::default());
    let mut messages = vec![ModelMessage::system("rules"), ModelMessage::user("go")];
    let trace = crate::trace_capture::TraceCapture::default();
    let mut events = Vec::new();
    let turn = client
        .generate(
            GenerateRequest {
                messages: &messages,
                tools: &[tool()],
                options: &CompletionOptions::default(),
            },
            &mut |event| {
                events.push(event);
                ControlFlow::Continue(())
            },
            &control(),
        )
        .with_subscriber(trace.subscriber())
        .await
        .unwrap();
    let usage = turn.usage.unwrap();
    assert_eq!(usage.input_tokens, Some(100));
    assert_eq!(usage.cached_input_tokens, Some(75));
    assert_eq!(usage.cache_write_tokens, Some(10));
    assert_eq!(usage.output_tokens, Some(12));
    assert_eq!(usage.reasoning_output_tokens, Some(5));
    assert_eq!(usage.total_tokens, Some(112));
    assert_eq!(turn.tool_calls.len(), 1);
    assert!(events.is_empty());
    for hidden in [
        "cipher-tail",
        "think-more",
        "signature-0",
        "signature-2",
        "standalone",
    ] {
        assert!(
            !format!(
                "{turn:?} {} {}",
                serde_json::to_string(&turn).unwrap(),
                trace.text()
            )
            .contains(hidden)
        );
    }
    messages.push(assistant_message(&turn));
    let mut restored = crate::model::history::restored(&messages);
    let mut original = messages.clone();
    let mut bodies = Vec::new();
    for (client, history) in [(&client, &mut original), (&cold, &mut restored)] {
        history.push(ModelMessage::tool("call-1", "cut, may have taken effect"));
        history.push(ModelMessage::user("check the write"));
        bodies.push(
            client
                .prepare(GenerateRequest {
                    messages: history,
                    tools: &[tool()],
                    options: &CompletionOptions::default().with_helper_history(history),
                })
                .await
                .unwrap(),
        );
    }
    assert_eq!(bodies[0], bodies[1]);
    let restored_body: Value = serde_json::from_slice(&bodies[1]).unwrap();
    assert!(restored_body["messages"][2]["reasoning_details"].is_array());
    messages.push(ModelMessage::tool("call-1", "ok"));
    let answer = generate(&client, &messages).await.unwrap();
    assert_eq!(answer.content.as_deref(), Some("done"));
    assert_eq!(answer.usage.unwrap().cache_write_tokens, None);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(request_json(&requests[0]).get("session_id").is_none());
    assert_eq!(request_json(&requests[1])["session_id"], "conversation-7");
    assert_eq!(
        request_json(&requests[1]),
        serde_json::from_str::<Value>(include_str!("../fixtures/openrouter-replay.json")).unwrap()
    );
    assert_eq!(
        request_json(&requests[0])["messages"],
        json!([{"role":"system","content":"rules"},{"role":"user","content":"go"}])
    );
    requests_have_only_the_authored_headers(&server);
}

#[tokio::test]
async fn native_reasoning_requires_the_same_tools_and_text_across_content_shapes() {
    use crate::model::ContentPart;

    let server = MockServer::start(vec![
        MockResponse::sse(TOOL),
        MockResponse::sse(&TOOL.replace("call-1", "call-2")),
    ]);
    let client = client(&server, Settings::default());
    let user = ModelMessage::user_with_parts(vec![ContentPart::Text("go".into())]);
    let first = generate(&client, std::slice::from_ref(&user))
        .await
        .unwrap();
    let second = generate(
        &client,
        &[
            user,
            assistant_message(&first),
            ModelMessage::tool("call-1", "safe"),
        ],
    )
    .await
    .unwrap();
    let mut changed = tool();
    changed.description.push('!');
    for (text, definition, result, expected) in [
        ("go", tool(), "safe", [true, true]),
        ("go", changed, "safe", [false, false]),
        ("other", tool(), "safe", [false, false]),
        ("go", tool(), "changed", [true, false]),
    ] {
        let body = client
            .prepare(GenerateRequest {
                messages: &crate::model::history::restored(&[
                    ModelMessage::user(text),
                    assistant_message(&first),
                    ModelMessage::tool("call-1", result),
                    assistant_message(&second),
                ]),
                tools: &[definition],
                options: &CompletionOptions::default(),
            })
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        for (index, present) in expected.into_iter().enumerate() {
            let message = &body["messages"][2 * index + 1];
            assert_eq!(message.get("reasoning_details").is_some(), present);
            assert_eq!(
                message["tool_calls"][0]["id"],
                format!("call-{}", index + 1)
            );
        }
    }
}

#[tokio::test]
async fn a_missing_prefix_slice_fails_before_sending() {
    let server = MockServer::start(Vec::new());
    let client = client(&server, Settings::default());
    let message = ModelMessage::Journal {
        message: ReplayMessage::User(vec![crate::text::Text::File {
            file: std::sync::Arc::new(tempfile::tempfile().unwrap()),
            offset: 0,
            len: 1,
        }]),
    };
    let result = generate(&client, &[message]).await;
    assert!(
        matches!(result, Err(InferenceError::Transport(TransportFailure::Body(error))) if error.kind() == std::io::ErrorKind::UnexpectedEof)
    );
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn text_only_assistant_replay_omits_empty_tool_calls() {
    let server = MockServer::start(vec![MockResponse::sse(ANSWER)]);
    let client = client(&server, Settings::default());
    let native = generate(&client, &[]).await.unwrap();
    for turn in [
        native,
        AssistantTurn::new(Some("portable".into()), vec![], None),
    ] {
        let messages = [assistant_message(&turn)];
        let bytes = client
            .prepare(GenerateRequest {
                messages: &messages,
                tools: &[],
                options: &CompletionOptions::default(),
            })
            .await
            .unwrap();
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(request.get("tools").is_none() && request.get("tool_choice").is_none());
        let assistant = &request["messages"][0];
        assert!(assistant.get("tool_calls").is_none());
        assert!(assistant.get("reasoning_details").is_none());
        assert_eq!(assistant["role"], "assistant");
        assert_eq!(assistant["content"].as_str(), turn.content.as_deref());
    }
}

#[test]
fn a_large_indexed_stream_completes_with_all_reasoning_and_calls() {
    let count = 50_000;
    let mut stream = RouterStream::new();
    let secrets = DiagnosticSecrets::default();
    for suffix in ["{", "}"] {
        let chunk = json!({"choices":[{"delta":{
            "reasoning_details": (0..count).map(|index| json!({
                "index": index, "text": suffix
            })).collect::<Vec<_>>(),
            "tool_calls": (0..count).map(|index| json!({
                "index": index, "id": format!("call-{index}"), "type":"function",
                "function":{"name":"run", "arguments": suffix}
            })).collect::<Vec<_>>()
        }, "finish_reason":"tool_calls"}]});
        stream
            .apply(
                serde_json::from_value(chunk).unwrap(),
                &mut |_| ControlFlow::Continue(()),
                secrets,
            )
            .unwrap();
    }
    let turn = stream
        .finish(&ModelKey::fixture(), secrets, Prefix::default())
        .unwrap();
    assert_eq!(turn.tool_calls.len(), count);
    let replay = turn.openrouter_replay().unwrap();
    assert_eq!(replay.reasoning.len(), count);
    for (index, item) in replay.reasoning.iter().enumerate() {
        assert_eq!(
            serde_json::to_value(item).unwrap(),
            json!({"index":index,"text":"{}"})
        );
        assert_eq!(turn.tool_calls[index].function.arguments, "{}");
    }
}

#[test]
fn indexed_merges_preserve_first_seen_order_and_unindexed_reasoning() {
    let mut stream = RouterStream::new();
    let secrets = DiagnosticSecrets::default();
    let chunk = json!({"choices":[{"delta":{
        "reasoning_details":[
            {"index":9,"text":"a","summary":"s","data":"d","signature":null},
            {"text":"unindexed"},
            {"index":2,"text":"b"},
            {"index":9,"text":"A","summary":"S","data":"D","signature":"first"},
            {"index":2,"text":"B"},
            {"index":9,"signature":"later"},
            {"index":null,"text":"also unindexed"}
        ],
        "tool_calls":[
            {"index":9,"id":"nine","type":"function","function":{"name":"run","arguments":"{"}},
            {"index":2,"id":"two","type":"function","function":{"name":"run","arguments":"{"}},
            {"index":2,"function":{"arguments":"}"}},
            {"index":9,"function":{"arguments":"}"}}
        ]
    },"finish_reason":"tool_calls"}]});
    stream
        .apply(
            serde_json::from_value(chunk).unwrap(),
            &mut |_| ControlFlow::Continue(()),
            secrets,
        )
        .unwrap();
    let turn = stream
        .finish(&ModelKey::fixture(), secrets, Prefix::default())
        .unwrap();
    let replay = turn.openrouter_replay().unwrap();
    assert_eq!(
        serde_json::to_value(&replay.reasoning).unwrap(),
        json!([
            {"index":9,"text":"aA","summary":"sS","data":"dD","signature":"first"},
            {"text":"unindexed"},
            {"index":2,"text":"bB"},
            {"index":null,"text":"also unindexed"},
        ])
    );
    assert_eq!(
        turn.tool_calls
            .iter()
            .map(|call| call.id.as_str())
            .collect::<Vec<_>>(),
        ["nine", "two"]
    );
    assert!(
        turn.tool_calls
            .iter()
            .all(|call| call.function.arguments == "{}")
    );
}

#[tokio::test]
async fn only_mistral_requests_reuse_the_session_id_as_the_prompt_cache_key() {
    let keyed = CompletionOptions::default().with_prompt_cache_key("conversation-7");
    let key = json!("conversation-7");
    for (model, options, session_id, cache_key) in [
        ("mistralai/model", &keyed, Some(&key), Some(&key)),
        ("mistralai-other/model", &keyed, Some(&key), None),
        ("mistralai/model", &CompletionOptions::default(), None, None),
    ] {
        let client = OpenRouterClient::new(
            model,
            "synthetic-key".into(),
            Duration::from_secs(3),
            Settings::default(),
            &[],
        )
        .unwrap();
        let request = client
            .prepare(GenerateRequest {
                messages: &[ModelMessage::user("go")],
                tools: &[],
                options,
            })
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&request).unwrap();
        assert_eq!(body.get("session_id"), session_id);
        assert_eq!(body.get("prompt_cache_key"), cache_key);
    }
}

#[tokio::test]
async fn omitted_optional_controls_stay_absent_and_authored_controls_map_exactly() {
    for settings in [
        Settings::default(),
        Settings {
            generation: Some(settings::Generation {
                max_output_tokens: NonZeroU32::new(1),
                temperature: Some(0.0),
                top_p: Some(1.0),
            }),
            routing: Some(settings::Routing {
                allow_fallbacks: Some(false),
                require_parameters: Some(true),
                only: Some(vec!["alpha".into()]),
            }),
            cache: None,
        },
    ] {
        let authored = settings.generation.is_some();
        let server = MockServer::start(vec![MockResponse::sse(ANSWER)]);
        generate_with_effort(
            &client(&server, settings),
            &[ModelMessage::user("go")],
            authored.then_some(dekopon_core::Effort::Xhigh),
        )
        .await
        .unwrap();
        let body = request_json(&server.requests()[0]);
        for absent in [
            "parallel_tool_calls",
            "stream_options",
            "prompt_cache_key",
            "usage",
            "cache",
        ] {
            assert!(body.get(absent).is_none());
        }
        assert_eq!(body["tool_choice"], "auto");
        assert_eq!(body["stream"], true);
        if authored {
            assert_eq!(body["max_tokens"], 1);
            assert_eq!(body["temperature"], 0.0);
            assert_eq!(body["top_p"], 1.0);
            assert_eq!(body["reasoning"], json!({"effort":"xhigh"}));
            assert_eq!(
                body["provider"],
                json!({"allow_fallbacks":false,"require_parameters":true,"only":["alpha"]})
            );
        } else {
            for absent in ["temperature", "top_p", "reasoning", "provider"] {
                assert!(body.get(absent).is_none());
            }
        }
        requests_have_only_the_authored_headers(&server);
    }
}

#[tokio::test]
async fn explicit_cache_marks_only_the_last_of_one_two_or_three_leading_system_messages_and_the_newest_user_text()
 {
    for (count, ttl, require_parameters) in [
        (1, None, None),
        (2, None, None),
        (3, None, None),
        (1, None, Some(false)),
        (1, Some(settings::Ttl::FiveMinutes), Some(false)),
        (1, Some(settings::Ttl::OneHour), Some(false)),
    ] {
        let server = MockServer::start(vec![MockResponse::sse(ANSWER)]);
        let client = client(
            &server,
            Settings {
                routing: require_parameters.map(|value| settings::Routing {
                    require_parameters: Some(value),
                    ..Default::default()
                }),
                cache: Some(settings::Cache {
                    style: CacheStyle::ExplicitPrefix,
                    ttl,
                }),
                ..Default::default()
            },
        );
        let mut messages = (0..count)
            .map(|index| ModelMessage::system(format!("system-{index}")))
            .collect::<Vec<_>>();
        messages.push(ModelMessage::user("go"));
        messages.push(ModelMessage::system("not-leading"));
        generate(&client, &messages).await.unwrap();
        let body = request_json(&server.requests()[0]);
        if require_parameters.is_some() {
            assert_eq!(body["provider"], json!({"require_parameters":false}));
        } else {
            assert!(body.get("provider").is_none());
        }
        let marker = match ttl {
            None => json!({"type":"ephemeral"}),
            Some(settings::Ttl::FiveMinutes) => json!({"type":"ephemeral","ttl":"5m"}),
            Some(settings::Ttl::OneHour) => json!({"type":"ephemeral","ttl":"1h"}),
        };
        for index in 0..count {
            if index + 1 == count {
                assert_eq!(
                    body["messages"][index]["content"],
                    json!([{"type":"text","text":format!("system-{index}"),"cache_control":marker}])
                );
            } else {
                assert_eq!(
                    body["messages"][index]["content"],
                    format!("system-{index}")
                );
            }
        }
        assert_eq!(
            body["messages"][count]["content"],
            json!([{"type":"text","text":"go","cache_control":{"type":"ephemeral"}}])
        );
        assert_eq!(body["messages"][count + 1]["content"], "not-leading");
        requests_have_only_the_authored_headers(&server);
    }
}

#[tokio::test]
async fn explicit_cache_marks_the_replayed_history_end_with_the_configured_ttl_and_the_newest_text_without_one()
 {
    let server = MockServer::start(Vec::new());
    let client = client(
        &server,
        Settings {
            cache: Some(settings::Cache {
                style: CacheStyle::ExplicitPrefix,
                ttl: Some(settings::Ttl::OneHour),
            }),
            ..Default::default()
        },
    );
    let answer = || assistant_message(&AssistantTurn::new(Some("answer".into()), vec![], None));
    let messages = [
        ModelMessage::system("rules"),
        ModelMessage::user("earlier"),
        answer(),
        ModelMessage::user_with_parts(vec![
            crate::model::ContentPart::Text("look".into()),
            crate::model::ContentPart::Text(String::new()),
        ]),
        answer(),
        ModelMessage::tool("call-1", "result"),
        answer(),
        ModelMessage::tool("call-2", ""),
    ];
    let stable = json!({"type":"ephemeral","ttl":"1h"});
    let rolling = json!({"type":"ephemeral"});
    let marked =
        |text: &str, marker: &Value| json!([{"type":"text","text":text,"cache_control":marker}]);
    let look = |marker: Option<&Value>| match marker {
        Some(marker) => {
            json!([{"type":"text","text":"look","cache_control":marker},{"type":"text","text":""}])
        }
        None => json!([{"type":"text","text":"look"},{"type":"text","text":""}]),
    };
    for (len, stable_prefix, expected) in [
        (
            8,
            Some(3),
            vec![
                marked("rules", &stable),
                marked("earlier", &stable),
                json!("answer"),
                look(None),
                json!("answer"),
                marked("result", &rolling),
                json!("answer"),
                json!(""),
            ],
        ),
        (
            8,
            Some(1),
            vec![
                marked("rules", &stable),
                json!("earlier"),
                json!("answer"),
                look(None),
                json!("answer"),
                marked("result", &rolling),
                json!("answer"),
                json!(""),
            ],
        ),
        (
            4,
            Some(4),
            vec![
                marked("rules", &stable),
                json!("earlier"),
                json!("answer"),
                look(Some(&stable)),
            ],
        ),
        (
            4,
            None,
            vec![
                marked("rules", &stable),
                json!("earlier"),
                json!("answer"),
                look(Some(&rolling)),
            ],
        ),
    ] {
        let options = CompletionOptions::default();
        let options = match stable_prefix {
            Some(stable) => options.with_stable_prefix(stable),
            None => options,
        };
        let bytes = client
            .prepare(GenerateRequest {
                messages: &messages[..len],
                tools: &[],
                options: &options,
            })
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let contents = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["content"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            contents, expected,
            "len {len}, stable prefix {stable_prefix:?}"
        );
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn a_changing_memory_notice_leaves_the_marked_system_prefix_byte_identical_across_turns() {
    let server = MockServer::start(Vec::new());
    let client = client(
        &server,
        Settings {
            cache: Some(settings::Cache {
                style: CacheStyle::ExplicitPrefix,
                ttl: None,
            }),
            ..Default::default()
        },
    );
    let answer = || assistant_message(&AssistantTurn::new(Some("answer".into()), vec![], None));
    let mut prefixes = Vec::new();
    for (first_shown, earlier) in [(3, "turn 3"), (4, "turn 4")] {
        let messages = [
            ModelMessage::system("rules"),
            ModelMessage::system("skills"),
            ModelMessage::system(format!("Turns before record {first_shown} are not shown.")),
            ModelMessage::user(earlier),
            answer(),
            ModelMessage::user("now"),
        ];
        let options = CompletionOptions::default()
            .with_stable_prefix(5)
            .with_stable_system(2);
        let bytes = client
            .prepare(GenerateRequest {
                messages: &messages,
                tools: &[],
                options: &options,
            })
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let messages = body["messages"].as_array().unwrap().clone();
        let marked = messages
            .iter()
            .position(|message| message["content"][0].get("cache_control").is_some())
            .unwrap();
        assert_eq!(marked, 1);
        prefixes.push(serde_json::to_vec(&messages[..=marked]).unwrap());
    }
    assert_eq!(prefixes[0], prefixes[1]);
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_explicit_cache_request_without_instructions_is_sent_with_only_its_text_marked() {
    let server = MockServer::start(vec![MockResponse::sse(ANSWER), MockResponse::sse(ANSWER)]);
    let client = client(
        &server,
        Settings {
            cache: Some(settings::Cache {
                style: CacheStyle::ExplicitPrefix,
                ttl: None,
            }),
            ..Default::default()
        },
    );
    let marked = json!({"role":"user","content":[
        {"type":"text","text":"go","cache_control":{"type":"ephemeral"}}
    ]});
    let notice = "Turns before record 3 are not shown.";
    for (messages, expected) in [
        (vec![ModelMessage::user("go")], json!([marked])),
        (
            vec![ModelMessage::system(notice), ModelMessage::user("go")],
            json!([{"role":"system","content":notice}, marked]),
        ),
    ] {
        client
            .generate(
                GenerateRequest {
                    messages: &messages,
                    tools: &[],
                    options: &CompletionOptions::default().with_stable_system(0),
                },
                &mut |_| ControlFlow::Continue(()),
                &control(),
            )
            .await
            .unwrap();
        let requests = server.requests();
        assert_eq!(request_json(requests.last().unwrap())["messages"], expected);
    }
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn a_changed_provider_is_accepted_and_reasoning_is_still_forwarded() {
    let beta = "data: {\"provider\":\"beta\",\"choices\":[{\"delta\":{\"content\":\"yes\"},\"finish_reason\":\"stop\"}]}\n\n";
    let server = MockServer::start(vec![
        MockResponse::sse(TOOL),
        MockResponse::sse(beta),
        MockResponse::sse(ANSWER),
    ]);
    let client = client(&server, Settings::default());
    let first = generate(&client, &[]).await.unwrap();
    let second = generate(&client, &[assistant_message(&first)])
        .await
        .unwrap();
    assert_eq!(second.content.as_deref(), Some("yes"));
    generate(
        &client,
        &[assistant_message(&first), assistant_message(&second)],
    )
    .await
    .unwrap();
    let requests = server.requests();
    for request in &requests[1..] {
        assert_eq!(
            request_json(request)["messages"][0]["reasoning_details"],
            serde_json::to_value(&first.openrouter_replay().unwrap().reasoning).unwrap()
        );
    }
    requests_have_only_the_authored_headers(&server);
}

#[tokio::test]
async fn unknown_fields_and_types_in_the_stream_are_tolerated() {
    let body = [
        json!({"id":"gen-1","object":"chat.completion.chunk","created":1,"system_fingerprint":"fp","future":{"x":1},"choices":[{"index":0,"logprobs":null,"native_finish_reason":"future","delta":{"role":"assistant","refusal":null,"annotations":[],"future":1,"content":"ok"}}]}),
        json!({"object":"future.event","type":"future.kind","choices":[]}),
        json!({"choices":[{"delta":{"reasoning_details":[{"type":"reasoning.future","index":0,"blob":{"a":1}}]},"finish_reason":"stop"}]}),
    ]
    .iter()
    .map(|chunk| format!("data: {chunk}\n\n"))
    .collect::<String>()
        + "data: [DONE]\n\n";
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let turn = generate(&client(&server, Settings::default()), &[])
        .await
        .unwrap();
    assert_eq!(turn.content.as_deref(), Some("ok"));
    assert_eq!(
        serde_json::to_value(&turn.openrouter_replay().unwrap().reasoning).unwrap(),
        json!([{"type":"reasoning.future","index":0,"blob":{"a":1}}])
    );
}

#[tokio::test]
async fn an_odd_cost_is_skipped_and_never_fails_the_turn() {
    for (cost, details, recorded) in [
        (
            json!("0.07"),
            json!({"upstream_inference_cost": 0.05, "upstream_inference_prompt_cost": "x"}),
            Some("0.05"),
        ),
        (Value::Null, json!("free"), None),
        (json!({"usd": 1}), json!([1, 2]), None),
    ] {
        let body = format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"id":"gen-odd","choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}),
            json!({"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4,"cost":cost,"cost_details":details}}),
        );
        let server = MockServer::start(vec![MockResponse::sse(&body)]);
        let capture = crate::trace_capture::TraceCapture::default();
        let turn = generate(&client(&server, Settings::default()), &[])
            .with_subscriber(capture.subscriber())
            .await
            .unwrap();
        assert_eq!(turn.content.as_deref(), Some("ok"));
        assert_eq!(turn.usage.and_then(|usage| usage.total_tokens), Some(4));
        assert_eq!(turn.usage.and_then(|usage| usage.cost), None);
        assert!(capture.field("usage.cost").is_none());
        assert!(
            capture
                .field("usage.upstream_inference_prompt_cost")
                .is_none()
        );
        assert_eq!(
            capture.field("usage.upstream_inference_cost").as_deref(),
            recorded
        );
    }
}

async fn attempt(body: &str) -> Attempt {
    let server = MockServer::start(vec![MockResponse::sse(body)]);
    client(&server, Settings::default())
        .attempt(
            GenerateRequest {
                messages: &[],
                tools: &[],
                options: &CompletionOptions::default(),
            },
            &mut |_| ControlFlow::Continue(()),
            &control(),
        )
        .await
}

#[tokio::test]
async fn a_calls_price_reaches_its_usage_even_from_the_chunk_that_fails_it() {
    let usage = json!({"prompt_tokens":3,"completion_tokens":1,"total_tokens":4,"cost":0.077_595});
    for (last, succeeds) in [
        (json!({"choices":[],"usage":usage}), true),
        (
            json!({"error":{"code":500,"message":"broke"},"usage":usage}),
            false,
        ),
    ] {
        let body = format!(
            "data: {}\n\ndata: {last}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}),
        );
        let attempt = attempt(&body).await;
        assert_eq!(attempt.result.is_ok(), succeeds);
        assert_eq!(
            attempt.usage.unwrap().cost,
            dekopon_model_token_governor::Cost::from_dollars(0.077_595)
        );
    }
}

#[tokio::test]
async fn refusals_have_typed_classes_and_never_retry() {
    for status in [401, 403, 429, 500] {
        let server = MockServer::start(vec![
            MockResponse::failure(status, json!({"error":{"message":"refused","code":status}}))
                .header("retry-after", "7")
                .header("x-request-id", "request"),
        ]);
        let error = generate(&client(&server, Settings::default()), &[])
            .await
            .unwrap_err();
        let context = match (status, error) {
            (
                401 | 403,
                InferenceError::Authentication(crate::error::AuthError::Provider(context)),
            ) => context,
            (429, InferenceError::RateLimited(crate::error::RateLimitError(context))) => context,
            (500, InferenceError::Provider(context)) => context,
            _ => panic!("wrong refusal class"),
        };
        assert_eq!(context.status, Some(status));
        assert_eq!(context.code, Some(status.to_string()));
        assert_eq!(context.request_id.as_deref(), Some("request"));
        assert_eq!(context.retry_after, Some(Duration::from_secs(7)));
        assert_eq!(server.requests().len(), 1);
        requests_have_only_the_authored_headers(&server);
    }
}

#[tokio::test]
async fn malformed_missing_terminal_and_incomplete_calls_are_protocol_errors() {
    for body in [
        "data: {\n\n",
        "data: [DONE]\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call\",\"type\":\"function\",\"function\":{\"name\":\"run\",\"arguments\":\"{\"}}]},\"finish_reason\":\"length\"}]}\n\n",
    ] {
        let server = MockServer::start(vec![MockResponse::sse(body)]);
        assert!(matches!(
            generate(&client(&server, Settings::default()), &[]).await,
            Err(InferenceError::Protocol(_))
        ));
        assert_eq!(server.requests().len(), 1);
        requests_have_only_the_authored_headers(&server);
    }
}

#[tokio::test]
async fn finish_reasons_keep_complete_text_and_skip_unknown_tools_but_refuse_filtering() {
    for reason in ["stop", "length", "extension", "content_filter"] {
        let body = format!(
            "data: {}\n\n",
            json!({"choices":[{"delta":{"tool_calls":null,"reasoning_details":null,"content":"answer"},"finish_reason":reason}]})
        );
        let server = MockServer::start(vec![MockResponse::sse(&body)]);
        let result = generate(&client(&server, Settings::default()), &[]).await;
        if reason == "content_filter" {
            assert!(matches!(result, Err(InferenceError::Provider(_))));
        } else {
            let turn = result.unwrap();
            assert_eq!(turn.content.as_deref(), Some("answer"));
            assert!(turn.usage.is_none());
        }
        requests_have_only_the_authored_headers(&server);
    }
    let body = format!(
        "data: {}\n\n",
        json!({"choices":[{
            "delta":{
                "content":"answer",
                "tool_calls":[{"index":0,"id":"call-1","type":"computer"}]
            },
            "finish_reason":"stop"
        }]})
    );
    let server = MockServer::start(vec![
        MockResponse::sse(&body),
        MockResponse::sse(&format!(
            "data: {}\n\n",
            json!({"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]})
        )),
    ]);
    let client = client(&server, Settings::default());
    let mut messages = vec![ModelMessage::user("go")];
    let turn = generate(&client, &messages)
        .await
        .expect("an unknown tool item is skipped, not rejected");
    assert_eq!(turn.content.as_deref(), Some("answer"));
    assert!(turn.tool_calls.is_empty());

    messages.push(assistant_message(&turn));
    messages.push(ModelMessage::user("continue"));
    generate(&client, &messages)
        .await
        .expect("the follow-up turn completes");

    let second_request = request_json(&server.requests()[1]).to_string();
    assert!(!second_request.contains("computer"));
    assert!(!second_request.contains("call-1"));
    requests_have_only_the_authored_headers(&server);
}

#[tokio::test]
async fn http_200_errors_keep_numeric_codes_and_exclude_credentials_from_diagnostics_and_spans() {
    for choices in [None, Some(json!([]))] {
        let mut body = json!({"error":{"code":529,"message":"synthetic-key"}});
        if let Some(choices) = choices {
            body["choices"] = choices;
        }
        let server = MockServer::start(vec![
            MockResponse::sse(&format!("data: {body}\n\n")).header("x-request-id", "synthetic-key"),
        ]);
        let trace = crate::trace_capture::TraceCapture::default();
        let error = generate(&client(&server, Settings::default()), &[])
            .with_subscriber(trace.subscriber())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, InferenceError::Provider(context) if context.code.as_deref() == Some("529") && context.status == Some(200))
        );
        assert!(!format!("{error} {error:?} {}", trace.text()).contains("synthetic-key"));
        requests_have_only_the_authored_headers(&server);
    }
}

async fn refused(response: MockResponse) -> (InferenceError, crate::mock::ModelCall) {
    let server = MockServer::start(vec![response, MockResponse::sse(ANSWER)]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let mut call = crate::mock::ModelCall::default();
    let error = call.run(&client, &control(), &[]).await.unwrap_err();
    assert_eq!(server.connections(), 1);
    assert_eq!(server.requests().len(), 1);
    (error, call)
}

#[tokio::test(start_paused = true)]
async fn only_an_error_blamed_on_a_provider_moves_on_and_never_retries_the_same_model() {
    for (status, metadata, moves) in [
        (404, json!({"provider_name":"Example AI"}), true),
        (400, json!({"provider_code":"bad_model"}), true),
        (422, json!({"provider_code":42}), true),
        (400, json!({"error_type":"invalid_request"}), false),
        (
            400,
            json!({"provider_name":" ","provider_code":null}),
            false,
        ),
        (400, json!({"provider_name":["Example AI"]}), false),
        (400, Value::Null, false),
        (
            400,
            json!({"provider_name":"Example AI","reasons":["violence"]}),
            false,
        ),
        (
            400,
            json!({"provider_name":"Example AI","error_type":"refusal"}),
            false,
        ),
        (
            400,
            json!({"provider_name":"Example AI","error_type":"content_policy_violation"}),
            false,
        ),
        (
            400,
            json!({"provider_name":"Example AI","provider_code":"content_filter"}),
            false,
        ),
        (401, json!({"provider_name":"Example AI"}), false),
        (403, json!({"provider_name":"Example AI"}), false),
    ] {
        for code in [json!(status), json!(status.to_string())] {
            let error = json!({"code":code,"message":"refused","metadata":metadata});
            for response in [
                MockResponse::failure(status, json!({"error":error})),
                MockResponse::sse(&format!("data: {}\n\n", json!({"error":error}))),
            ] {
                let (error, _) = refused(response).await;
                assert_eq!(
                    error.allows_failover(),
                    moves,
                    "{status} {metadata} {error:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_stream_error_reports_its_own_status_and_keeps_the_opening_http_status() {
    use crate::trace_capture::exported;
    use opentelemetry::trace::Status;
    for (code, word, status) in [
        (429, "over_limit", Status::Unset),
        (404, "not_found", Status::Unset),
        (403, "refused_by_service", Status::Unset),
        (502, "failed", Status::error("")),
    ] {
        let wire = if code == 404 {
            json!("404")
        } else {
            json!(code)
        };
        let chunk = json!({"error":{"code":wire,"message":"refused","metadata":{"error_type":"rate_limit_exceeded"}}});
        let server = MockServer::start(vec![MockResponse::sse(&format!("data: {chunk}\n\n"))]);
        let (result, span) = crate::trace_capture::exported_model_span(generate(
            &client(&server, Settings::default()),
            &[],
        ))
        .await;
        assert!(matches!(result, Err(InferenceError::Provider(_))));
        crate::trace_capture::assert_http_outcome(&span, 200, word, status);
        assert_eq!(exported(&span, "error.type"), [code.to_string()]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_bare_error_finish_allows_failover_without_retrying_the_model() {
    use crate::trace_capture::{assert_http_outcome, exported};
    use opentelemetry::trace::Status;

    let chunk = json!({
        "provider":"Example AI",
        "choices":[{"delta":{},"finish_reason":"error"}]
    });
    let response = MockResponse::sse(&format!("data: {chunk}\n\ndata: [DONE]\n\n"))
        .header("x-request-id", "req-finish");
    let (error, call) = refused(response).await;
    assert!(matches!(&error, InferenceError::Provider(context)
        if context.request_id.as_deref() == Some("req-finish")));
    assert_eq!(error.upstream().provider, Some("Example AI"));
    assert!(error.allows_failover());
    let [span] = call.attempts.as_slice() else {
        panic!("expected one model attempt");
    };
    assert_http_outcome(span, 200, "failed", Status::error(""));
    assert_eq!(exported(span, "finish.reason"), ["error"]);
}

#[tokio::test]
async fn an_error_finish_after_text_keeps_the_upstream_and_reported_usage() {
    use crate::trace_capture::{exported, exported_model_span};

    let first = json!({"provider":"Example AI","choices":[{"delta":{"content":"partial"}}]});
    let finish = json!({"choices":[{"delta":{},"finish_reason":"error"}]});
    let done = "\n\ndata: [DONE]\n\n";
    for (priced, tail, ending) in [
        (0, None, done),
        (1, None, done),
        (2, Some(json!({"choices":[]})), done),
        (2, Some(finish.clone()), ""),
    ] {
        let mut chunks = vec![first.clone(), finish.clone()];
        chunks.extend(tail);
        chunks[priced]["usage"] = json!({"prompt_tokens":12,"completion_tokens":4,"cost":0.012});
        let body = chunks
            .iter()
            .map(|chunk| format!("data: {chunk}"))
            .collect::<Vec<_>>()
            .join("\n\n")
            + ending;
        let (attempt, span) = exported_model_span(attempt(&body)).await;
        let error = attempt.result.unwrap_err();
        assert!(matches!(error, InferenceError::Provider(_)));
        assert_eq!(error.upstream().provider, Some("Example AI"));
        let reported = attempt.usage.unwrap();
        assert_eq!(reported.input_tokens, Some(12));
        assert_eq!(reported.output_tokens, Some(4));
        assert_eq!(reported.cost, Cost::from_dollars(0.012));
        assert_eq!(exported(&span, "finish.reason"), ["error"]);
        assert_eq!(exported(&span, "gen_ai.usage.input_tokens"), ["12"]);
        assert_eq!(exported(&span, "gen_ai.usage.output_tokens"), ["4"]);
        assert_eq!(exported(&span, "usage.cost"), ["0.012"]);
    }
}

#[tokio::test(start_paused = true)]
async fn an_error_finish_suppresses_output_but_keeps_a_later_diagnosis() {
    let finish = json!({"provider":"Example AI","choices":[{"delta":{"content":"x"},"finish_reason":"error"}]});
    let later = json!({"choices":[{"delta":{"content":"y"},"finish_reason":"stop"}]});
    let detail = json!({"error":{"code":403,"metadata":{"error_type":"refusal"}}});
    let body = format!("data: {finish}\n\ndata: {later}\n\ndata: {detail}\n\ndata: [DONE]\n\n");
    let (error, call) = refused(MockResponse::sse(&body)).await;
    assert_eq!(error.upstream().provider, Some("Example AI"));
    assert_eq!(error.upstream().error_type, Some("refusal"));
    assert_eq!(error.upstream().router_code.as_deref(), Some("403"));
    assert!(!error.allows_failover());
    assert!(call.text.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_stream_error_takes_the_provider_from_its_own_chunk() {
    for (code, moves) in [
        (json!(429), true),
        (json!("401"), false),
        (json!(403), false),
    ] {
        let chunk = json!({
            "id":"gen-1","object":"chat.completion.chunk","created":1,"model":"vendor/model",
            "provider":"Example AI",
            "error":{"code":code,"message":"refused","metadata":{"error_type":"rate_limit_exceeded"}},
            "choices":[{"index":0,"delta":{"content":""},"finish_reason":"error"}]
        });
        let (error, _) = refused(MockResponse::sse(&format!("data: {chunk}\n\n"))).await;
        assert_eq!(error.allows_failover(), moves, "{code}");
        assert_eq!(error.upstream().provider, Some("Example AI"));
        assert_eq!(error.upstream().error_type, Some("rate_limit_exceeded"));
    }
}

#[tokio::test]
async fn an_empty_account_or_a_full_context_is_classed_by_the_routers_own_type_or_status() {
    use crate::error::FailureClass::{ContextTooLong, OutOfCredit};
    for (status, metadata, class) in [
        (
            402,
            json!({"error_type":"payment_required"}),
            Some(OutOfCredit),
        ),
        (402, Value::Null, Some(OutOfCredit)),
        (
            400,
            json!({"error_type":"context_length_exceeded"}),
            Some(ContextTooLong),
        ),
        (413, Value::Null, Some(ContextTooLong)),
        (
            429,
            json!({"provider_name":"Example AI","provider_code":"insufficient_quota"}),
            None,
        ),
        (400, json!({"error_type":"invalid_request"}), None),
    ] {
        let body = json!({"error":{"code":status,"message":"refused","metadata":metadata}});
        for response in [
            MockResponse::failure(status, body.clone()),
            MockResponse::sse(&format!("data: {body}\n\n")),
        ] {
            let server = MockServer::start(vec![response]);
            let trace = crate::trace_capture::TraceCapture::default();
            let error = generate(&client(&server, Settings::default()), &[])
                .with_subscriber(trace.subscriber())
                .await
                .unwrap_err();
            assert_eq!(error.class(), class, "{body}");
            assert_eq!(
                trace.field("error.class"),
                class.map(|class| format!("{:?}", class.as_str())),
                "{body}"
            );
        }
    }
    let held = json!({"error":{"code":402,"message":"busy","metadata":{
        "error_type":"payment_required","reason":"in_flight_budget_exhausted"
    }}});
    let server = MockServer::start(vec![
        MockResponse::failure(402, held).header("retry-after", "5"),
    ]);
    let error = generate(&client(&server, Settings::default()), &[])
        .await
        .unwrap_err();
    assert_eq!(error.class(), None);
    assert!(error.allows_failover());
}

#[tokio::test(start_paused = true)]
async fn provider_names_that_are_not_plain_and_short_are_shown_by_length() {
    let long = "x".repeat(65);
    let (error, call) = refused(MockResponse::failure(
        404,
        json!({"error":{"code":404,"message":"refused","metadata":{
            "provider_name":"synthetic-key","provider_code":long,"error_type":"not \"plain\""
        }}}),
    ))
    .await;
    let upstream = error.upstream();
    assert_eq!(upstream.provider, Some("[10 bytes of remote text]"));
    assert_eq!(upstream.code, Some("[65 bytes of remote text]"));
    assert_eq!(upstream.error_type, Some("[11 bytes of remote text]"));
    assert_eq!(upstream.router_code.as_deref(), Some("404"));
    assert!(error.allows_failover());
    let trace = call.trace.text();
    assert!(
        !trace.contains("synthetic-key") && !trace.contains(&long),
        "{trace}"
    );
}

#[tokio::test(start_paused = true)]
async fn bedrock_server_error_in_http_200_retries_the_model_call() {
    let server = MockServer::start(vec![
        MockResponse::sse(BEDROCK_SERVER_ERROR),
        MockResponse::sse(ANSWER),
    ]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let mut call = crate::mock::ModelCall::default();

    call.run(&client, &control(), &[2]).await.unwrap();

    assert_eq!(call.text, ["done"]);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(request_json(&requests[0]), request_json(&requests[1]));
}

#[tokio::test(start_paused = true)]
async fn another_in_band_server_error_does_not_retry_even_with_a_numeric_code() {
    let server = MockServer::start(vec![
        MockResponse::sse(concat!(
            "data: {\"error\":{\"code\":500,\"message\":\"Upstream error from Amazon Bedrock: ",
            "Input is too long for requested model.\"}}\n\n",
        )),
        MockResponse::sse(ANSWER),
    ]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let mut call = crate::mock::ModelCall::default();

    let error = call.run(&client, &control(), &[]).await.unwrap_err();

    assert!(matches!(error, InferenceError::Provider(context) if context.status == Some(200)));
    assert_eq!(server.connections(), 1);
}

#[tokio::test(start_paused = true)]
async fn bedrock_server_error_after_answer_text_does_not_retry() {
    let stream = format!(
        "data: {{\"choices\":[{{\"delta\":{{\"content\":\"partial\"}}}}]}}\n\n{BEDROCK_SERVER_ERROR}"
    );
    let server = MockServer::start(vec![MockResponse::sse(&stream), MockResponse::sse(ANSWER)]);
    let client = crate::inference::ModelClient::OpenRouter(client(&server, Settings::default()));
    let mut call = crate::mock::ModelCall::default();

    let error = call.run(&client, &control(), &[]).await.unwrap_err();

    assert!(
        matches!(error, InferenceError::Provider(context) if context.status == Some(200)
        && context.diagnostic.starts_with("Upstream error from Amazon Bedrock:"))
    );
    assert_eq!(call.text, ["partial"]);
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn cancellation_and_the_total_deadline_stop_a_silent_body_without_retry() {
    for (timeout, expected) in [
        (3, InferenceError::Cancelled),
        (1, InferenceError::DeadlineExceeded),
    ] {
        let (reply, ready, release) = MockResponse::sse(ANSWER).stalled();
        let server = MockServer::start(vec![reply]);
        let client = client(&server, Settings::default());
        let (cancel, watch) = tokio::sync::watch::channel(false);
        let control = TurnControl::new(watch, Duration::from_secs(timeout)).unwrap();
        let options = CompletionOptions::default();
        let mut observe = |_| ControlFlow::Continue(());
        let (result, ()) = tokio::join!(
            client.generate(
                GenerateRequest {
                    messages: &[],
                    tools: &[],
                    options: &options
                },
                &mut observe,
                &control
            ),
            async {
                ready.await.unwrap();
                if matches!(expected, InferenceError::Cancelled) {
                    cancel.send(true).unwrap();
                }
            }
        );
        drop(release);
        assert!(matches!(
            (result, expected),
            (Err(InferenceError::Cancelled), InferenceError::Cancelled)
                | (
                    Err(InferenceError::DeadlineExceeded),
                    InferenceError::DeadlineExceeded
                )
        ));
        assert_eq!(server.requests().len(), 1);
        requests_have_only_the_authored_headers(&server);
    }
}

#[test]
fn sampling_settings_refuse_nonfinite_and_out_of_range_values() {
    use settings::SettingsProblem::{Temperature, TopP};
    for (temperature, top_p, expected) in [
        (Some(1.0), Some(0.5), vec![]),
        (Some(f64::NAN), None, vec![Temperature]),
        (Some(2.5), None, vec![Temperature]),
        (None, Some(f64::NAN), vec![TopP]),
        (None, Some(0.0), vec![TopP]),
    ] {
        let settings = Settings {
            generation: Some(settings::Generation {
                temperature,
                top_p,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(settings.problems(), expected);
    }
}

#[test]
fn routing_cache_and_sampling_problems_are_collected_without_clamping() {
    let settings = Settings {
        generation: Some(settings::Generation {
            temperature: Some(f64::NAN),
            top_p: Some(0.0),
            ..Default::default()
        }),
        routing: Some(settings::Routing {
            only: Some(vec!["".into(), " ".into()]),
            ..Default::default()
        }),
        cache: Some(settings::Cache {
            style: CacheStyle::Automatic,
            ttl: Some(settings::Ttl::OneHour),
        }),
    };
    assert_eq!(settings.problems().len(), 5);
    let empty = Settings {
        routing: Some(settings::Routing {
            only: Some(vec![]),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(empty.problems(), vec![settings::SettingsProblem::EmptyOnly]);
    assert!(matches!(
        OpenRouterClient::new("model", "key".into(), Duration::from_secs(1), settings, &[]),
        Err(InferenceError::InvalidRequest(
            RequestError::OpenRouterSetting(_)
        ))
    ));
}

#[tokio::test]
async fn socket_and_body_io_failures_stay_transport_errors_without_retry() {
    for reply in [
        MockResponse::hang_up(),
        MockResponse::sse(ANSWER).interrupted_at(1),
    ] {
        let server = MockServer::start(vec![reply]);
        let error = generate(&client(&server, Settings::default()), &[])
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            InferenceError::Transport(TransportFailure::Http { .. })
        ));
        assert_eq!(server.requests().len(), 1);
        requests_have_only_the_authored_headers(&server);
    }
}

#[test]
fn constructor_refusals_are_local_typed_request_errors() {
    assert!(matches!(
        OpenRouterClient::new(
            " ",
            "key".into(),
            Duration::from_secs(1),
            Settings::default(),
            &[]
        ),
        Err(InferenceError::InvalidRequest(RequestError::EmptyModel))
    ));
    assert!(matches!(
        OpenRouterClient::new(
            "model",
            " ".into(),
            Duration::from_secs(1),
            Settings::default(),
            &[]
        ),
        Err(InferenceError::InvalidRequest(
            RequestError::EmptyCredential
        ))
    ));
    assert!(matches!(
        OpenRouterClient::new(
            "model",
            "key".into(),
            Duration::ZERO,
            Settings::default(),
            &[]
        ),
        Err(InferenceError::InvalidRequest(RequestError::ZeroTimeout))
    ));
    let client = OpenRouterClient::new(
        "model",
        "key".into(),
        Duration::from_nanos(1),
        Settings::default(),
        &[],
    )
    .unwrap();
    assert_eq!(
        client.endpoint,
        "https://openrouter.ai/api/v1/chat/completions"
    );
}

#[tokio::test]
async fn openrouter_trace_records_requested_controls_and_native_usage_without_private_state() {
    for body in [
        TOOL,
        "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\n",
    ] {
        let server = MockServer::start(vec![MockResponse::sse(body)]);
        let settings = Settings {
            generation: Some(settings::Generation {
                max_output_tokens: NonZeroU32::new(7),
                temperature: Some(0.5),
                top_p: Some(0.8),
            }),
            routing: Some(settings::Routing {
                only: Some(vec!["alpha".into()]),
                allow_fallbacks: Some(false),
                require_parameters: Some(true),
            }),
            cache: Some(settings::Cache {
                style: settings::CacheStyle::ExplicitPrefix,
                ttl: Some(settings::Ttl::FiveMinutes),
            }),
        };
        let client = client(&server, settings).with_name("router-trace");
        let capture = crate::trace_capture::TraceCapture::default();
        let (turn, span) = capture
            .export(generate_with_effort(
                &client,
                &[ModelMessage::system("rules")],
                Some(dekopon_core::Effort::High),
            ))
            .await;
        let turn = turn.unwrap();
        let tokens: &[(&str, i64)] = if body == TOOL {
            &[
                ("gen_ai.usage.input_tokens", 100),
                ("gen_ai.usage.output_tokens", 12),
                ("usage.total_tokens", 112),
                ("gen_ai.usage.cache_read.input_tokens", 75),
                ("gen_ai.usage.cache_write.input_tokens", 10),
                ("gen_ai.usage.reasoning.output_tokens", 5),
            ]
        } else {
            &[]
        };
        crate::trace_capture::assert_answer(
            &span,
            "openrouter",
            "openrouter",
            ("router-trace", "vendor/model"),
            tokens,
        );
        capture.assert_exchange("openrouter", "chat-completions");
        for expected in [
            opentelemetry::KeyValue::new("gen_ai.request.max_tokens", 7_i64),
            opentelemetry::KeyValue::new("gen_ai.request.temperature", 0.5),
            opentelemetry::KeyValue::new("gen_ai.request.top_p", 0.8),
            opentelemetry::KeyValue::new("gen_ai.request.reasoning.level", "high"),
        ] {
            assert!(span.attributes.contains(&expected), "{expected:?}");
        }
        for (field, value) in [
            ("model.stream", "true"),
            ("routing.only", "\"alpha\""),
            ("routing.allow_fallbacks", "false"),
            ("routing.require_parameters", "true"),
            ("cache.style", "\"explicitPrefix\""),
            ("cache.ttl", "\"5m\""),
        ] {
            assert_eq!(capture.field(field).as_deref(), Some(value), "{field}");
        }
        assert!(capture.field("timing.first_event_ms").is_some());
        assert_eq!(
            capture.field("stream.first_delta_ms").is_some(),
            turn.content.is_some()
        );
        if turn.usage.is_some() {
            assert_eq!(
                capture.field("model.upstream").as_deref(),
                Some("\"alpha\"")
            );
            assert_eq!(
                capture.field("gen_ai.response.model").as_deref(),
                Some("\"vendor/model\"")
            );
            assert_eq!(
                capture.field("gen_ai.response.id").as_deref(),
                Some("\"gen-1761100000-first\""),
                "the first chunk's generation id names the exchange"
            );
            assert_eq!(capture.text().matches("gen_ai.response.id=").count(), 1);
            for (field, value) in [
                ("cost", "0.077595"),
                ("upstream_inference_cost", "0.077595"),
                ("upstream_inference_prompt_cost", "0.077275"),
                ("upstream_inference_completions_cost", "0.00032"),
            ] {
                assert_eq!(
                    capture.field(&format!("usage.{field}")).as_deref(),
                    Some(value),
                    "{field}"
                );
            }
            assert!(!capture.text().contains("future_cost"));
            assert!(!capture.text().contains("is_byok"));
        } else {
            assert!(!capture.text().contains("usage."));
            assert!(capture.field("model.upstream").is_none());
            assert!(capture.field("gen_ai.response.id").is_none());
        }
        for secret in [
            "synthetic-key",
            "conversation-7",
            "think-more",
            "cipher-tail",
            "signature-2",
        ] {
            assert!(!capture.text().contains(secret));
        }
        requests_have_only_the_authored_headers(&server);
    }
}

#[tokio::test]
async fn a_public_router_override_rejects_remote_hosts_and_keeps_model_identity() {
    let server = MockServer::start(vec![MockResponse::sse(TOOL), MockResponse::sse(ANSWER)]);
    let client = client(&server, Settings::default());
    let first = generate(&client, &[]).await.unwrap();
    let client = client.with_loopback_endpoint(&server.base_url()).unwrap();
    let answer = generate(&client, &[assistant_message(&first)])
        .await
        .unwrap();
    assert_eq!(answer.content.as_deref(), Some("done"));
    assert!(matches!(
        client.with_loopback_endpoint("https://openrouter.ai/api/v1/chat/completions"),
        Err(InferenceError::InvalidRequest(
            RequestError::InvalidLoopbackEndpoint
        ))
    ));
    assert_eq!(server.requests().len(), 2);
    requests_have_only_the_authored_headers(&server);
}

#[tokio::test]
async fn a_reasoning_only_stream_completes_empty_and_counts_reasoning() {
    let chunks = [
        json!({"choices":[{"delta":{"reasoning_details":[
            {"index":0,"type":"reasoning.text","text":"private reasoning"},
            {"index":1,"type":"reasoning.text","text":"another thought"}
        ]}}]}),
        json!({"choices":[{"delta":{"reasoning_details":[
            {"index":0,"text":" continued"}
        ]},"finish_reason":"stop"}]}),
    ];
    let body: String = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect();
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let trace = crate::trace_capture::TraceCapture::default();
    let turn = generate(&client(&server, Settings::default()), &[])
        .with_subscriber(trace.subscriber())
        .await
        .unwrap();
    assert!(turn.content.is_none());
    assert!(turn.tool_calls.is_empty());
    assert_eq!(trace.field("reasoning.items").as_deref(), Some("2"));
    assert_eq!(trace.field("finish.reason").as_deref(), Some("\"stop\""));
    assert_eq!(trace.field("delta.unrecognized"), None);
    assert!(!trace.text().contains("private reasoning"));
    assert!(!trace.text().contains("another thought"));
    trace.assert_exchange("openrouter", "chat-completions");
}

#[tokio::test]
async fn done_without_a_finish_reason_completes_with_no_recorded_reason() {
    let chunks = [
        json!({"choices":[{"delta":{"content":null}}]}),
        json!({"choices":[{"delta":{"content":""}}]}),
    ];
    let mut body: String = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect();
    body.push_str("data: [DONE]\n\n");
    let server = MockServer::start(vec![MockResponse::sse(&body).split(1)]);
    let trace = crate::trace_capture::TraceCapture::default();
    let turn = generate(&client(&server, Settings::default()), &[])
        .with_subscriber(trace.subscriber())
        .await
        .unwrap();
    assert!(turn.content.is_none());
    assert!(turn.tool_calls.is_empty());
    assert_eq!(trace.field("finish.reason"), None);
    assert_eq!(
        trace.field("stream.events"),
        Some((chunks.len() + 1).to_string())
    );
    assert_eq!(trace.text().matches("stream.events=").count(), 1);
    assert_eq!(trace.field("reasoning.items").as_deref(), Some("0"));
    assert_eq!(trace.field("tool_call.skipped").as_deref(), Some("0"));
    trace.assert_exchange("openrouter", "chat-completions");
}

#[tokio::test]
async fn unknown_tool_functions_are_skipped_before_decoding_in_streamed_turns() {
    let chunks = [
        json!({"choices":[{"delta":{"content":"answer","tool_calls":[
            {"index":0,"id":"search","type":"web_search","function":17},
            {"index":1,"id":"call","type":"function","function":{"name":"bash","arguments":"{}"}}
        ]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":17}]},"finish_reason":"tool_calls"}]}),
    ];
    let body: String = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect();
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let turn = generate(&client(&server, Settings::default()), &[])
        .await
        .unwrap();
    assert_eq!(turn.content.as_deref(), Some("answer"));
    assert_eq!(turn.tool_calls.len(), 1);
    assert_eq!(turn.tool_calls[0].id.as_str(), "call");
}

#[tokio::test]
async fn malformed_known_tool_functions_fail_streamed_turns() {
    let chunk = json!({"choices":[{"delta":{"tool_calls":[
        {"index":0,"id":"call","type":"function","function":17}
    ]},"finish_reason":"tool_calls"}]});
    let server = MockServer::start(vec![MockResponse::sse(&format!("data: {chunk}\n\n"))]);
    assert!(matches!(
        generate(&client(&server, Settings::default()), &[]).await,
        Err(InferenceError::Protocol(_))
    ));
}

#[tokio::test]
async fn a_turn_of_only_unknown_tool_items_completes_empty_and_counts_the_skip() {
    let chunks = [
        json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"unknown-0","type":"computer"},
            {"index":1,"id":"unknown-1","type":"future"}
        ]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"type":"computer"}
        ]},"finish_reason":"tool_calls"}]}),
    ];
    let body: String = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect();
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let trace = crate::trace_capture::TraceCapture::default();
    let turn = generate(&client(&server, Settings::default()), &[])
        .with_subscriber(trace.subscriber())
        .await
        .unwrap();
    assert!(turn.content.is_none());
    assert!(turn.tool_calls.is_empty());
    assert_eq!(trace.field("tool_call.skipped").as_deref(), Some("2"));
    trace.assert_exchange("openrouter", "chat-completions");
}

#[tokio::test]
async fn unrecognized_delta_keys_are_named_on_the_span_never_valued() {
    let chunks = [
        json!({"choices":[{"delta":{
            "other":"secret words", "z-last":"secret words",
            "x":null, "w":[], "v":{}, "u":true, "t":1, "s":"secret words"
        }}]}),
        json!({"choices":[{"delta":{
            "b":"secret words", "a-synthetic-key":"secret words", "other":"secret words"
        },"finish_reason":"stop"}]}),
    ];
    let body: String = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect();
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let trace = crate::trace_capture::TraceCapture::default();
    let turn = generate(&client(&server, Settings::default()), &[])
        .with_subscriber(trace.subscriber())
        .await
        .unwrap();
    assert!(turn.content.is_none());
    assert!(turn.tool_calls.is_empty());
    assert_eq!(
        trace.field("delta.unrecognized").as_deref(),
        Some("\"a-[REDACTED],b,other,s,t,u,v,w\"")
    );
    assert_eq!(trace.text().matches("delta.unrecognized=").count(), 1);
    assert!(!trace.text().contains("secret words"));
    assert!(!trace.text().contains("synthetic-key"));
    trace.assert_exchange("openrouter", "chat-completions");
}

#[tokio::test]
async fn router_span_tool_options_equal_the_sent_body() {
    let server = MockServer::start(vec![MockResponse::sse(ANSWER)]);
    let client = client(&server, Settings::default());
    let (result, span) = crate::trace_capture::exported_model_span(generate(&client, &[])).await;
    result.unwrap();
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    crate::trace_capture::assert_tool_options(&span, &request_json(&requests[0]));
}

#[tokio::test]
async fn a_reported_model_echoing_the_credential_is_redacted_in_the_key() {
    let body = TOOL.replace("vendor/model", "synthetic-key");
    let server = MockServer::start(vec![MockResponse::sse(&body)]);
    let client = client(&server, Settings::default());
    let turn = generate(&client, &[]).await.unwrap();
    let key = turn.model_key().unwrap();
    assert_eq!(key.reported(), Some("[REDACTED]"));
    assert!(!format!("{key:?}").contains("synthetic-key"));
    assert!(
        !serde_json::to_string(key)
            .unwrap()
            .contains("synthetic-key")
    );
    assert_eq!(client.model_key(), *key);
}

#[tokio::test]
async fn unequal_reported_models_under_one_alias_strip_opaque_reasoning() {
    let server = MockServer::start(vec![
        MockResponse::sse(TOOL),
        MockResponse::sse(&TOOL.replace("vendor/model", "reported-b")),
        MockResponse::sse(ANSWER),
    ]);
    let client_a = client(&server, Settings::default());
    let turn_a = generate(&client_a, &[]).await.unwrap();
    let client_b = client(&server, Settings::default());
    let turn_b = generate(&client_b, &[]).await.unwrap();
    assert_ne!(turn_a.model_key(), turn_b.model_key());
    assert!(
        turn_a
            .model_key()
            .unwrap()
            .is_for(crate::model::Backend::OpenRouter, "vendor/model")
    );
    generate(&client_b, &[assistant_message(&turn_a)])
        .await
        .unwrap();
    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    let assistant = &request_json(&requests[2])["messages"][0];
    assert!(assistant.get("reasoning_details").is_none());
    assert_eq!(
        assistant["tool_calls"][0]["function"]["arguments"],
        turn_a.tool_calls[0].function.arguments
    );
}

#[tokio::test]
async fn a_reported_model_drift_retries_once_without_opaque_reasoning() {
    let details = json!([{"index":0,"type":"reasoning.text","text":"new"}]);
    let chunk = json!({"model":"reported-b","choices":[{"delta":{"reasoning_details":details}}]});
    let changed = format!("data: {chunk}\n\n{ANSWER}");
    let server = MockServer::start(vec![
        MockResponse::sse(TOOL),
        MockResponse::sse(&changed),
        MockResponse::sse(&changed),
    ]);
    let turn = generate(&client(&server, Settings::default()), &[])
        .await
        .unwrap();
    let client = client(&server, Settings::default());
    let mut events = Vec::new();
    let answer = client
        .generate(
            GenerateRequest {
                messages: &[assistant_message(&turn)],
                tools: &[tool()],
                options: &CompletionOptions::default(),
            },
            &mut |event| {
                events.push(event);
                ControlFlow::Continue(())
            },
            &control(),
        )
        .await
        .unwrap();
    assert_eq!(answer.model_key().unwrap().reported(), Some("reported-b"));
    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    let first = request_json(&requests[1]);
    let retry = request_json(&requests[2]);
    assert!(first["messages"][0].get("reasoning_details").is_some());
    assert!(retry["messages"][0].get("reasoning_details").is_none());
    assert_eq!(
        retry["messages"][0]["tool_calls"][0]["function"]["arguments"],
        turn.tool_calls[0].function.arguments
    );
    let follow_up = client
        .prepare(GenerateRequest {
            messages: &[assistant_message(&turn), assistant_message(&answer)],
            tools: &[tool()],
            options: &CompletionOptions::default(),
        })
        .await
        .unwrap();
    let follow_up: Value = serde_json::from_slice(&follow_up).unwrap();
    assert_eq!(follow_up["messages"][0], retry["messages"][0]);
    assert_eq!(follow_up["messages"][1]["reasoning_details"], details);
    let text: String = events
        .iter()
        .map(|event| match event {
            TurnEvent::TextDelta(text) => text.as_str(),
            TurnEvent::Retrying { .. } | TurnEvent::RetryAnswered => panic!("unexpected retry"),
        })
        .collect();
    assert_eq!(text, "done");
}

#[tokio::test]
async fn replayed_reasoning_flushes_pre_model_text_and_streams_before_the_terminal_event() {
    let before = json!({"choices":[{"delta":{"content":"before "}}]});
    let identified = json!({"model":"vendor/model","choices":[{"delta":{"content":"after "}}]});
    let live = json!({"choices":[{"delta":{"content":"live"}}]});
    let prefix = format!("data: {before}\n\ndata: {identified}\n\ndata: {live}\n\n");
    let terminal = json!({"choices":[{"delta":{},"finish_reason":"stop"}]});
    let body = format!("{prefix}data: {terminal}\n\ndata: [DONE]\n\n");
    let (response, waiting, release) = MockResponse::sse(&body).stalled_after(prefix.len());
    let server = MockServer::start(vec![MockResponse::sse(TOOL), response]);
    let client = client(&server, Settings::default());
    let first = generate(&client, &[]).await.unwrap();
    let (seen, observed) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut events = Vec::new();
        let mut seen = Some(seen);
        let answer = client
            .generate(
                GenerateRequest {
                    messages: &[
                        assistant_message(&first),
                        ModelMessage::tool(first.tool_calls[0].id.clone(), "done"),
                    ],
                    tools: &[tool()],
                    options: &CompletionOptions::default(),
                },
                &mut |event| {
                    let TurnEvent::TextDelta(text) = event else {
                        panic!("unexpected retry")
                    };
                    events.push(text.as_str().to_owned());
                    if text.as_str() == "live"
                        && let Some(seen) = seen.take()
                    {
                        let _closed = seen.send(());
                    }
                    ControlFlow::Continue(())
                },
                &control(),
            )
            .await;
        (answer, events)
    });
    waiting.await.unwrap();
    let observed = tokio::time::timeout(Duration::from_secs(2), observed).await;
    release.send(()).unwrap();
    let (answer, events) = task.await.unwrap();
    observed
        .expect("live delta before releasing terminal event")
        .unwrap();
    assert_eq!(events, ["before ", "after ", "live"]);
    assert_eq!(
        answer.unwrap().content.as_deref(),
        Some("before after live")
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        request_json(&requests[1])["messages"][0]
            .get("reasoning_details")
            .is_some()
    );
}

#[tokio::test]
async fn blank_reasoning_details_are_not_first_content() {
    for (delta, content) in [
        (json!({"role":"assistant","content":""}), false),
        (
            json!({"reasoning":"","reasoning_details":[{"type":"reasoning.text","text":""}]}),
            false,
        ),
        (
            json!({"reasoning_details":[{"type":"reasoning.encrypted","data":"opaque"}]}),
            false,
        ),
        (
            json!({"reasoning_details":[{"type":"reasoning.summary","summary":"First"}]}),
            true,
        ),
        (json!({"reasoning_content":"First"}), true),
        (
            json!({"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"run","arguments":""}}]}),
            true,
        ),
    ] {
        let chunk = json!({"model":"vendor/model","choices":[{"delta":delta}]});
        let server = MockServer::start(vec![MockResponse::sse(&format!(
            "data: {chunk}\n\ndata: malformed\n\n"
        ))]);
        let mut call = crate::mock::ModelCall::default();
        call.generate(
            &crate::inference::ModelClient::OpenRouter(client(&server, Settings::default())),
            &control(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            call.trace.field("timing.first_content_ms").is_some(),
            content,
            "{chunk}"
        );
    }
}
