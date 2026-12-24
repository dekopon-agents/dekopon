use std::{fs, io, ops::ControlFlow, path::Path, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::{Redacted, private_file::lock_path as credential_lock_path};
use dekopon_model_auth::chatgpt::ChatGptEndpoints;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::TempDir;

use super::{CodexClient, replay_transcript, request_body_json};
use crate::{
    control::TurnControl,
    inference::{GenerateRequest, InferenceModel},
    mock::{MockResponse, MockServer},
    model::{CompletionOptions, ContentPart, ModelMessage, ModelTool},
    stream::TurnEvent,
};

const AUTH_VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatGptCredentials {
    version: u32,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    access: Redacted<String>,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    refresh: Redacted<String>,
    expires_at: u64,
    account_id: String,
}

fn save_credentials(path: &Path, credentials: &ChatGptCredentials) -> io::Result<()> {
    fs::write(path, serde_json::to_vec(credentials)?)
}

fn load_credentials(path: &Path) -> io::Result<ChatGptCredentials> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

async fn generate_turn(
    model: &CodexClient,
    messages: &[ModelMessage],
    tools: &[ModelTool],
    options: &CompletionOptions,
    observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
) -> Result<crate::model::AssistantTurn, crate::error::InferenceError> {
    let control = TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(2))?;
    model
        .generate(
            GenerateRequest {
                messages,
                tools,
                options,
            },
            observe,
            &control,
        )
        .await
}

fn ignored(_event: TurnEvent) -> ControlFlow<()> {
    ControlFlow::Continue(())
}

fn recorded(events: &[TurnEvent]) -> Vec<String> {
    events
        .iter()
        .map(|event| match event {
            TurnEvent::TextDelta(text) => format!("text:{}", text.as_str()),
            TurnEvent::Retrying { .. } | TurnEvent::RetryAnswered => panic!("unexpected retry"),
        })
        .collect()
}

fn fake_access(account: &str) -> String {
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({
            "https://api.openai.com/auth": {"chatgpt_account_id": account}
        }))
        .expect("serialize JWT fixture"),
    );
    format!("header.{payload}.signature")
}

#[tokio::test]
async fn builds_codex_responses_payload_with_native_items() {
    let mut assistant = crate::model::AssistantTurn::new(None, Vec::new(), None)
        .with_codex_continuation(
            vec![json!({
                "type": "reasoning",
                "id": "rs_1",
                "encrypted_content": "opaque"
            })],
            crate::model::ModelKey::fixture(),
            None,
        );
    assistant.tool_calls.push(crate::model::ModelToolCall {
        id: "call-1".into(),
        kind: "function".to_owned(),
        function: crate::model::ModelFunctionCall {
            name: "echo_echo".to_owned(),
            arguments: "{}".to_owned(),
        },
    });
    let messages = vec![
        ModelMessage::system("Be concise"),
        ModelMessage::user("echo"),
        crate::model::assistant_message(&assistant),
        ModelMessage::tool("call-1", "{}"),
    ];
    let body = request_body_json(
        "gpt-test",
        &messages,
        &[ModelTool {
            name: "echo_echo".to_owned(),
            description: "Echo".to_owned(),
            parameters: json!({"type":"object"}),
        }],
        &CompletionOptions::default(),
    )
    .await
    .expect("request body");

    assert_eq!(body["instructions"], "Be concise");
    assert_eq!(body["tools"][0]["name"], "echo_echo");
    assert_eq!(body["input"][1]["type"], "reasoning");
    assert_eq!(body["input"][2]["type"], "function_call");
    assert_eq!(body["input"][2]["arguments"], "{}");
    assert_eq!(body["input"][3]["type"], "function_call_output");
}

fn request_text(fragment: &Value) -> String {
    serde_json::to_string(fragment).expect("serialize request fragment")
}

fn bash_tool() -> ModelTool {
    ModelTool {
        name: "bash".to_owned(),
        description: "Run a sandboxed script".to_owned(),
        parameters: json!({
            "type": "object",
            "properties": {"command": {"type": "string"}},
            "required": ["command"],
        }),
    }
}

fn scripted_turn(turn: u32, call_id: &str, script: &str) -> crate::model::AssistantTurn {
    tool_turn(turn, call_id, "bash", &json!({"command": script}))
}

fn tool_turn(
    turn: u32,
    call_id: &str,
    name: &str,
    arguments: &Value,
) -> crate::model::AssistantTurn {
    let arguments = arguments.to_string();
    crate::model::AssistantTurn::new(
        None,
        vec![crate::model::ModelToolCall {
            id: call_id.into(),
            kind: "function".to_owned(),
            function: crate::model::ModelFunctionCall {
                name: name.to_owned(),
                arguments: arguments.clone(),
            },
        }],
        None,
    )
    .with_codex_continuation(
        vec![
            json!({
                "type": "reasoning",
                "id": format!("rs_{turn}"),
                "encrypted_content": "opaque",
            }),
            json!({
                "type": "function_call",
                "id": format!("fc_{turn}"),
                "call_id": call_id,
                "name": name,
                "arguments": arguments,
            }),
        ],
        crate::model::ModelKey::fixture(),
        None,
    )
}

#[tokio::test]
async fn attachments_become_responses_input_parts() {
    let messages = [ModelMessage::user_with_parts(vec![
        ContentPart::Text("what does this say?".to_owned()),
        ContentPart::Image {
            mime: "image/png".to_owned(),
            data: crate::asset::DiskBlob::from_bytes(b"PNG")
                .expect("spool")
                .into(),
        },
        ContentPart::File {
            name: "spec.pdf".to_owned(),
            mime: "application/pdf".to_owned(),
            data: crate::asset::DiskBlob::from_bytes(b"PDF")
                .expect("spool")
                .into(),
        },
    ])];
    let cloned = messages.clone();
    for _ in 0..3 {
        let body = request_body_json("gpt-5-codex", &cloned, &[], &CompletionOptions::default())
            .await
            .expect("request body");

        assert_eq!(
            body["input"][0]["content"],
            json!([
                {"type": "input_text", "text": "what does this say?"},
                {"type": "input_image", "image_url": format!("data:{};base64,UE5H", "image/png")},
                {"type": "input_file", "filename": "spec.pdf", "file_data": "data:application/pdf;base64,UERG"},
            ])
        );
    }
}

#[tokio::test]
async fn every_input_item_keeps_the_shape_the_responses_api_is_sent() {
    let assistant = crate::model::AssistantTurn::new(
        Some("here you go".to_owned()),
        vec![crate::model::ModelToolCall {
            id: "call-9".into(),
            kind: "function".to_owned(),
            function: crate::model::ModelFunctionCall {
                name: "bash".to_owned(),
                arguments: r#"{"command":"ls"}"#.to_owned(),
            },
        }],
        None,
    );
    let messages = vec![
        ModelMessage::user("what is here?"),
        crate::model::assistant_message(&assistant),
        ModelMessage::tool("call-9", "one file"),
    ];

    let body = request_body_json(
        "gpt-test",
        &messages,
        &[bash_tool()],
        &CompletionOptions::default(),
    )
    .await
    .expect("request body");

    assert_eq!(
        body["input"],
        json!([
            {"type": "message", "role": "user",
             "content": [{"type": "input_text", "text": "what is here?"}]},
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "here you go", "annotations": []}]},
            {"type": "function_call", "call_id": "call-9", "name": "bash",
             "arguments": "{\"command\":\"ls\"}"},
            {"type": "function_call_output", "call_id": "call-9", "output": "one file"},
        ])
    );
    assert_eq!(
        body["tools"],
        json!([{
            "type": "function",
            "name": "bash",
            "description": "Run a sandboxed script",
            "parameters": bash_tool().parameters,
        }])
    );
    assert_eq!(body["text"], json!({"verbosity": "low"}));
    assert_eq!(body["tool_choice"], "auto");
    assert_eq!(body["parallel_tool_calls"], true);
}

#[tokio::test]
async fn a_text_only_user_message_keeps_its_single_input_text_part() {
    let body = request_body_json(
        "gpt-5-codex",
        &[ModelMessage::user("how many files?")],
        &[],
        &CompletionOptions::default(),
    )
    .await
    .expect("request body");

    assert_eq!(
        body["input"][0]["content"],
        json!([{"type": "input_text", "text": "how many files?"}])
    );
}

#[tokio::test]
async fn an_appended_turn_extends_the_request_input_and_leaves_its_prefix_untouched() {
    let tools = vec![bash_tool()];
    let mut messages = vec![
        ModelMessage::system("Be concise."),
        ModelMessage::user("how many files are in the repository?"),
    ];
    let mut bodies = vec![
        request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
            .await
            .expect("request body"),
    ];
    messages.push(crate::model::assistant_message(&scripted_turn(
        1,
        "call_1",
        "ls | wc -l",
    )));
    messages.push(ModelMessage::tool("call_1", "12\n"));
    bodies.push(
        request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
            .await
            .expect("request body"),
    );
    messages.push(crate::model::assistant_message(&tool_turn(
        2,
        "call_2",
        "fetch_chat_asset",
        &json!({"id": 3}),
    )));
    messages.push(ModelMessage::tool(
        "call_2",
        "chat-asset:3 follows in the next message.",
    ));
    messages.push(ModelMessage::user_with_parts(vec![
        ContentPart::Text("chat-asset:3:".to_owned()),
        ContentPart::Image {
            mime: "image/png".to_owned(),
            data: crate::asset::DiskBlob::from_bytes(b"PNG")
                .expect("spool")
                .into(),
        },
    ]));
    bodies.push(
        request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
            .await
            .expect("request body"),
    );
    messages.push(crate::model::assistant_message(&scripted_turn(
        3,
        "call_3",
        "ls -a | wc -l",
    )));
    messages.push(ModelMessage::tool("call_3", "12\n"));
    bodies.push(
        request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
            .await
            .expect("request body"),
    );

    assert_eq!(
        bodies[2]["input"]
            .as_array()
            .expect("input array")
            .iter()
            .rev()
            .take(2)
            .collect::<Vec<_>>(),
        [
            &json!({"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "chat-asset:3:"},
                {"type": "input_image", "image_url": "data:image/png;base64,UE5H"},
            ]}),
            &json!({"type": "function_call_output", "call_id": "call_2",
                    "output": "chat-asset:3 follows in the next message."}),
        ]
    );
    for pair in bodies.windows(2) {
        let (previous, next) = (&pair[0], &pair[1]);
        assert_eq!(
            previous["instructions"], next["instructions"],
            "an appended turn rewrote the instructions that open every request"
        );
        assert_eq!(
            previous["tools"], next["tools"],
            "an appended turn rewrote the tool definitions"
        );
        let previous_input = previous["input"].as_array().expect("input array");
        let next_input = next["input"].as_array().expect("input array");
        assert!(
            next_input.len() > previous_input.len(),
            "an appended turn must extend the input rather than replace it"
        );
        assert_eq!(
            previous_input.as_slice(),
            &next_input[..previous_input.len()],
            "an earlier input item changed between turns; the cached prefix ends there"
        );
    }
}

#[tokio::test]
async fn only_an_unbounded_system_message_rewrites_the_front_of_the_request() {
    let tools = vec![bash_tool()];
    let assistant = scripted_turn(1, "call_1", "ls | wc -l");
    let history = vec![
        ModelMessage::system("Be concise."),
        ModelMessage::user("how many files are in the repository?"),
        crate::model::assistant_message(&assistant),
        ModelMessage::tool("call_1", "12\n"),
    ];
    let mut injected = history.clone();
    injected.insert(2, ModelMessage::system("Prefer relative paths."));

    let plain = request_body_json("gpt-test", &history, &tools, &CompletionOptions::default())
        .await
        .expect("request body");
    let hoisted = request_body_json("gpt-test", &injected, &tools, &CompletionOptions::default())
        .await
        .expect("request body");

    assert_eq!(
        request_text(&plain["input"]),
        request_text(&hoisted["input"]),
        "the injected system message is invisible in input, which is what makes this a trap"
    );
    assert_eq!(plain["instructions"], "Be concise.");
    let bounded = request_body_json(
        "gpt-test",
        &injected,
        &tools,
        &CompletionOptions::default().with_instruction_prefix(1),
    )
    .await
    .unwrap();
    assert_eq!(bounded["instructions"], plain["instructions"]);
    assert_eq!(bounded["input"][0], plain["input"][0]);
    assert_eq!(bounded["input"][1]["role"], "user");
    assert_eq!(
        bounded["input"][1]["content"][0]["text"],
        "Prefer relative paths."
    );
    assert_eq!(
        hoisted["instructions"], "Be concise.\n\nPrefer relative paths.",
        "a mid-history system message is joined onto the front of the request"
    );
}

#[tokio::test]
async fn a_repeated_system_message_silently_doubles_the_instructions() {
    let system = "Be concise.";
    let messages = vec![
        ModelMessage::system(system),
        ModelMessage::user("how many files are in the repository?"),
        ModelMessage::system(system),
    ];

    let body = request_body_json("gpt-test", &messages, &[], &CompletionOptions::default())
        .await
        .expect("request body");

    assert_eq!(body["instructions"], format!("{system}\n\n{system}"));
    assert_eq!(
        body["input"].as_array().expect("input array").len(),
        1,
        "neither system message reaches input, so the duplication is invisible there"
    );
}

#[tokio::test]
async fn codex_requests_never_ask_the_provider_to_retain_the_conversation() {
    // store: false is a data-retention decision, not a tuning knob, since flipping it would
    // send conversation content into the provider's storage.
    let assistant = scripted_turn(1, "call_1", "ls | wc -l");
    let opening = request_body_json(
        "gpt-test",
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
    )
    .await
    .expect("request body");
    let resumed = request_body_json(
        "gpt-test",
        &[
            ModelMessage::user("how many files are in the repository?"),
            crate::model::assistant_message(&assistant),
            ModelMessage::tool("call_1", "12\n"),
        ],
        &[bash_tool()],
        &CompletionOptions::default(),
    )
    .await
    .expect("request body");

    for body in [&opening, &resumed] {
        assert_eq!(body["store"], false);
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    }
}

fn cached_conversation() -> Vec<ModelMessage> {
    let assistant = scripted_turn(1, "call_1", "ls | wc -l");
    vec![
        ModelMessage::system("Be concise."),
        ModelMessage::user("how many files are in the repository?"),
        crate::model::assistant_message(&assistant),
        ModelMessage::tool("call_1", "12\n"),
    ]
}

#[tokio::test]
async fn a_request_without_a_cache_key_carries_no_cache_field_at_all() {
    let messages = cached_conversation();
    let tools = vec![bash_tool()];
    let plain = request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
        .await
        .expect("request body");

    assert!(
        plain.get("prompt_cache_key").is_none(),
        "a keyless request grew a cache field"
    );
    assert!(
        !request_text(&plain).contains("prompt_cache_key"),
        "the field name reached the wire without a key to carry"
    );

    let blank = request_body_json(
        "gpt-test",
        &messages,
        &tools,
        &CompletionOptions::default().with_prompt_cache_key("   "),
    )
    .await
    .expect("request body");
    assert_eq!(request_text(&blank), request_text(&plain));
}

#[tokio::test]
async fn a_cache_key_adds_one_field_and_disturbs_nothing_else() {
    let messages = cached_conversation();
    let tools = vec![bash_tool()];
    let plain = request_body_json("gpt-test", &messages, &tools, &CompletionOptions::default())
        .await
        .expect("request body");
    let keyed = request_body_json(
        "gpt-test",
        &messages,
        &tools,
        &CompletionOptions::default().with_prompt_cache_key("session-7"),
    )
    .await
    .expect("request body");

    assert_eq!(keyed["prompt_cache_key"], "session-7");
    let plain_fields = plain.as_object().expect("request object");
    let keyed_fields = keyed.as_object().expect("request object");
    assert_eq!(
        keyed_fields.len(),
        plain_fields.len() + 1,
        "the cache key added or removed a field other than its own"
    );
    for (field, value) in plain_fields {
        assert_eq!(
            request_text(value),
            request_text(&keyed_fields[field]),
            "the cache key rewrote {field}, which is part of the prefix it is supposed to hit"
        );
    }
}

#[tokio::test]
async fn the_codex_transport_sends_a_cache_key_only_when_a_caller_supplies_one() {
    let completion = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
    );
    let server = MockServer::start(vec![
        MockResponse::sse(completion),
        MockResponse::sse(completion),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(
        &path,
        &ChatGptCredentials {
            version: AUTH_VERSION,
            access: Redacted::new(fake_access("acct-test")),
            refresh: Redacted::new("refresh-secret".to_owned()),
            expires_at: u64::MAX,
            account_id: "acct-test".to_owned(),
        },
    )
    .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");
    let messages = vec![ModelMessage::user("hello")];

    generate_turn(
        &model,
        &messages,
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("keyless turn");
    generate_turn(
        &model,
        &messages,
        &[],
        &CompletionOptions::default().with_prompt_cache_key("session-7"),
        &mut ignored,
    )
    .await
    .expect("keyed turn");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        !requests[0]
            .lines()
            .any(|line| line.trim_end_matches('\r').starts_with("session-id:"))
    );
    let (_, plain) = requests[0].split_once("\r\n\r\n").unwrap();
    let plain: serde_json::Value = serde_json::from_str(plain).unwrap();
    assert!(plain.get("prompt_cache_key").is_none());
    assert!(
        requests[1]
            .lines()
            .any(|line| line.trim_end_matches('\r') == "session-id: session-7")
    );
    let (_, keyed) = requests[1].split_once("\r\n\r\n").unwrap();
    let keyed: serde_json::Value = serde_json::from_str(keyed).unwrap();
    assert_eq!(keyed["prompt_cache_key"], "session-7");
}

#[test]
fn parses_text_tool_calls_and_encrypted_reasoning() {
    let stream = concat!(
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_1\",\"encrypted_content\":\"opaque\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"echo_echo\",\"arguments\":\"\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"delta\":\"{\\\"message\\\":\\\"hello\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"echo_echo\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":120,\"input_tokens_details\":{\"cached_tokens\":100},\"output_tokens\":30,\"output_tokens_details\":{\"reasoning_tokens\":7},\"total_tokens\":150}}}\n\n",
        "data: [DONE]\n\n"
    );

    let turn = replay_transcript(stream, &mut ignored).expect("valid response stream");

    assert_eq!(turn.tool_calls.len(), 1);
    assert_eq!(turn.tool_calls[0].function.name, "echo_echo");
    assert_eq!(
        turn.tool_calls[0].function.arguments,
        r#"{"message":"hello"}"#
    );
    let items = turn.codex_items().expect("native continuation");
    assert_eq!(items[0]["type"], "reasoning");
    assert_eq!(items.len(), 1);
    assert_eq!(
        turn.usage,
        Some(dekopon_model_token_governor::ModelUsage {
            input_tokens: Some(120),
            cache_write_tokens: None,
            cached_input_tokens: Some(100),
            output_tokens: Some(30),
            reasoning_output_tokens: Some(7),
            total_tokens: Some(150),
            cost: None,
        })
    );
}

#[test]
fn visible_text_and_tool_calls_are_reported_while_the_turn_is_still_arriving() {
    let stream = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Looking\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\" it up\"}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"echo_echo\",\"arguments\":\"\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"delta\":\"{\\\"message\\\":\\\"hello\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"echo_echo\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n",
        "data: [DONE]\n\n"
    );
    let mut events = Vec::new();
    let mut sink = |event: TurnEvent| -> ControlFlow<()> {
        events.push(event);
        ControlFlow::Continue(())
    };

    let turn = replay_transcript(stream, &mut sink).expect("valid response stream");

    assert_eq!(turn.content.as_deref(), Some("Looking it up"));
    assert_eq!(
        turn.tool_calls[0].function.arguments,
        r#"{"message":"hello"}"#
    );
    assert_eq!(recorded(&events), vec!["text:Looking", "text: it up"]);
}

#[test]
fn a_callback_that_breaks_abandons_the_turn_and_reports_the_interruption() {
    let stream = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"half an\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\" answer\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
    );
    let mut events = Vec::new();
    let mut sink = |event: TurnEvent| -> ControlFlow<()> {
        events.push(event);
        ControlFlow::Break(())
    };

    let error = replay_transcript(stream, &mut sink).expect_err("the caller said stop");

    assert!(
        matches!(error, crate::error::InferenceError::Cancelled),
        "{error:?}"
    );
    assert_eq!(
        recorded(&events),
        vec!["text:half an"],
        "reading continued past the break"
    );
}

#[tokio::test]
async fn a_stopped_subscription_turn_is_an_interruption_rather_than_a_request_failure() {
    let server = MockServer::start(vec![MockResponse::sse(&completion_stream("stopped"))]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-test", "refresh", u64::MAX))
        .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");

    let error = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut |_event: TurnEvent| -> ControlFlow<()> { ControlFlow::Break(()) },
    )
    .await
    .expect_err("the caller said stop");

    assert!(matches!(error, crate::error::InferenceError::Cancelled));
}

#[test]
fn a_usage_free_completion_leaves_usage_absent() {
    let stream = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
    );

    let turn = replay_transcript(stream, &mut ignored).expect("valid response stream");

    assert_eq!(turn.usage, None);
}

#[tokio::test]
async fn subscription_model_replays_reasoning_and_correlates_tool_results() {
    let first = include_str!("../fixtures/codex-tool.sse");
    let second = include_str!("../fixtures/codex-answer.sse");
    let server = MockServer::start(vec![MockResponse::sse(first), MockResponse::sse(second)]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(
        &path,
        &ChatGptCredentials {
            version: AUTH_VERSION,
            access: Redacted::new(fake_access("acct-test")),
            refresh: Redacted::new("refresh-secret".to_owned()),
            expires_at: u64::MAX,
            account_id: "acct-test".to_owned(),
        },
    )
    .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");
    let tools = vec![ModelTool {
        name: "echo_echo".to_owned(),
        description: "Echo input".to_owned(),
        parameters: json!({"type":"object"}),
    }];
    let mut messages = vec![ModelMessage::user("echo hello")];

    let tool_turn = generate_turn(
        &model,
        &messages,
        &tools,
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("tool turn");
    assert_eq!(tool_turn.tool_calls[0].id.as_str(), "call_1");
    messages.push(crate::model::assistant_message(&tool_turn));
    messages.push(ModelMessage::tool("call_1", r#"{"message":"hello"}"#));
    let answer = generate_turn(
        &model,
        &messages,
        &tools,
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("answer turn");

    assert_eq!(answer.content.as_deref(), Some("Echoed hello."));
    assert_eq!(answer.usage.expect("usage").input_tokens, Some(23));
    let requests = server.requests.lock();
    assert_eq!(requests.len(), 2);
    let bodies = requests
        .iter()
        .map(|request| {
            serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap()
        })
        .collect::<Vec<_>>();
    for key in [
        "model",
        "instructions",
        "tools",
        "tool_choice",
        "store",
        "stream",
    ] {
        assert_eq!(bodies[0][key], bodies[1][key]);
    }
    assert_eq!(bodies[0]["input"][0], bodies[1]["input"][0]);
    assert_eq!(bodies[1]["input"][1]["future_field"], "preserved");
    assert_eq!(bodies[1]["input"][2]["arguments"], r#"{"message":"hello"}"#);
    assert_eq!(bodies[1]["input"][3]["call_id"], "call_1");
    assert!(requests[1].contains("opaque"));
    assert!(requests[1].contains("function_call_output"));
    assert!(requests[1].contains("call_1"));
}

#[tokio::test]
async fn subscription_model_refreshes_expired_credentials_before_inference() {
    let refreshed_access = fake_access("acct-refreshed");
    let server = MockServer::start(vec![
        MockResponse::json(json!({
            "access_token": refreshed_access,
            "refresh_token": "refresh-new",
            "expires_in": 3600
        })),
        MockResponse::sse(concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"refreshed\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
        )),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(
        &path,
        &ChatGptCredentials {
            version: AUTH_VERSION,
            access: Redacted::new(fake_access("acct-old")),
            refresh: Redacted::new("refresh-old".to_owned()),
            expires_at: 0,
            account_id: "acct-old".to_owned(),
        },
    )
    .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");

    let turn = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("model turn");

    assert_eq!(turn.content.as_deref(), Some("refreshed"));
    let credentials = load_credentials(&path).expect("refreshed credentials persisted");
    assert_eq!(credentials.account_id, "acct-refreshed");
    assert_eq!(credentials.refresh.expose(), "refresh-new");
    let requests = server.requests.lock();
    assert!(requests[0].contains("grant_type=refresh_token"));
    assert!(requests[1].contains("chatgpt-account-id: acct-refreshed"));
}

#[tokio::test(start_paused = true)]
async fn a_renewal_that_never_connected_is_sent_when_the_port_opens() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let model_server = MockServer::start(vec![MockResponse::sse(&completion_stream("hello"))]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0)).unwrap();
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(10),
        ChatGptEndpoints::local(&format!("http://{closed}")),
        format!("{}/responses", model_server.base_url()),
        &[],
    )
    .unwrap();
    let control = TurnControl::new(
        tokio::sync::watch::channel(false).1,
        Duration::from_secs(30),
    )
    .unwrap();
    let mut call = crate::mock::ModelCall::default();
    let trace = call.trace.clone();
    let client = crate::inference::ModelClient::Codex(model);
    let runnable = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let (turn, token_server) = tokio::join!(call.generate(&client, &control), async {
        while trace.field("error.type").is_none() {
            tokio::task::yield_now().await;
        }
        let server = MockServer::start_at(
            &closed,
            vec![MockResponse::json(json!({
                "access_token": fake_access("acct-new"),
                "refresh_token": "refresh-new",
                "expires_in": 3600,
            }))],
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        server
    });
    runnable.abort();
    assert_eq!(call.retries.len(), 1);
    assert_eq!(turn.unwrap().content.as_deref(), Some("hello"));
    assert_eq!(
        token_server.request_uris(),
        [format!("{}/token", token_server.base_url())]
    );
    assert_eq!(model_server.connections(), 1);
}

fn credential_fixture(account: &str, refresh: &str, expires_at: u64) -> ChatGptCredentials {
    ChatGptCredentials {
        version: AUTH_VERSION,
        access: Redacted::new(fake_access(account)),
        refresh: Redacted::new(refresh.to_owned()),
        expires_at,
        account_id: account.to_owned(),
    }
}

fn completion_stream(text: &str) -> String {
    format!(
        concat!(
            "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"{}\"}}\n\n",
            "data: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\"}}}}\n\n"
        ),
        text
    )
}

#[tokio::test]
async fn a_credential_another_process_rotated_is_adopted_rather_than_refreshed_again() {
    let server = MockServer::start(vec![MockResponse::sse(&completion_stream("adopted"))]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");
    save_credentials(
        &path,
        &credential_fixture("acct-fresh", "refresh-fresh", u64::MAX),
    )
    .expect("another process completes its refresh");

    let turn = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("the adopted credential must serve the turn");

    assert_eq!(turn.content.as_deref(), Some("adopted"));
    let requests = server.requests();
    assert_eq!(
        requests.len(),
        1,
        "the client spent a refresh token another process had already retired"
    );
    assert!(requests[0].contains("chatgpt-account-id: acct-fresh"));
    assert_eq!(
        load_credentials(&path)
            .expect("stored credentials")
            .refresh
            .expose(),
        "refresh-fresh",
        "the adopted credential was overwritten with the stale one"
    );
    assert!(
        credential_lock_path(&path)
            .expect("lock path")
            .try_exists()
            .unwrap_or(false),
        "no lock was taken around the refresh"
    );
}

#[tokio::test]
async fn an_unauthorized_turn_adopts_a_newer_stored_credential_before_retrying() {
    let server = MockServer::start(vec![
        MockResponse::failure(401, json!({"error": {"code": "expired"}})),
        MockResponse::sse(&completion_stream("retried")),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(
        &path,
        &credential_fixture("acct-old", "refresh-old", u64::MAX - 1),
    )
    .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");
    save_credentials(
        &path,
        &credential_fixture("acct-fresh", "refresh-fresh", u64::MAX),
    )
    .expect("another process completes its refresh");

    let turn = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("the retry must use the adopted credential");

    assert_eq!(turn.content.as_deref(), Some("retried"));
    let requests = server.requests();
    assert_eq!(
        requests.len(),
        2,
        "the forced refresh spent a retired refresh token"
    );
    assert!(requests[1].contains("chatgpt-account-id: acct-fresh"));
}

#[cfg(unix)]
#[tokio::test]
async fn a_rotated_credential_completes_the_turn_when_the_write_fails() {
    use std::os::unix::fs::PermissionsExt as _;

    let server = MockServer::start(vec![
        MockResponse::json(json!({
            "access_token": fake_access("acct-refreshed"),
            "refresh_token": "refresh-new",
            "expires_in": 3600
        })),
        MockResponse::sse(&completion_stream("rotated")),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");

    fs::File::create(credential_lock_path(&path).expect("lock path")).expect("lock file");
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o500))
        .expect("make the credential directory unwritable");
    let turn = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await;
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700))
        .expect("restore the credential directory");

    let turn = turn.expect("a rotated credential must still serve the turn");
    assert_eq!(turn.content.as_deref(), Some("rotated"));
    assert!(server.requests()[1].contains("chatgpt-account-id: acct-refreshed"));
    assert_eq!(
        load_credentials(&path)
            .expect("stored credentials")
            .refresh
            .expose(),
        "refresh-old",
        "the write was supposed to have failed"
    );
}

#[tokio::test]
async fn a_rejected_refresh_reports_the_oauth_error_code() {
    let server = MockServer::start(vec![MockResponse::failure(
        400,
        json!({"error": "invalid_grant", "error_description": "refresh token is expired"}),
    )]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");

    let error = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect_err("a rejected refresh must fail the turn");

    assert!(
        matches!(&error, crate::error::InferenceError::Provider(failure)
        if failure.status == Some(400)
            && failure.diagnostic.contains("invalid_grant")
            && failure.diagnostic.contains("refresh token is expired"))
    );
    let message = error.to_string();
    assert!(
        !message.contains("refresh-old"),
        "the credential reached the error message: {message}"
    );
}

#[tokio::test]
async fn subscription_model_sends_required_headers_and_decodes_text() {
    let server = MockServer::start(vec![MockResponse::sse(concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\"}]}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
    ))]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(
        &path,
        &ChatGptCredentials {
            version: AUTH_VERSION,
            access: Redacted::new(fake_access("acct-test")),
            refresh: Redacted::new("refresh-secret".to_owned()),
            expires_at: u64::MAX,
            account_id: "acct-test".to_owned(),
        },
    )
    .expect("save credentials");
    let model = CodexClient::with_endpoints(
        "gpt-test",
        Some(&path),
        Duration::from_secs(2),
        ChatGptEndpoints::local(&server.base_url()),
        format!("{}/responses", server.base_url()),
        &[],
    )
    .expect("model client");

    let turn = generate_turn(
        &model,
        &[ModelMessage::user("hello")],
        &[],
        &CompletionOptions::default(),
        &mut ignored,
    )
    .await
    .expect("model turn");

    assert_eq!(turn.content.as_deref(), Some("hello"));
    let request = server.requests.lock()[0].clone();
    assert!(request.contains("authorization: Bearer header."));
    assert!(request.contains("chatgpt-account-id: acct-test"));
    assert!(request.contains("originator: dekopon"));
    assert!(request.contains(concat!("user-agent: dekopon/", env!("CARGO_PKG_VERSION"))));
    assert!(request.contains("content-type: application/json; charset=utf-8"));
    let body = request
        .split_once("\r\n\r\n")
        .expect("a request body follows its headers")
        .1;
    assert!(
        request.contains(&format!("content-length: {}", body.len())),
        "{request}"
    );
    assert!(
        body.starts_with(r#"{"model":"gpt-test","store":false,"stream":true,"#),
        "{body}"
    );
    assert!(!body.contains('\n'), "the body carries pretty-printing");
}

#[tokio::test]
async fn responses_released_history_is_explicit_but_io_failure_is_not_hidden() {
    struct Missing(crate::asset::BlobError);
    impl crate::asset::BlobSource for Missing {
        fn pin(&self) -> Result<crate::asset::DiskBlob, crate::asset::BlobError> {
            Err(self.0)
        }
    }
    let message_for = |error| {
        ModelMessage::user_with_parts(vec![ContentPart::Image {
            mime: "image/png".into(),
            data: crate::asset::BlobReference::new(std::sync::Arc::new(Missing(error)), 12, 7),
        }])
    };
    let message = message_for(crate::asset::BlobError::Reclaimed);
    let wire = request_body_json("test", &[message], &[], &CompletionOptions::default())
        .await
        .unwrap()
        .to_string();
    assert!(
        wire.contains("gateway: chat-asset:7 was released"),
        "{wire}"
    );
    assert!(!wire.contains("image_url"));
    let message = message_for(crate::asset::BlobError::LengthChanged);
    assert!(matches!(
        request_body_json("test", &[message], &[], &CompletionOptions::default()).await,
        Err(crate::error::InferenceError::Attachment(
            crate::asset::BlobError::LengthChanged
        ))
    ));
}

#[test]
fn missing_credentials_point_to_the_operator_auth_command() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("missing-auth.json");
    let error = match CodexClient::new("gpt-test", Some(&path), Duration::from_secs(1), &[]) {
        Ok(_) => panic!("missing credentials must fail"),
        Err(error) => error,
    };

    assert!(
        error
            .to_string()
            .contains("dekopon-gatewayd auth chatgpt login")
    );
}
