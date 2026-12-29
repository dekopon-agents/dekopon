use super::*;
use crate::session::ConfiguredModels;
use aws_smithy_eventstream::frame::write_message_to;
use aws_smithy_types::event_stream::{Header, HeaderValue, Message};
use dekopon_model::inference::ModelClient;
use dekopon_test_support::LoopbackServer;
use serde_json::{Value, json};

fn response(events: &[(&'static str, Value)]) -> Vec<u8> {
    let mut body = Vec::new();
    for &(kind, ref payload) in events {
        let message = Message::new(serde_json::to_vec(payload).unwrap())
            .add_header(Header::new(
                ":message-type",
                HeaderValue::String("event".into()),
            ))
            .add_header(Header::new(":event-type", HeaderValue::String(kind.into())));
        write_message_to(&message, &mut body).unwrap();
    }
    let mut wire = format!("HTTP/1.1 200 OK\r\nContent-Type: application/vnd.amazon.eventstream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).into_bytes();
    wire.extend(body);
    wire
}

fn verify_signature(headers: &BTreeMap<&str, &str>, body: &str) {
    use hmac::{Hmac, KeyInit as _, Mac as _};
    use sha2::{Digest, Sha256};
    fn hex(bytes: &[u8]) -> String {
        format!("{:x}", axum::body::Bytes::copy_from_slice(bytes))
    }
    let time = headers["x-amz-date"];
    let day = &time[..8];
    let session = headers["x-amz-security-token"];
    assert_eq!(session, "fixture-session");
    let host = headers["host"];
    let signed = "content-type;host;x-amz-date;x-amz-security-token";
    let canonical = format!(
        "POST\n/model/demo.v1%253A0/converse-stream\n\ncontent-type:application/json\nhost:{host}\nx-amz-date:{time}\nx-amz-security-token:{session}\n\n{signed}\n{}",
        hex(&Sha256::digest(body))
    );
    let scope = format!("{day}/us-west-2/bedrock/aws4_request");
    let sign = format!(
        "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
        hex(&Sha256::digest(canonical))
    );
    let mut key = b"AWS4fixture-secret".to_vec();
    for part in scope.split('/').chain([sign.as_str()]) {
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(part.as_bytes());
        key = mac.finalize().into_bytes().to_vec();
    }
    assert_eq!(
        headers["authorization"],
        format!(
            "AWS4-HMAC-SHA256 Credential=fixture-access/{scope}, SignedHeaders={signed}, Signature={}",
            hex(&key)
        )
    );
}

#[test]
fn configured_bedrock_agent_uses_a_tool_and_settles_both_calls_with_either_auth_method() {
    const CHILD: &str = "DEKOPON_BEDROCK_FIXTURE";
    if std::env::var_os(CHILD).is_none() {
        let home = temporary();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env_clear()
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_ACCESS_KEY_ID", "fixture-access")
            .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
            .env("AWS_SESSION_TOKEN", "fixture-session")
            .env("AWS_BEARER_TOKEN_BEDROCK", "fixture-bearer")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for variable in [Some("AWS_BEARER_TOKEN_BEDROCK"), None] {
        runtime.block_on(tool_turn(variable));
    }
}

fn bedrock_config(variable: Option<&str>) -> ModelConfig {
    serde_json::from_value(json!({
        "name":"direct", "kind":"bedrock", "model":"demo.v1:0", "region":"us-west-2",
        "timeoutMs":10000, "classes":["reasoning"], "apiKeyEnv":variable
    }))
    .unwrap()
}

fn configured(
    server: &LoopbackServer,
    variable: Option<&str>,
) -> (ModelConfig, Arc<task_time::WireModels>) {
    let config = bedrock_config(variable);
    let built = ConfiguredModels::default()
        .construct_with(&config, |key| {
            assert_eq!(key, "AWS_BEARER_TOKEN_BEDROCK");
            Some("fixture-bearer".into())
        })
        .unwrap();
    let ModelClient::Bedrock(client) = Arc::into_inner(built).unwrap() else {
        panic!("expected Bedrock")
    };
    let client = ModelClient::Bedrock(client.with_loopback_endpoint(&server.url()).unwrap());
    (config, Arc::new(task_time::WireModels(Arc::new(client))))
}

fn answer_stream() -> Vec<u8> {
    response(&[
        ("messageStart", json!({"role":"assistant"})),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"text":"Tool "}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"text":"finished."}}),
        ),
        ("contentBlockStop", json!({"contentBlockIndex":0})),
        ("messageStop", json!({"stopReason":"end_turn"})),
        (
            "metadata",
            json!({"usage":{"inputTokens":111,"outputTokens":9,"totalTokens":120}}),
        ),
    ])
}

fn tool_stream(id: &str, name: &str, input: Value) -> Vec<u8> {
    let input = input.to_string();
    response(&[
        ("messageStart", json!({"role":"assistant"})),
        (
            "contentBlockStart",
            json!({"contentBlockIndex":0,"start":{"toolUse":{"name":name,"toolUseId":id}}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":&input[..5]}}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":&input[5..]}}}),
        ),
        ("contentBlockStop", json!({"contentBlockIndex":0})),
        ("messageStop", json!({"stopReason":"tool_use"})),
        (
            "metadata",
            json!({"usage":{"inputTokens":71,"outputTokens":17,"totalTokens":88}}),
        ),
    ])
}

async fn tool_turn(variable: Option<&str>) {
    let command = r#"printf 'tool-output-%s' "$AWS_BEARER_TOKEN_BEDROCK$AWS_SECRET_ACCESS_KEY$AWS_ACCESS_KEY_ID$AWS_SESSION_TOKEN""#;
    let server = LoopbackServer::sequence([
        tool_stream("call_1", "bash", json!({"command":command})),
        answer_stream(),
    ]);
    let (config, models) = configured(&server, variable);
    let directory = temporary();
    let (broker, _requests) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let runner = metered_runner(broker, models, "reviewer", 1_000_000);
    let driver = Arc::new(RecordingDriver::default());
    let route = route(config);
    let agent = route.agent.clone();
    run_session(
        Arc::clone(&runner),
        route,
        message("use the tool"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert_eq!(
        runner.metering.statuses(&agent).unwrap()[0].1.used.0,
        71 + 17 + 111 + 9
    );
    let requests = server.recorded();
    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        let (head, body) = std::str::from_utf8(request)
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap();
        let mut lines = head.lines();
        assert_eq!(
            lines.next(),
            Some("POST /model/demo.v1%3A0/converse-stream HTTP/1.1")
        );
        let headers: BTreeMap<_, _> = lines.map(|line| line.split_once(": ").unwrap()).collect();
        assert_eq!(headers["content-type"], "application/json");
        if variable.is_some() {
            assert_eq!(headers["authorization"], "Bearer fixture-bearer");
            assert!(!headers.contains_key("x-amz-security-token"));
        } else {
            verify_signature(&headers, body);
        }
        for private in [
            "fixture-access",
            "fixture-secret",
            "fixture-session",
            "fixture-bearer",
        ] {
            assert!(!body.contains(private));
        }
        let payload: Value = serde_json::from_str(body).unwrap();
        assert!(payload["system"][0]["text"].is_string());
        assert!(
            payload["toolConfig"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["toolSpec"]["name"] == "bash"
                    && tool["toolSpec"]["inputSchema"]["json"]["type"] == "object")
        );
        let messages = payload["messages"].as_array().unwrap();
        assert!(messages[0].to_string().contains("use the tool"));
        if index == 1 {
            let [.., call, result] = &messages[..] else {
                panic!("missing tool exchange")
            };
            assert_eq!(call["role"], "assistant");
            assert_eq!(
                call["content"][0]["toolUse"],
                json!({"name":"bash","toolUseId":"call_1","input":{"command":command}})
            );
            assert_eq!(result["role"], "user");
            let output = &result["content"][0]["toolResult"];
            assert_eq!(output["toolUseId"], "call_1");
            assert!(
                output["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("tool-output-")
            );
        }
    }
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_keeps_room_card_instructions_stable_across_follows_and_reactions() {
    let server = LoopbackServer::serving(&answer_stream(), 4);
    let (_, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    super::slack_room_journal::assert_room_card_instructions(server, models).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_replays_journaled_tool_input_as_an_object_after_restart() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let server = LoopbackServer::once(&answer_stream());
    let (config, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    let route = persistent_route(config, window());
    let driver = Arc::new(RecordingDriver::default());
    let script = ModelScript::new([script_call("printf journal-output"), answer("saved")]);
    run_session(
        journaled_runner(broker.clone(), Arc::new(script), journal.path()),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    run_session(
        journaled_runner(broker, models, journal.path()),
        route,
        message("second"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["saved", "Tool finished."]);
    let request = server.request_text();
    let body: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    let blocks: Vec<_> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
        .collect();
    assert!(
        blocks
            .iter()
            .any(|block| block["toolUse"]["input"] == json!({"command":"printf journal-output"}))
    );
    assert!(blocks.iter().any(|block| {
        block["toolResult"]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("journal-output"))
    }));
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_refuses_a_pdf_but_reads_csv_and_passes_the_pdf_to_a_command() {
    let server = LoopbackServer::sequence([
        tool_stream("pdf", "fetch_chat_asset", json!({"id":1})),
        tool_stream("csv", "fetch_chat_asset", json!({"id":2})),
        tool_stream("read", "bash", json!({"command":"python chat-asset:1"})),
        answer_stream(),
    ]);
    let (config, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    let directory = temporary();
    let (broker, mut observed) =
        lost_task::cold_asset_broker(directory.path(), lost_task::python_responses(), |inputs| {
            let [pdf, _stdout] = inputs.try_into().unwrap();
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut fs::File::from(pdf), &mut bytes).unwrap();
            assert_eq!(bytes, b"%PDF-1.4 report-bytes");
        })
        .await;
    let mut runner = runner_with(broker, models, 4);
    Arc::get_mut(&mut runner)
        .unwrap()
        .asset_fetchers
        .insert("dev".into(), Arc::new(memory::ChatFiles));
    let mut inbound = message("Read these files");
    inbound.assets = vec![
        pending("report.pdf", "application/pdf", 21),
        pending("data.csv", "text/csv", 17),
        pending("contract.doc", "application/msword", 50),
    ];
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route(config),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert!(matches!(
        observed.recv().await.unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    let BrokerRequest::Run { word, assets, .. } = observed.recv().await.unwrap().request else {
        panic!("expected a command with the PDF")
    };
    assert_eq!(word, "python");
    assert_eq!(assets[0].id, 1);
    let requests = server.recorded();
    assert_eq!(requests.len(), 4);
    let messages = |index: usize| {
        let body = std::str::from_utf8(&requests[index])
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap()
            .1;
        let mut payload: Value = serde_json::from_str(body).unwrap();
        payload["messages"].take()
    };
    let first = messages(0);
    let inventory = first[0]["content"][0]["text"].as_str().unwrap();
    for name in ["report.pdf", "contract.doc"] {
        assert!(
            inventory.lines().any(|line| {
                line.contains(name) && line.contains("model cannot be shown documents")
            }),
            "{inventory}"
        );
    }
    let last = messages(3);
    for index in 1..=3 {
        let prompt = messages(index).to_string();
        assert!(!prompt.contains("follows in the next message"));
        assert!(!prompt.contains("[report.pdf (application/pdf)"));
    }
    let results: Vec<_> = last
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
        .filter_map(|block| block.get("toolResult"))
        .collect();
    assert_eq!(
        results[0]["content"][0]["text"],
        "chat-asset:1 cannot be opened: this agent's model cannot be shown documents."
    );
    assert_eq!(results[1]["content"][0]["text"], "item,price\npear,2");
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_openai_route_shows_the_pdf_unless_bedrock_can_take_over() {
    for fallback in [false, true] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([fetch_asset_call(1), answer("done")]);
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .unwrap()
            .asset_fetchers
            .insert("dev".into(), Arc::new(memory::ChatFiles));
        let mut route = persistent_route(model_config(), window());
        if fallback {
            route.failover = Some(Arc::new(crate::session::Failover::new(
                vec![Arc::clone(&route.model), Arc::new(bedrock_config(None))],
                None,
                1,
            )));
        }
        let mut inbound = message("Read the PDF");
        inbound.assets = vec![pending("report.pdf", "application/pdf", 21)];
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        if fallback {
            let prompt = models.prompt(0);
            assert!(
                prompt
                    .iter()
                    .any(|(_, text)| text.contains("cannot be shown documents"))
            );
            assert!(
                prompt
                    .iter()
                    .all(|(_, text)| !text.contains("Call fetch_chat_asset"))
            );
            assert!(tool_message(&models, 1).contains("cannot be shown documents"));
            assert!(model_files(&models, 1).is_empty());
        } else {
            assert_eq!(
                model_files(&models, 1),
                [(
                    "report.pdf".into(),
                    "application/pdf".into(),
                    b"%PDF-1.4 report-bytes".to_vec()
                )]
            );
        }
    }
}
