use super::*;
use crate::session::ConfiguredModels;
use dekopon_model::inference::ModelClient;
use dekopon_test_support::LoopbackServer;

fn response(events: &[Value]) -> Vec<u8> {
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ).into_bytes()
}

fn start(input: u64, write: u64, read: u64) -> Value {
    json!({"type":"message_start","message":{"role":"assistant","usage":{
        "input_tokens":input,"cache_creation_input_tokens":write,"cache_read_input_tokens":read,"output_tokens":1
    }}})
}

fn reply() -> Vec<u8> {
    response(&[
        start(12, 5, 5000),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Tool "}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"finished."}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}),
        json!({"type":"message_stop"}),
    ])
}

fn config() -> Value {
    json!({"kind":"anthropic","model":"claude-sonnet-4-5","apiKeyEnv":"TEST_CLAUDE_KEY"})
}

struct Models {
    direct: task_time::WireModels,
    others: ConfiguredModels,
}

impl Models {
    fn new(
        model: &ModelConfig,
        server: &LoopbackServer,
        resolve: impl FnMut(&str) -> Option<OsString>,
    ) -> Arc<Self> {
        let others = ConfiguredModels::default();
        let built = others.construct_with(model, resolve).unwrap();
        let ModelClient::Anthropic(client) = Arc::into_inner(built).unwrap() else {
            panic!("expected a Messages client")
        };
        let client = ModelClient::Anthropic(client.with_loopback_endpoint(&server.url()).unwrap());
        Arc::new(Self {
            direct: task_time::WireModels(Arc::new(client)),
            others,
        })
    }
}

impl ModelFactory for Models {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if model.name() == "direct" {
            self.direct.build_bound(model, runtime, cancel)
        } else {
            self.others.build_bound(model, runtime, cancel)
        }
    }
}

#[test]
fn configured_anthropic_chat_meters_the_tool_and_answer_and_caches_replayed_history() {
    const CHILD: &str = "DEKOPON_ANTHROPIC_FIXTURE";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env_clear()
            .env(CHILD, "1")
            .env("TEST_CLAUDE_KEY", "fixture-anthropic")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(tool_turn());
}

async fn tool_turn() {
    let command = r#"printf 'tool-output-%s' "$TEST_CLAUDE_KEY""#;
    let input = json!({"command":command}).to_string();
    let server = LoopbackServer::sequence([
        response(&[
            start(21, 5000, 0),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","name":"bash","id":"tool_1","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":&input[..5]}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":&input[5..]}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":17}}),
            json!({"type":"message_stop"}),
        ]),
        reply(),
        reply(),
    ]);
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let mut settings = document(directory.path());
    settings["models"] = json!({"direct": config()});
    settings["routes"]["/fauxlack/dev/dm"]["model"] = json!("direct");
    let mut route = failover::chain(settings);
    assert!(route.model.accepts_images());
    let reserve = route.model.output_reserve().0;
    let window = window();
    route.memory = MemoryPolicy::Persistent(window);
    route.memory_knobs = Some(knobs(window));
    let models = Models::new(&route.model, &server, |name| std::env::var_os(name));
    let driver = Arc::new(RecordingDriver::default());
    let mut runner = metered_runner(
        broker.clone(),
        Arc::clone(&models) as Arc<dyn ModelFactory>,
        "reviewer",
        1_000_000,
    );
    Arc::get_mut(&mut runner).unwrap().journal = Some(Arc::new(
        crate::journal::Journal::open(journal.path(), Duration::from_secs(3600)).unwrap(),
    ));
    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("use the tool"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert_eq!(
        runner.metering.statuses(&route.agent).unwrap()[0].1.used.0,
        21 + 5000 + 17 + 12 + 5 + 5000 + 9
    );
    drop(runner);
    run_session(
        journaled_runner(broker, models, journal.path()),
        route,
        message("again"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished.", "Tool finished."]);
    let requests = server.recorded();
    assert_eq!(requests.len(), 3);
    for (index, request) in requests.iter().enumerate() {
        let (head, body) = std::str::from_utf8(request)
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap();
        let mut lines = head.lines();
        assert_eq!(lines.next(), Some("POST /v1/messages HTTP/1.1"));
        let headers: BTreeMap<_, _> = lines.map(|line| line.split_once(": ").unwrap()).collect();
        assert_eq!(headers["x-api-key"], "fixture-anthropic");
        assert_eq!(headers["anthropic-version"], "2023-06-01");
        assert!(!headers.contains_key("authorization"));
        assert!(!body.contains("fixture-anthropic"));
        let payload: Value = serde_json::from_str(body).unwrap();
        assert_eq!(payload["model"], "claude-sonnet-4-5");
        assert_eq!(payload["stream"], true);
        assert_eq!(payload["max_tokens"], reserve);
        assert!(
            payload["system"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["cache_control"]["type"] == "ephemeral")
        );
        assert!(
            payload["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == "bash" && tool["input_schema"]["type"] == "object")
        );
        let messages = payload["messages"].as_array().unwrap();
        assert!(messages[0].to_string().contains("use the tool"));
        if index != 0 {
            assert_eq!(messages[1]["role"], "assistant");
            assert_eq!(
                messages[1]["content"][0],
                json!({"type":"tool_use","name":"bash","id":"tool_1","input":{"command":command}})
            );
            assert_eq!(messages[2]["role"], "user");
            let result = &messages[2]["content"][0];
            assert_eq!(result["type"], "tool_result");
            assert_eq!(result["tool_use_id"], "tool_1");
            assert!(result["content"].as_str().unwrap().contains("tool-output-"));
            assert_eq!(result["cache_control"]["type"], "ephemeral");
        }
        if index == 2 {
            assert_eq!(messages[3]["content"][0]["text"], "Tool finished.");
            assert!(messages.last().unwrap().to_string().contains("again"));
        }
    }
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn anthropic_keeps_the_cached_prefix_when_the_journal_notice_changes() {
    const TURNS: usize = 7;
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::serving(&reply(), TURNS);
    let (broker, _) = stub_broker(directory.path(), listings(TURNS, &["cli-probe.upper"])).await;
    let mut window = window();
    window.limits.max_turns = 2;
    let mut model = config();
    model["name"] = json!("direct");
    let route = persistent_route(serde_json::from_value(model).unwrap(), window);
    let models = Models::new(&route.model, &server, |_| Some("fixture-anthropic".into()));
    let runner = journaled_runner(broker, models, journal.path());
    let driver = Arc::new(RecordingDriver::default());
    for turn in 1..=TURNS {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(&format!("question {turn}")),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["Tool finished."; TURNS]);
    let requests = server.recorded();
    server.join();
    assert_eq!(requests.len(), TURNS);
    let [mut previous, next] = [TURNS - 2, TURNS - 1].map(|index| {
        let request = std::str::from_utf8(&requests[index]).unwrap();
        serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap()
    });
    assert_eq!(previous["tools"], next["tools"]);
    assert_eq!(previous["system"], next["system"]);
    let previous = previous["messages"].as_array_mut().unwrap();
    let next = next["messages"].as_array().unwrap();
    fn notice(messages: &[Value]) -> &str {
        let current = messages.last().unwrap();
        assert_eq!(current["role"], "user");
        let blocks = current["content"].as_array().unwrap();
        assert_eq!(blocks.last().unwrap()["cache_control"]["type"], "ephemeral");
        let text = blocks[0]["text"].as_str().unwrap();
        assert!(text.contains("Turns before record"));
        text
    }
    assert_ne!(notice(previous), notice(next));
    let (_, history) = previous.split_last_mut().unwrap();
    assert!(!history.is_empty());
    for message in history {
        for block in message["content"].as_array_mut().unwrap() {
            block.as_object_mut().unwrap().remove("cache_control");
        }
    }
    assert_eq!(previous, &next[..previous.len()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn anthropic_low_credit_continues_the_same_turn_on_the_next_model() {
    let first = LoopbackServer::once(&failover::response(
        400,
        json!({"type":"error","error":{
            "type":"invalid_request_error","message":"Your credit balance is too low"
        }}),
    ));
    let second = LoopbackServer::once(&failover::response(
        200,
        json!({"choices":[{"message":answer("backup answer"),"finish_reason":"stop"}]}),
    ));
    let directory = temporary();
    let mut settings = document(directory.path());
    settings["models"]["local-qwen"]["endpoint"] = json!(format!("{}/v1", second.url()));
    settings["models"]["local-qwen"]["stream"] = json!(false);
    settings["models"]["direct"] = config();
    settings["routes"]["/fauxlack/dev/dm"]["failover"] =
        json!([{"model":"direct"},{"model":"local-qwen"}]);
    settings["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = json!("conversation");
    let route = failover::chain(settings);
    let models = Models::new(&route.model, &first, |_| Some("fixture-anthropic".into()));
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner_with(broker, models, 1),
        route,
        message("same question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["backup answer"]);
    assert!(first.request_text().contains("same question"));
    let fallback = second.request_text();
    assert!(fallback.contains("same question"));
    assert!(!fallback.contains("fixture-anthropic"));
    assert!(!fallback.contains("x-api-key"));
    first.join();
    second.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn anthropic_as_a_fallback_receives_journaled_tool_arguments_as_objects() {
    let first = LoopbackServer::once(&failover::response(402, json!({})));
    let second = LoopbackServer::once(&reply());
    let directory = temporary();
    let journal = temporary();
    let mut settings = document(directory.path());
    settings["models"]["local-qwen"]["endpoint"] = json!(format!("{}/v1", first.url()));
    settings["models"]["direct"] = config();
    settings["routes"]["/fauxlack/dev/dm"]["failover"] =
        json!([{"model":"local-qwen"},{"model":"direct"}]);
    settings["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = json!("conversation");
    let mut route = failover::chain(settings);
    let window = window();
    route.memory = MemoryPolicy::Persistent(window);
    route.memory_knobs = Some(knobs(window));
    let models = Models::new(&route.models()[1], &second, |_| {
        Some("fixture-anthropic".into())
    });
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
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
        message("next"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["saved", "Tool finished."]);
    let request = second.request_text();
    let body: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(
        body["messages"][1]["content"][0]["input"],
        json!({"command":"printf journal-output"})
    );
    first.join();
    second.join();
}
