use super::*;
use dekopon_model::openrouter::settings::{Cache, CacheStyle, Settings, Ttl};
use std::sync::atomic::AtomicI64;

const MODEL: &str = "vendor/model";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Pause,
    ChannelFile,
    Turns,
    Bytes,
    Prompt,
    Tools,
    Grants,
    Restart,
    Dated,
    Gap,
    Cut,
    Legacy,
}

struct Bound {
    tools: Value,
    messages: Vec<Value>,
    previous: Option<usize>,
}

#[derive(Default)]
struct Vendor {
    blocks: Vec<Bound>,
    sent: Vec<Vec<usize>>,
    rejected: Vec<usize>,
}

fn normalize(message: &mut Value) {
    if let Some(Value::Array(parts)) = message.get_mut("content") {
        for part in &mut *parts {
            part.as_object_mut().unwrap().remove("cache_control");
        }
        if let [part] = parts.as_slice()
            && part["type"] == "text"
        {
            message["content"] = part["text"].clone();
        }
    }
}

impl Vendor {
    fn reply(&mut self, case: Case, mut body: Value) -> Vec<u8> {
        let request = self.sent.len();
        let tools = body["tools"].take();
        let messages = body["messages"].as_array_mut().unwrap();
        let mut sent = Vec::new();
        for index in 0..messages.len() {
            let message = &mut messages[index];
            normalize(message);
            if let Some(Value::Array(details)) =
                message.as_object_mut().unwrap().remove("reasoning_details")
            {
                for detail in details {
                    let id: usize = detail["signature"].as_str().unwrap().parse().unwrap();
                    let block = &self.blocks[id];
                    if block.tools != tools
                        || block.messages != messages[..index]
                        || (!sent.is_empty() && block.previous != sent.last().copied())
                    {
                        self.rejected.push(id);
                        return b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec();
                    }
                    sent.push(id);
                }
            }
        }
        let mut previous = sent.last().copied();
        self.sent.push(sent);
        let count = if case == Case::Gap && request == 0 {
            3
        } else {
            1
        };
        let mut details = Vec::new();
        for index in 0..count {
            let id = self.blocks.len();
            self.blocks.push(Bound {
                tools: tools.clone(),
                messages: messages.clone(),
                previous,
            });
            let text = if index == 1 {
                "t".repeat(64 * 1024)
            } else {
                "t".into()
            };
            details.push(json!({"index":index,"type":"reasoning.text","text":text,"signature":id.to_string()}));
            previous = Some(id);
        }
        let mut delta = json!({"reasoning_details":details});
        let reason = if case != Case::Gap && messages.last().unwrap()["role"] != "tool" {
            if case == Case::Cut && request == 0 {
                delta["content"] = json!("x".repeat(4097));
            }
            delta["tool_calls"] = json!([router_call(
                &format!("call-{request}"),
                "bash",
                "printf ran"
            )]);
            "tool_calls"
        } else {
            delta["content"] = json!("done");
            "stop"
        };
        let reported = if case == Case::Dated {
            "vendor/model-20260101"
        } else {
            MODEL
        };
        let body = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"model":reported,"choices":[{"delta":delta,"finish_reason":reason}]})
        );
        format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).into_bytes()
    }
}

fn models(url: &str) -> Arc<dyn ModelFactory> {
    let client = dekopon_model::openrouter::OpenRouterClient::new(
        MODEL,
        "synthetic-key".into(),
        Duration::from_secs(5),
        Settings {
            cache: Some(Cache {
                style: CacheStyle::ExplicitPrefix,
                ttl: Some(Ttl::OneHour),
            }),
            ..Settings::default()
        },
        &[],
    )
    .unwrap()
    .with_loopback_endpoint(&format!("{url}/chat/completions"))
    .unwrap();
    Arc::new(crate::tests::task_time::WireModels(Arc::new(
        dekopon_model::inference::ModelClient::OpenRouter(client),
    )))
}

struct MixedModels {
    primary: crate::tests::task_time::WireModels,
    fallback: Arc<dyn ModelFactory>,
}

impl ModelFactory for MixedModels {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if model.vendor_model() == MODEL {
            self.fallback.build_bound(model, runtime, cancel)
        } else {
            self.primary.build_bound(model, runtime, cancel)
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sticky_openrouter_retry_replays_thinking_after_an_anthropic_attempt() {
    let directory = temporary();
    let journal = temporary();
    let first = LoopbackServer::sequence([crate::tests::failover::response(402, json!({}))]);
    let primary = dekopon_model::anthropic::AnthropicClient::new(
        "primary",
        "primary",
        "synthetic-key".into(),
        Duration::from_secs(5),
        &[],
    )
    .unwrap()
    .with_loopback_endpoint(&first.url())
    .unwrap();
    let vendor = Arc::new(Mutex::new(Vendor::default()));
    let server = Arc::clone(&vendor);
    let url = serve_http(move |_, _, body| {
        server
            .lock()
            .reply(Case::Pause, serde_json::from_str(body).unwrap())
    });
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = journaled_runner(
        broker,
        Arc::new(MixedModels {
            primary: crate::tests::task_time::WireModels(Arc::new(
                dekopon_model::inference::ModelClient::Anthropic(primary),
            )),
            fallback: models(&url),
        }),
        journal.path(),
    );
    let mut route = journal_route();
    let mut fallback = model_config();
    if let ModelConfig::OpenaiCompatible { name, model, .. } = &mut fallback {
        *name = "fallback".into();
        *model = MODEL.into();
    }
    route.failover = Some(Arc::new(crate::session::Failover::new(
        vec![Arc::clone(&route.model), Arc::new(fallback)],
        Some(crate::config::FailoverSticky::Conversation),
        1,
    )));
    let driver = Arc::new(RecordingDriver::default());
    for turn in 0..2 {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            question(Case::Pause, turn),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = first.recorded();
    first.join();
    assert_eq!(requests.len(), 1);
    let request = std::str::from_utf8(&requests[0]).unwrap();
    let body: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["messages"][0]["role"], "user");
    let note = &body["messages"][0]["content"][0]["text"];
    assert!(note.as_str().unwrap().starts_with("[gateway: memory]"));
    assert_eq!(driver.replies(), ["done", "done"]);
    let vendor = vendor.lock();
    assert!(vendor.rejected.is_empty());
    assert_eq!(vendor.sent, [vec![], vec![0], vec![0, 1], vec![0, 1, 2]]);
    assert_eq!(vendor.blocks[0].messages[1]["role"], "system");
    assert_eq!(&vendor.blocks[0].messages[1]["content"], note);
}

fn previous_format(directory: &Path) {
    let stem =
        private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem();
    let path = directory.join(stem).with_extension("jsonl");
    let mut journal = String::new();
    for line in fs::read_to_string(&path).unwrap().lines() {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if let Some(spans) = row["h"]["spans"].as_array_mut() {
            for span in spans {
                if let Some(block) = span["field"]
                    .get_mut("Opaque")
                    .and_then(Value::as_object_mut)
                {
                    block.remove("prefix");
                }
            }
            journal.push_str(&row.to_string());
        } else {
            journal.push_str(line);
        }
        journal.push('\n');
    }
    fs::write(path, journal).unwrap();
}

fn replay_route(case: Case) -> crate::routes::BoundRoute {
    if case == Case::Grants {
        return level_route(MemoryLevel::Thread);
    }
    let mut route = persistent_route(
        model_config(),
        MemoryWindow {
            level: MemoryLevel::Channel,
            limits: HistoryLimits {
                max_turns: if case == Case::Turns { 1 } else { 500 },
                max_bytes: if case == Case::Bytes {
                    1200
                } else {
                    512 * 1024
                },
            },
            idle_timeout: Duration::from_secs(2_592_000),
            forget_after: Duration::from_secs(2_592_000),
        },
    );
    route.memory_knobs.as_mut().unwrap().journal_projection =
        crate::config::memory::JournalProjection::NativeOnly;
    if case == Case::Cut {
        route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = 4096.try_into().unwrap();
    }
    route
}

fn question(case: Case, turn: usize) -> InboundMessage {
    let text = format!("question {turn}");
    if case == Case::Grants {
        let user = if (2..4).contains(&turn) { "u2" } else { "u1" };
        let mut inbound = room_message(
            user,
            &format!("1700000000.{:06}", turn + 1),
            "1700000000.000001",
            &text,
        );
        inbound.assets.clear();
        inbound.addressed = Some(true);
        inbound
    } else {
        let mut inbound = message(&text);
        inbound.message_id = MessageId::Native(format!("{}", 100 + turn));
        inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
        if case == Case::ChannelFile {
            inbound.conversation.kind = ConversationKind::Channel;
            if turn == 0 {
                inbound.assets = vec![pending("shot.png", "image/png", 10)];
            }
        }
        inbound
    }
}

async fn drive(case: Case) -> Vec<Vec<usize>> {
    let directory = temporary();
    let journal = temporary();
    let vendor = Arc::new(Mutex::new(Vendor::default()));
    let server = Arc::clone(&vendor);
    let url = serve_http(move |_, _, body| {
        server
            .lock()
            .reply(case, serde_json::from_str(body).unwrap())
    });
    let mut responses = listings(5, &["cli-probe.upper"]);
    if case == Case::Tools {
        for response in responses.iter_mut().skip(2) {
            *response = ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                vec!["probe".to_owned()],
                BTreeMap::new(),
            );
        }
    } else if case == Case::Grants {
        responses = vec![
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("bob", "cli-probe.reverse"),
            mapped("alice", "cli-probe.upper"),
        ];
    }
    let (broker, _) = stub_broker(directory.path(), responses).await;
    let clock = Arc::new(AtomicI64::new(0));
    let build = || {
        crate::tests::task_time::clocked(
            journaled_runner(broker.clone(), models(&url), journal.path()),
            &clock,
        )
    };
    let mut runner = build();
    let mut route = replay_route(case);
    let driver = Arc::new(RecordingDriver::default());
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    for turn in 0..5 {
        let ahead = if case == Case::Pause && turn == 2 {
            7_200_000
        } else {
            0
        };
        clock.store(now + ahead, Ordering::SeqCst);
        if turn == 2 {
            match case {
                Case::Prompt => route.instructions = Some("Answer briefly and kindly.".into()),
                Case::Restart | Case::Dated | Case::Legacy => {
                    drop(runner);
                    if case == Case::Legacy {
                        previous_format(journal.path());
                    }
                    runner = build();
                }
                Case::Pause
                | Case::Turns
                | Case::Bytes
                | Case::ChannelFile
                | Case::Tools
                | Case::Grants
                | Case::Gap
                | Case::Cut => {}
            }
        }
        let inbound = question(case, turn);
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            vendor.lock().rejected,
            Vec::<usize>::new(),
            "{case:?} turn {turn}"
        );
        assert_eq!(driver.replies(), vec!["done"; turn + 1], "{case:?}");
    }
    let mut vendor = vendor.lock();
    assert_eq!(vendor.sent.len(), if case == Case::Gap { 5 } else { 10 });
    if case == Case::Turns || case == Case::Bytes {
        let first_drop = (2..5)
            .map(|turn| 2 * turn)
            .find(|&step| {
                !vendor.blocks[step]
                    .messages
                    .iter()
                    .any(|m| m["content"].to_string().contains("question 0"))
            })
            .expect("the oldest turn left the window");
        assert!(
            vendor.blocks[first_drop]
                .messages
                .iter()
                .any(|m| m["role"] == "tool")
        );
        assert!(vendor.sent[first_drop].is_empty(), "{case:?}");
    }
    if case == Case::Legacy || case == Case::Grants {
        assert!(
            vendor.blocks[4]
                .messages
                .iter()
                .any(|m| m["content"].to_string().contains("question 0"))
        );
    }
    std::mem::take(&mut vendor.sent)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_and_channel_file_preserve_every_thinking_block_through_the_next_tool_step() {
    for case in [Case::Pause, Case::ChannelFile] {
        for (index, blocks) in drive(case).await.into_iter().enumerate() {
            assert_eq!(
                blocks,
                (0..index).collect::<Vec<_>>(),
                "{case:?} step {index}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rolling_history_keeps_answering_without_displaced_reasoning() {
    for case in [Case::Turns, Case::Bytes] {
        let sent = drive(case).await;
        assert_eq!(sent[2], [0, 1], "{case:?}");
        assert_eq!(sent[9].last(), Some(&8), "{case:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn changed_prefixes_keep_answering_and_reuse_new_blocks() {
    for case in [Case::Prompt, Case::Tools, Case::Grants] {
        let sent = drive(case).await;
        assert!(sent[4].is_empty(), "{case:?} {sent:?}");
        assert!(sent[6].contains(&4), "{case:?} {sent:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unchanged_history_replays_every_block_across_restart() {
    for (index, blocks) in drive(Case::Restart).await.into_iter().enumerate() {
        assert_eq!(blocks, (0..index).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rediscovering_a_dated_model_does_not_join_incompatible_runs() {
    let sent = drive(Case::Dated).await;
    assert!(sent[4].is_empty());
    assert_eq!(sent[6], [0, 1, 2, 3]);
    assert_eq!(sent[8], [0, 1, 2, 3, 6, 7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_middle_block_ends_replay_within_the_reply() {
    let sent = drive(Case::Gap).await;
    assert_eq!(sent[1], [0]);
    assert_eq!(sent[2], [0, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn cutting_assistant_text_omits_its_reasoning_and_later_blocks() {
    let sent = drive(Case::Cut).await;
    assert_eq!(sent[1], [0]);
    assert!(sent[2].is_empty());
    assert_eq!(sent[4], [2, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn journals_without_prefixes_keep_the_dialogue_and_skip_old_reasoning() {
    let sent = drive(Case::Legacy).await;
    assert!(sent[4].is_empty());
    assert_eq!(sent[6], [4, 5]);
}
