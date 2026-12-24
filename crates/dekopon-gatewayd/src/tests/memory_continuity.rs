use super::*;

fn broker_config(relaxed: bool) -> Value {
    let mut config = json!({
        "providers": [dekopon_test_support::provider_fixture("cli-probe-provider.wasm")],
        "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
        "capabilities": {
            "cli-probe": {"constraints": {"timeoutMs": 30000}, "capabilities": {
                "cli-probe.count": {}, "cli-probe.upper": {}
            }}
        }
    });
    if relaxed {
        config["chatMemory"] = json!({"continuityPolicy": "relaxed"});
    }
    config
}

fn inbound(kind: ConversationKind, turn: u64, text: &str) -> InboundMessage {
    let mut msg = owned_slack_message(text, false);
    msg.transport = "dev".into();
    msg.conversation.kind = kind;
    msg.thread_continuation = None;
    msg.message_id = MessageId::Native(format!("1700000000.{turn:06}"));
    if kind == ConversationKind::DirectMessage {
        msg.conversation.id = "d0123abc".into();
        msg.conversation.thread = None;
        msg.reply = ReplyTarget::Slack {
            channel: "d0123abc".into(),
            thread_ts: None,
        };
    }
    msg
}

#[tokio::test(flavor = "multi_thread")]
async fn one_policy_controls_journal_replay_and_record_reads_across_tool_changes() {
    for relaxed in [false, true] {
        let journal = temporary();
        let config = broker_config(relaxed);
        for (turn, request, reply) in [
            (1, "Remember this request", "Request saved"),
            (2, "Try the tool", "Tool finished"),
            (3, "Try again", "Tool refused"),
        ] {
            let directory = temporary();
            let (stop, stopped) = tokio::sync::oneshot::channel();
            let policy = if turn == 2 {
                r#"@id("all") permit(principal, action, resource);"#
            } else {
                r#"@id("all") permit(principal, action, resource);
                   @id("no-upper") forbid(principal, action == Dekopon::Action::"cli-probe.upper", resource);"#
            };
            let (broker, task) =
                start_chat_broker(directory.path(), policy, config.clone(), stopped).await;
            for (agent, kind) in [
                ("reviewer", ConversationKind::DirectMessage),
                ("assistant", ConversationKind::DirectMessage),
                ("reviewer", ConversationKind::Channel),
            ] {
                let mut route = persistent_route(model_config(), window());
                route.agent = agent.parse().unwrap();
                let request = format!("{request} in {} with {agent}", kind.as_str());
                let models = if turn == 1 {
                    ModelScript::new([answer(reply)])
                } else {
                    ModelScript::new([
                        read_record("lookup", turn - 1),
                        script_call("probe upper --text kumquat"),
                        answer(reply),
                    ])
                };
                let driver = Arc::new(RecordingDriver::default());
                run_settled(
                    journaled_runner(
                        broker.clone(),
                        Arc::new(Arc::clone(&models)),
                        journal.path(),
                    ),
                    route,
                    inbound(kind, turn * 2, &request),
                    Arc::clone(&driver) as Arc<dyn ChatDriver>,
                )
                .await;
                assert_eq!(driver.replies(), [reply]);
                if turn == 1 {
                    continue;
                }
                let prior = if turn == 2 {
                    format!("Remember this request in {} with {agent}", kind.as_str())
                } else {
                    "KUMQUAT".into()
                };
                let replay = models.prompt(0);
                assert_eq!(
                    replay.iter().any(|(_, text)| text.contains(&prior)),
                    relaxed,
                    "{agent}: {replay:?}"
                );
                let result = |step| {
                    let (role, text) = models.prompt(step).pop().unwrap();
                    assert_eq!(role, "tool");
                    text
                };
                let read = result(1);
                if relaxed {
                    assert!(read.contains(&prior), "{read}");
                } else {
                    assert_eq!(
                        read,
                        dekopon_agent::memory_tools::MemoryRefusal::RecordIneligible.to_string()
                    );
                }
                let call = result(2);
                if turn == 2 {
                    assert!(call.contains("KUMQUAT"), "{call}");
                } else {
                    assert!(call.contains("cli-probe.upper isn't granted in this chat. Granted here: cli-probe.count."), "{call}");
                }
            }
            stop.send(()).unwrap();
            task.await.unwrap();
        }
    }
}
