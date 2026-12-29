use super::*;
use dekopon_broker_protocol::ContinuityPolicy;

fn broker_config(root: &Path, relaxed: bool) -> Value {
    let mut config = json!({
        "providers": [private_provider(root, "cli-probe-provider.wasm")],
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
            let config = broker_config(directory.path(), relaxed);
            let (broker, task) = start_chat_broker(directory.path(), policy, config, stopped).await;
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
                    assert!(
                        read.contains(
                            &dekopon_agent::memory_tools::MemoryRefusal::RecordIneligible
                                .to_string()
                        ),
                        "{read}"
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

const PHOTO: &[u8] = b"\x89PNG\r\n\x1a\nphoto";
const PICTURE: &[u8] = b"\x89PNG\r\n\x1a\npicture";
const LATER_PICTURE: &[u8] = b"\x89PNG\r\n\x1a\nlater picture";

struct Photo(AtomicUsize);

impl AssetFetcher for Photo {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(PHOTO.to_vec()) })
    }
}

fn opened(models: &ModelScript) -> Vec<Vec<u8>> {
    let mut opened = Vec::new();
    for bytes in std::mem::take(&mut *models.image_bytes.lock()) {
        if !opened.contains(&bytes) {
            opened.push(bytes);
        }
    }
    opened
}

async fn files_opened_across_a_tool_change(
    policy: ContinuityPolicy,
    kind: ConversationKind,
    tools: [&[&str]; 2],
    restart: bool,
) {
    let context = format!("{policy:?} {} {tools:?} restart={restart}", kind.as_str());
    let shared = kind == ConversationKind::Channel;
    let second = if shared { "bob" } else { "alice" };
    let listing = |principal: &str, tools: &[&str]| {
        plain_response(
            ResponseEnvelope::chat_capabilities(
                tools.iter().map(|tool| capability(tool)).collect(),
                vec!["gpt-image".to_owned()],
                BTreeMap::new(),
                Some(principal.parse().unwrap()),
            )
            .with_continuity_policy(policy),
        )
    };
    let edited = || plain_response(invoked("gpt-image.edit", json!({"prompt": "edit"})));
    let edit = || script_call("gpt-image edit --prompt edit");
    let (directory, journal, assets) = (temporary(), temporary(), temporary());
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            listing("alice", tools[0]),
            edited(),
            asset_response(PICTURE, "image/png"),
            listing(second, tools[1]),
            edited(),
            asset_response(LATER_PICTURE, "image/png"),
            listing("alice", tools[0]),
        ],
    )
    .await;
    let models = ModelScript::new([
        fetch_asset_call(1),
        edit(),
        answer("first"),
        fetch_asset_call(1),
        fetch_asset_call(2),
        edit(),
        answer("second"),
        fetch_asset_call(1),
        fetch_asset_call(2),
        fetch_asset_call(3),
        answer("third"),
    ]);
    models.capture_images.store(true, Ordering::SeqCst);
    let photo = Arc::new(Photo(AtomicUsize::new(0)));
    let open = || {
        let mut runner = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        );
        let store = asset_store().with_storage(assets.path()).unwrap();
        store
            .attach_journal(runner.journal.as_ref().unwrap())
            .unwrap();
        let unique = Arc::get_mut(&mut runner).unwrap();
        unique.assets = Arc::new(store);
        unique.asset_fetchers.insert(
            "dev".to_owned(),
            Arc::clone(&photo) as Arc<dyn AssetFetcher>,
        );
        runner
    };
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let mut runner = open();
    let kept: [&[&[u8]]; 3] = match policy {
        ContinuityPolicy::Relaxed => [
            &[PHOTO],
            &[PHOTO, PICTURE],
            &[PHOTO, PICTURE, LATER_PICTURE],
        ],
        ContinuityPolicy::Paranoid => [&[PHOTO], &[], &[]],
    };
    for (turn, kept) in (1..).zip(kept) {
        if restart && turn > 1 {
            drop(runner);
            runner = open();
        }
        let mut message = inbound(kind, turn * 2, "make that photo brighter");
        if turn == 1 {
            message.assets = vec![pending("photo.png", "image/png", PHOTO.len() as u64)];
        }
        if turn == 2 && shared {
            message.subject = dekopon_core::AttestedSubject::one(
                "drn:slack:user:t0123abc:u9abc".parse().unwrap(),
            )
            .unwrap();
        }
        let driver = Arc::new(RecordingDriver::default());
        run_settled(
            Arc::clone(&runner),
            persistent_route(model.clone(), window()),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            driver.replies(),
            [["first", "second", "third"][turn as usize - 1]],
            "{context}"
        );
        assert_eq!(opened(&models), kept, "{context} turn {turn}");
    }
    for (request, id) in [(4, 1), (5, 2), (8, 1), (9, 2), (10, 3)] {
        let result = tool_message(&models, request);
        assert_eq!(
            result.contains(&format!("There is no chat-asset:{id} in this conversation")),
            policy == ContinuityPolicy::Paranoid,
            "{context}: {result}"
        );
    }
    assert_eq!(photo.0.load(Ordering::SeqCst), 1, "{context}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relaxed_chats_files_open_under_their_old_numbers_across_tool_changes() {
    const FEWER: &[&str] = &["gpt-image.edit"];
    const MORE: &[&str] = &["cli-probe.upper", "gpt-image.edit"];
    for policy in [ContinuityPolicy::Relaxed, ContinuityPolicy::Paranoid] {
        for kind in [ConversationKind::DirectMessage, ConversationKind::Channel] {
            for tools in [[FEWER, MORE], [MORE, FEWER]] {
                for restart in [false, true] {
                    files_opened_across_a_tool_change(policy, kind, tools, restart).await;
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_that_turns_paranoid_hides_another_grants_picture_from_a_live_chat() {
    for policy in [ContinuityPolicy::Relaxed, ContinuityPolicy::Paranoid] {
        let listing = |principal: &str, tools: &[&str], policy| {
            plain_response(
                ResponseEnvelope::chat_capabilities(
                    tools.iter().map(|tool| capability(tool)).collect(),
                    vec!["gpt-image".to_owned()],
                    BTreeMap::new(),
                    Some(principal.parse().unwrap()),
                )
                .with_continuity_policy(policy),
            )
        };
        let (directory, journal, assets) = (temporary(), temporary(), temporary());
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                listing(
                    "alice",
                    &["cli-probe.upper", "gpt-image.edit"],
                    ContinuityPolicy::Relaxed,
                ),
                plain_response(invoked("gpt-image.edit", json!({"prompt": "edit"}))),
                asset_response(PICTURE, "image/png"),
                listing("bob", &["gpt-image.edit"], ContinuityPolicy::Relaxed),
                listing("bob", &["gpt-image.edit"], policy),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("gpt-image edit --prompt edit"),
            answer("first"),
            answer("second"),
            fetch_asset_call(1),
            answer("third"),
        ]);
        models.capture_images.store(true, Ordering::SeqCst);
        let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let store = asset_store().with_storage(assets.path()).unwrap();
        store
            .attach_journal(runner.journal.as_ref().unwrap())
            .unwrap();
        Arc::get_mut(&mut runner).unwrap().assets = Arc::new(store);
        let mut model = model_config();
        if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
            *modalities = vec![crate::config::Modality::Image];
        }
        for (turn, sender, reply) in [
            (1, "u9xyz", "first"),
            (2, "u9abc", "second"),
            (3, "u9abc", "third"),
        ] {
            let mut message = inbound(ConversationKind::Channel, turn * 2, "carry on");
            message.subject = dekopon_core::AttestedSubject::one(
                format!("drn:slack:user:t0123abc:{sender}").parse().unwrap(),
            )
            .unwrap();
            let driver = Arc::new(RecordingDriver::default());
            run_settled(
                Arc::clone(&runner),
                persistent_route(model.clone(), window()),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
            assert_eq!(driver.replies(), [reply], "{policy:?}");
        }
        let kept: &[&[u8]] = match policy {
            ContinuityPolicy::Relaxed => &[PICTURE],
            ContinuityPolicy::Paranoid => &[],
        };
        let result = tool_message(&models, 4);
        assert_eq!(opened(&models), kept, "{policy:?}: {result}");
    }
}
