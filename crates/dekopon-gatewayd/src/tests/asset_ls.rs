use super::*;
use dekopon_broker_protocol::ChatTransportKind;

pub(super) fn listing(grants: &[&str]) -> ResponseEnvelope {
    ResponseEnvelope::capabilities(
        grants.iter().map(|id| capability(id)).collect(),
        vec!["asset".into(), "probe".into()],
        BTreeMap::new(),
    )
}

fn proposal(id: &str) -> ResponseEnvelope {
    invoked(id, json!({}))
}

fn success() -> ResponseEnvelope {
    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![])
}

#[derive(Default)]
pub(super) struct Downloads(AtomicUsize);

impl AssetFetcher for Downloads {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(b"\x89PNG\r\n\x1a\n".to_vec()) })
    }
}

fn with_downloads(
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
) -> (Arc<SessionRunner>, Arc<Downloads>) {
    let mut runner = runner(broker, Arc::clone(models), 1);
    let downloads = Arc::new(Downloads::default());
    Arc::get_mut(&mut runner).unwrap().asset_fetchers.insert(
        "dev".into(),
        Arc::clone(&downloads) as Arc<dyn AssetFetcher>,
    );
    (runner, downloads)
}

#[tokio::test(flavor = "multi_thread")]
async fn asset_ls_streams_only_this_chats_files_including_new_output_without_downloading() {
    let directory = temporary();
    let grants = ["asset.ls", "cli-probe.upper"];
    let (broker, mut observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(listing(&grants)),
            plain_response(listing(&grants)),
            plain_response(listing(&grants)),
            plain_response(upper_proposal("notes")),
            asset_response(b"notes", "text/plain"),
            plain_response(proposal("asset.ls")),
            plain_response(success()),
            plain_response(proposal("asset.ls")),
            plain_response(success()),
        ],
    )
    .await;
    let models = ModelScript::new([
        answer("Received."),
        answer("Received."),
        script_call("probe upper --text notes"),
        script_call("asset ls"),
        script_call("asset ls | grep pdf"),
        answer("Found it."),
    ]);
    let (runner, downloads) = with_downloads(broker, &models);
    for (chat, name) in [("other", "private.pdf"), ("here", "plan.pdf")] {
        let mut inbound = message_in(chat, "Find the plan");
        inbound
            .assets
            .push(pending(name, "application/pdf", 412 * 1024));
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    run_session(
        runner,
        route(model_config()),
        message_in("here", "Make notes and list all files"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let pdf = "chat-asset:2 — plan.pdf (application/pdf, 412 KB)";
    assert_eq!(
        tool_message(&models, 4),
        format!("chat-asset:3 — cli-probe.upper output (text/plain, 5 B)\n{pdf}\n[exit code: 0]")
    );
    assert_eq!(tool_message(&models, 5), format!("{pdf}\n[exit code: 0]"));
    assert_eq!(downloads.0.load(Ordering::SeqCst), 0);
    let mut runs = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { word, assets, .. } = request.request {
            assert!(assets.is_empty());
            runs.push(word);
        }
    }
    assert_eq!(runs, ["probe", "asset", "asset"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_clips_keep_their_names_and_numbers_in_the_next_turn() {
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            listing(&["asset.ls"]),
            listing(&["asset.ls"]),
            proposal("asset.ls"),
            success(),
            proposal("asset.ls"),
            success(),
        ],
    )
    .await;
    let models = ModelScript::new([
        answer("Received."),
        script_call("asset ls"),
        script_call("asset ls | grep '北'"),
        answer("Found it."),
    ]);
    let (runner, downloads) = with_downloads(broker, &models);
    let mut upload = message("Here are the clips.");
    upload.assets = vec![
        pending("北 門.mp4", "video/mp4", 1024),
        pending("南 門.mp4", "video/mp4", 1024),
        pending("gate.ogg", "audio/ogg", 1024),
        pending("gate.ogg", "audio/ogg", 1024),
        pending(asset::VOICE_NOTE_NAME, "audio/ogg", 1024),
    ];
    for inbound in [upload, message("Find the north gate.")] {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }

    let row = |id, name, mime| {
        format!(
            "chat-asset:{id} — {name} ({mime}, 1 KB) — not readable here; a command can take it as chat-asset:{id}"
        )
    };
    let north = row(1, "北 門.mp4", "video/mp4");
    let south = row(2, "南 門.mp4", "video/mp4");
    let first = row(3, "gate.ogg", "audio/ogg");
    let second = row(4, "gate.ogg", "audio/ogg");
    let voice = row(5, "voice note", "audio/ogg");
    let note = format!(
        "[gateway: files in this conversation\n  {north}\n  {south}\n  {first}\n  {second}\n  {voice}]"
    );
    let prompt = models.prompt(1);
    assert!(
        prompt.iter().any(|(_, text)| text.contains(&note)),
        "{prompt:?}"
    );
    assert_eq!(
        tool_message(&models, 2),
        format!("{voice}\n{second}\n{first}\n{south}\n{north}\n[exit code: 0]")
    );
    assert_eq!(tool_message(&models, 3), format!("{north}\n[exit code: 0]"));
    assert_eq!(downloads.0.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn asset_ls_includes_every_number_omitted_from_the_turn() {
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![listing(&["asset.ls"]), proposal("asset.ls"), success()],
    )
    .await;
    let models = ModelScript::new([script_call("asset ls"), answer("Done.")]);
    let (runner, downloads) = with_downloads(broker, &models);
    let mut inbound = message(&"x".repeat(MAX_INBOUND_TEXT_BYTES - 512));
    inbound.assets = (1..=32)
        .map(|i| pending(&format!("file-{i}.txt"), "text/plain", 42))
        .collect();
    run_session(
        runner,
        route(model_config()),
        inbound,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert!(
        models
            .prompt(0)
            .iter()
            .any(|(_, text)| text.contains("are not listed for space"))
    );
    let expected: String = (1..=32)
        .rev()
        .map(|i| format!("chat-asset:{i} — file-{i}.txt (text/plain, 42 B)\n"))
        .collect();
    assert_eq!(
        tool_message(&models, 1),
        format!("{expected}[exit code: 0]")
    );
    assert_eq!(downloads.0.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_granted_listing_guides_a_wrong_number_and_only_success_writes_files() {
    let directory = temporary();
    let refusal = "dekopon-shell: asset: asset.ls isn't granted in this chat. Granted here: asset.send. `asset --help` shows command syntax.\n";
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            listing(&["asset.send"]),
            refused_command(refusal),
            listing(&["asset.ls", "asset.send"]),
            proposal("asset.ls"),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Denied, Some("policy refused")),
                vec![],
                vec![],
                vec![],
            ),
            proposal("asset.ls"),
            success(),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("asset send chat-asset:99"),
        script_call("asset ls"),
        answer("Unavailable."),
        script_call("asset ls"),
        script_call("asset ls"),
        answer("Done."),
    ]);
    let (runner, _) = with_downloads(broker, &models);
    for chat in ["first", "second"] {
        let mut inbound = message_in(chat, "List");
        inbound.assets.push(pending("file.txt", "text/plain", 3));
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    assert_eq!(
        tool_message(&models, 1),
        "asset: denied: the gateway refused this call before it reached the broker: chat-asset:99: the conversation has no attachment with that number\n[exit code: 126]"
    );
    assert_eq!(
        tool_message(&models, 2),
        format!("{refusal}[exit code: 127]")
    );
    assert_eq!(
        tool_message(&models, 4),
        "asset.ls: denied: policy refused\n[exit code: 126]"
    );
    assert_eq!(
        tool_message(&models, 5),
        "chat-asset:2 — file.txt (text/plain, 3 B)\n[exit code: 0]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_number_leads_to_asset_ls_then_sending_only_the_named_file() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(listing(&["asset.send", "asset.ls"])),
            plain_response(proposal("asset.ls")),
            plain_response(success()),
            plain_response(proposal("asset.send")),
            queued_response(1),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("asset send chat-asset:99"),
        script_call("asset ls"),
        script_call("asset send chat-asset:1"),
        answer("Sent."),
    ]);
    let (runner, downloads) = with_downloads(broker, &models);
    let mut inbound = message("Send the map");
    inbound.assets = vec![
        pending("map.png", "image/png", 8),
        pending("notes.txt", "text/plain", 3),
    ];
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route(model_config()),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        tool_message(&models, 1),
        "asset: denied: the gateway refused this call before it reached the broker: chat-asset:99: the conversation has no attachment with that number. `asset ls` lists this chat's files\n[exit code: 126]"
    );
    assert!(tool_message(&models, 2).contains("chat-asset:1 — map.png (image/png, 8 B)"));
    let mut runs = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { assets, .. } = request.request {
            runs.push(assets.into_iter().map(|row| row.id).collect::<Vec<_>>());
        }
    }
    assert_eq!(runs, [vec![], vec![1]]);
    assert_eq!(downloads.0.load(Ordering::SeqCst), 1);
    assert_eq!(driver.image_bytes(), [vec![8]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_has_no_files_to_list() {
    use crate::children::{
        Children,
        tests::{Fixture, claim, direct, task},
    };
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![listing(&["asset.ls"]), proposal("asset.ls"), success()],
    )
    .await;
    let models = ModelScript::new([script_call("asset ls"), answer("Done.")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let fixture = Fixture::new(false, vec![], 1).await;
    let tree = fixture.tree(Duration::from_secs(30));
    let parent = fixture.register(
        &claim("writer", ChatTransportKind::Local, direct("second"), None),
        &tree,
    );
    let children = Children::new(Arc::clone(&fixture.live), &runner);
    children
        .run(fixture.call(&parent), "local-qwen", task("List files"))
        .await
        .unwrap();
    assert_eq!(tool_message(&models, 1), "no files here\n[exit code: 0]");
}

fn two_pictures() -> asset::SessionAssets {
    let access = AssetAccess::persistent(
        private_conversation_key("dev", "second", SUBJECT),
        1,
        Arc::new(asset::AssetFence::new()),
    );
    let store = Arc::new(asset_store());
    store.assets_for_access(
        &access,
        vec![
            pending("one.png", "image/png", 8),
            pending("two.png", "image/png", 8),
        ],
        Instant::now(),
    );
    asset::SessionAssets::new(
        store,
        access,
        Some(Arc::new(Downloads::default())),
        tokio::runtime::Handle::current(),
        asset::NativeInputs::ALL,
    )
}

fn picture_script(live: bool) -> (Vec<ResponseEnvelope>, Vec<AssistantTurn>) {
    use dekopon_broker_protocol::{BrokerResponse, ProtocolVersion};
    let leg = || {
        ResponseEnvelope::chat_capabilities(
            vec![
                capability("asset.ls"),
                capability("gateway-control.agent.message"),
            ],
            vec!["asset".into()],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        )
    };
    let mut responses = vec![leg()];
    let mut turns = vec![];
    if live {
        responses.push(leg());
        turns.push(script_call("echo ready"));
    }
    responses.extend([
        proposal("asset.ls"),
        success(),
        leg(),
        ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::WouldPass { passes: vec![true] },
        },
        leg(),
    ]);
    turns.extend([
        script_call("asset ls"),
        script_call("asset stat chat-asset:1"),
        fetch_asset_call(2),
        answer("Checked."),
        fetch_asset_call(2),
        answer("Again."),
    ]);
    (responses, turns)
}

#[tokio::test(flavor = "multi_thread")]
async fn helpers_see_only_the_picture_shared_at_spawn_or_by_message_and_can_refetch_it() {
    use crate::children::{
        Children,
        tests::{Fixture, claim, direct},
    };
    use crate::control::tests::Subagents;

    for (live, images) in [(false, true), (true, true), (false, false)] {
        let directory = temporary();
        let (responses, turns) = picture_script(live);
        let models = InterruptibleModel::new(turns);
        let (broker, _) = stub_broker(directory.path(), responses).await;
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let mut fixture = Fixture::new(false, vec![], 1).await;
        let durable = durable_store(directory.path());
        let restored = || {
            Arc::new(crate::calls::LiveCalls::new(
                crate::children::Histories::restore(
                    Arc::clone(&durable),
                    std::time::SystemTime::now(),
                )
                .unwrap(),
            ))
        };
        if live {
            fixture.live = restored();
        }
        fixture.children = Arc::new(Children::new(Arc::clone(&fixture.live), &runner));
        fixture.memory = crate::config::MemoryPolicy::Persistent(window());
        if images {
            Arc::get_mut(&mut fixture.routes)
                .unwrap()
                .mount_for_test("local-qwen".into(), Arc::new(image_model()));
        }
        fixture.assets = Some(Arc::new(two_pictures()));
        let tree = fixture.tree(Duration::from_secs(30));
        let who = claim("writer", ChatTransportKind::Local, direct("second"), None);
        let parent = fixture.register(&who, &tree);
        let server = Subagents::serve(&fixture).await;
        let bad = br#"{"task":"Look","input":"","assets":["chat-asset:2","chat-asset:99"]}"#;
        let (status, line) = server
            .post(parent.scope.clone(), "local-qwen", bad, bad)
            .await;
        assert_eq!(status, 400, "{line}");
        assert!(line.contains("chat-asset:99"), "{line}");
        assert_eq!(models.requests(), 0);
        let body: &[u8] = if live {
            br#"{"task":"Look","input":""}"#
        } else {
            br#"{"task":"Look","input":"","assets":["chat-asset:2"]}"#
        };
        let spawn = async {
            let (status, line) = server
                .post(parent.scope.clone(), "local-qwen", body, body)
                .await;
            assert_eq!(status, 200, "live={live} images={images}: {line}");
        };
        let send = async {
            models.wait_until_entered().await;
            if live {
                let id = fixture.call_id(&parent.scope);
                let (status, line) = server
                    .message(
                        &parent.scope,
                        &id,
                        json!({"text":"Now look","assets":["chat-asset:2"]}),
                    )
                    .await;
                assert_eq!(status, 200, "{line}");
            }
            models.release();
        };
        tokio::join!(spawn, send);
        let id = fixture.call_id(&parent.scope);
        let server = if live {
            drop(server);
            fixture.live = restored();
            fixture.children = Arc::new(Children::new(Arc::clone(&fixture.live), &runner));
            Subagents::serve(&fixture).await
        } else {
            server
        };
        let next = fixture.register(&who, &tree);
        let (status, line) = server
            .message(&next.scope, &id, json!({"text":"Check again"}))
            .await;
        assert_eq!(status, 200, "{line}");
        check_shared_picture(&models, live, images);
    }
}

fn check_shared_picture(models: &InterruptibleModel, live: bool, images: bool) {
    use dekopon_model::model::ContentPart;
    let start = usize::from(live);
    let contains = |i, needle: &str| {
        models
            .prompt(i)
            .iter()
            .any(|(_, text)| text.contains(needle))
    };
    assert!(
        contains(start, "shared with you: chat-asset:2"),
        "{:?}",
        models.prompt(start)
    );
    let tool = |i| {
        models
            .prompt(i)
            .into_iter()
            .rev()
            .find(|(role, _)| role == "tool")
            .unwrap()
            .1
    };
    if live {
        assert!(contains(0, "You can't see this chat's files"));
    }
    let listed = tool(start + 1);
    assert!(
        listed.contains("chat-asset:2 — two.png") && !listed.contains("chat-asset:1"),
        "{listed}"
    );
    assert!(
        tool(start + 2).contains("chat-asset:1: the conversation has no attachment"),
        "{}",
        tool(start + 2)
    );
    let pictures = |i: usize| {
        models.prompts.lock()[i]
            .iter()
            .filter_map(ModelMessage::parts)
            .flatten()
            .filter_map(|part| match part {
                ContentPart::Image { data, .. } => Some((data.id(), data.read().unwrap())),
                ContentPart::Text(_) | ContentPart::File { .. } | ContentPart::Audio { .. } => None,
            })
            .collect::<Vec<_>>()
    };
    assert!(pictures(start + 4).is_empty());
    for i in [start + 3, start + 5] {
        if images {
            assert_eq!(
                pictures(i),
                [(2, b"\x89PNG\r\n\x1a\n".to_vec())],
                "{:?}",
                models.prompt(i)
            );
            assert!(contains(start + 4, "call fetch_chat_asset to see it again"));
        } else {
            assert!(pictures(i).is_empty());
            assert!(
                tool(i).contains("this agent's model cannot be shown images"),
                "{}",
                tool(i)
            );
        }
    }
}
