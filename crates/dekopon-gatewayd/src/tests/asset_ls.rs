use super::*;
use dekopon_broker_protocol::{ChatTransportKind, CommandRunOutcome};

fn listing(grants: &[&str]) -> ResponseEnvelope {
    ResponseEnvelope::capabilities(
        grants.iter().map(|id| capability(id)).collect(),
        vec!["asset".into(), "probe".into()],
        BTreeMap::new(),
    )
}

fn proposal(id: &str) -> ResponseEnvelope {
    ResponseEnvelope::command_run(CommandRunOutcome::Proposed {
        capability: id.parse().unwrap(),
        input: json!({}),
        secret_use: None,
    })
}

fn success() -> ResponseEnvelope {
    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![])
}

#[derive(Default)]
struct Downloads(AtomicUsize);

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
        "asset: denied: the gateway refused this call before it reached the broker: the conversation has no attachment with that number\n[exit code: 126]"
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
        "asset: denied: the gateway refused this call before it reached the broker: the conversation has no attachment with that number. `asset ls` lists this chat's files\n[exit code: 126]"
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
        None,
    );
    let children = Children::new(
        Arc::clone(&fixture.live),
        runner.broker.clone(),
        Arc::clone(&runner.models),
        Arc::clone(&runner.metering),
        Arc::clone(&runner.thread_owner),
        runner.shell_threads.clone(),
    );
    children
        .run(fixture.call(&parent), "local-qwen", task("List files"))
        .await
        .unwrap();
    assert_eq!(tool_message(&models, 1), "no files here\n[exit code: 0]");
}
