use super::*;

#[tokio::test]
async fn a_journal_less_session_offers_no_memory_tools() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = ModelScript::new([answer("still works")]);
    let runner = runner(broker, Arc::clone(&model), 4);
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route,
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["still works"]);
    let tools = model.tool_names(0);
    for name in ["read_memory_record", "set_memory_pin", "clear_memory_pin"] {
        assert!(
            !tools.iter().any(|tool| tool == name),
            "{name} must not be offered"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_a_first_journaled_turn_keeps_its_downloaded_upload() {
    struct Upload;
    impl AssetFetcher for Upload {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            Box::pin(async { Ok(b"\x89PNG\r\n\x1a\nupload".to_vec()) })
        }
    }
    let directory = temporary();
    let journal_dir = temporary();
    let asset_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("cancelled answer");
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal_dir.path());
    let store = Arc::new(asset_store().with_storage(asset_dir.path()).unwrap());
    store
        .attach_journal(runner.journal.as_ref().unwrap())
        .unwrap();
    Arc::get_mut(&mut runner).unwrap().assets = Arc::clone(&store);
    let route = persistent_route(model_config(), window());
    let mut inbound = message("cancel this upload");
    inbound.assets = vec![pending("cancelled.png", "image/png", 14)];
    let key = private_conversation_key("dev", &inbound.conversation.key(), SUBJECT);
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;
    let seed = begin_owned(
        &runner.conversations,
        &key,
        &granted(&["cli-probe.upper"]),
        Instant::now(),
    );
    assert!(!seed.created);
    let access = seed.assets.clone();
    drop(seed.lease);
    let assets = SessionAssets::new(
        Arc::clone(&store),
        access,
        Some(Arc::new(Upload)),
        tokio::runtime::Handle::current(),
        asset::NativeInputs::ALL,
    );
    tokio::task::spawn_blocking(move || assets.fetch(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fs::read_dir(asset_dir.path().join("blobs"))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    model.release();
    session.await.unwrap();
    assert_eq!(
        fs::read_dir(asset_dir.path().join("blobs"))
            .unwrap()
            .count(),
        1
    );
    let index: serde_json::Value =
        serde_json::from_slice(&fs::read(asset_dir.path().join("index.json")).unwrap()).unwrap();
    assert_eq!(index["bindings"].as_array().unwrap().len(), 1);
    assert_eq!(
        runner
            .journal
            .as_ref()
            .unwrap()
            .recall(
                &key.journal_stem(),
                &crate::memory::journal::records::Audience::Grant(
                    crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper"])),
                ),
                window(),
                SystemTime::now()
            )
            .unwrap()
            .assets
            .len(),
        1
    );
}

#[tokio::test]
async fn append_failure_preserves_the_delivered_reply_without_a_journal_record() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = ModelScript::new([answer("delivered")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal_dir.path());
    let route = persistent_route(model_config(), window());
    let inbound = message("question");
    let stem = ConversationKey::of(
        &route.agent,
        &route.transport,
        &inbound.conversation,
        Some(inbound.subject.name()),
    )
    .journal_stem();
    fs::write(
        journal_dir.path().join(route.agent.as_str()),
        b"not a directory",
    )
    .expect("block append directory");
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["delivered"]);
    assert_eq!(model.requests(), 1);
    assert!(!journal_dir.path().join(format!("{stem}.jsonl")).exists());
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_journal_append_failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("error.type"), Some("io"));
}

#[tokio::test(flavor = "multi_thread")]
async fn post_commit_maintenance_failure_does_not_report_an_append_failure() {
    use tracing::instrument::WithSubscriber as _;
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let asset_dir = temporary();
    let model = BlockedModel::new("delivered");
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal_dir.path());
    let store = Arc::new(asset_store().with_storage(asset_dir.path()).unwrap());
    store
        .attach_journal(runner.journal.as_ref().unwrap())
        .unwrap();
    Arc::get_mut(&mut runner).unwrap().assets = Arc::clone(&store);
    let route = persistent_route(model_config(), window());
    let mut inbound = message("question");
    inbound.assets = vec![pending("upload.png", "image/png", 3)];
    let key = private_conversation_key("dev", &inbound.conversation.key(), SUBJECT);
    let stem = key.journal_stem();
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    model.wait_until_entered().await;
    let seed = begin_owned(
        &runner.conversations,
        &key,
        &granted(&["cli-probe.upper"]),
        Instant::now(),
    );
    drop(store.admit(&seed.assets, 1, b"aaa").unwrap());
    drop(seed.lease);
    fs::create_dir(asset_dir.path().join("index.pending")).unwrap();
    model.release();
    session.await.unwrap();
    assert_eq!(driver.replies(), ["delivered"]);
    assert!(journal_dir.path().join(format!("{stem}.jsonl")).is_file());
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_journal_append_failed")]
            )
            .is_empty()
    );
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_asset_reclaim_failed")],
    );
    assert!(!failed.is_empty());
    assert_eq!(failed[0].field("error.type"), Some("io"));
    assert_eq!(
        failed[0].field("error"),
        Some("could not read or write the conversation journal (invalid data)")
    );
}
