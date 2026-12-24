use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_native_stop_wins_the_race_and_suppresses_the_answer_and_journals_the_stop() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("stale answer");
    let driver = Arc::new(RecordingDriver::default().with_status());
    let journal = temporary();
    let runner = journaled_runner(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        journal.path(),
    );
    let mut inbound = message("stop this");
    inbound.liveness = Some(LivenessTarget::Slack {
        channel_id: "d0123abc".to_owned(),
        thread_ts: "1700000000.000001".to_owned(),
        message_ts: "1700000000.000001".to_owned(),
        initiator_user_id: "u9xyz".to_owned(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    let route = persistent_route(model_config(), window());
    let session_runner = Arc::clone(&runner);
    let session = tokio::spawn(run_session(
        session_runner,
        route.clone(),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    let status = driver
        .status_object()
        .expect("the driver publishes native status");
    status.wait_for_calls(1).await;
    model.wait_until_entered().await;

    assert_eq!(
        runner
            .gate
            .cancel(&cancel("drn:tel:number::999", CancelVia::Button))
            .running,
        CancelOutcome::OtherSubject,
        "another chat user cannot stop the initiator's work"
    );
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    // A second cancel attempt while the first is still draining must be a no-op, or the policy
    // would write the stopped reply twice.
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::StopReply))
            .running,
        CancelOutcome::AlreadyCancelled
    );
    model.release();
    session.await.expect("the cancelled session exits");
    status.wait_for_calls(2).await;

    let events = driver.rendered();
    assert!(events.contains(&"status:working".to_owned()), "{events:?}");
    assert!(events.contains(&"status:idle".to_owned()), "{events:?}");
    assert_eq!(
        events
            .iter()
            .filter(|event| *event == &format!("reply:{}", crate::session::STOPPED_REPLY))
            .count(),
        1,
        "exactly one terminal writer answers a cancel: {events:?}"
    );
    assert!(!events.iter().any(|event| event.contains("stale answer")));
    assert_eq!(runner.conversations.tracked(), 1);
    assert_eq!(capability_listings(&mut observed), 1);
    let saved = only_saved_turn(journal.path(), &route);
    assert!(saved.contains("stop this"), "{saved}");
    assert!(saved.contains(crate::session::STOPPED_REPLY), "{saved}");
    assert!(
        !saved.contains("stale answer"),
        "a stopped turn keeps its stop notice, never the stale answer: {saved}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_gateway_session_wakes_its_running_shell_sleep() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let model = ModelScript::new([script_call("sleep 300")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&model), 4);
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        message("sleep"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(model.requests(), 1, "the model started the script");
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    tokio::time::timeout(Duration::from_secs(2), running)
        .await
        .expect("the gateway script stops promptly")
        .expect("session task finishes");
    assert!(
        driver
            .rendered()
            .contains(&format!("reply:{}", crate::session::STOPPED_REPLY))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_a_session_ends_its_wait_for_a_file_the_agent_opened() {
    struct Endless(tokio::sync::Notify);
    impl AssetFetcher for Endless {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            self.0.notify_one();
            Box::pin(std::future::pending())
        }
    }
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let endless = Arc::new(Endless(tokio::sync::Notify::new()));
    let mut runner = runner(broker, ModelScript::new([fetch_asset_call(1)]), 4);
    Arc::get_mut(&mut runner)
        .unwrap()
        .asset_fetchers
        .insert("dev".into(), Arc::clone(&endless) as Arc<dyn AssetFetcher>);
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let mut inbound = message("Look at this");
    inbound.assets = vec![pending("photo.png", "image/png", 8)];
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model),
        inbound,
        Arc::new(RecordingDriver::default()),
    ));
    endless.0.notified().await;
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the stop ends the download")
        .expect("session task finishes");
}

#[tokio::test(flavor = "multi_thread")]
async fn aborting_the_async_session_cancels_later_blocking_tool_work() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            ResponseEnvelope::error(
                "unexpected-invocation",
                "tool work should have been cancelled",
            ),
        ],
    )
    .await;
    let model = BlockedModel::with_turn(AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "late-tool".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "bash".to_owned(),
                arguments: json!({ "command": "probe upper --text late"}).to_string(),
            },
        }],
        None,
    ));
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        ),
        route(model_config()),
        message("cancel during shutdown"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;
    let first = observed
        .recv()
        .await
        .expect("authorization request was sent");
    assert!(matches!(
        first.request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));

    session.abort();
    assert!(
        session
            .await
            .expect_err("session task is aborted")
            .is_cancelled(),
        "the async owner is gone"
    );
    model.release();

    assert!(
        tokio::time::timeout(Duration::from_millis(300), observed.recv())
            .await
            .is_err(),
        "the cancellation guard prevents the model's late tool call reaching the broker"
    );
    let replies = driver.replies();
    assert!(replies.is_empty(), "an aborted owner delivered {replies:?}");
}
