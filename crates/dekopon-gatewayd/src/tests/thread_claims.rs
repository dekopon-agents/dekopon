use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_freshly_authorized_agent_message_claims_its_exact_sender_thread() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Claimed.")]);
    let driver = Arc::new(RecordingDriver::default());
    let ownership = Arc::new(RecordingThreadOwnership::default());
    let mut runner = runner(broker, Arc::clone(&models), 4);
    Arc::get_mut(&mut runner)
        .expect("fixture owns its runner")
        .thread_ownership
        .insert(
            "scientist-slack".to_owned(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
    let message = owned_slack_message("<@u0botbot> help", false);
    let expected = message
        .thread_continuation
        .as_ref()
        .expect("Agent claim")
        .claim
        .clone();

    run_session(
        runner,
        route(model_config()),
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(*ownership.claimed.lock(), [expected]);
    assert!(ownership.revoked.lock().is_empty());
    assert_eq!(driver.replies(), ["Claimed."]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_sender_loses_owned_thread_continuation() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), listings(1, &[])).await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());
    let ownership = Arc::new(RecordingThreadOwnership::default());
    let mut runner = runner(broker, Arc::clone(&models), 4);
    Arc::get_mut(&mut runner)
        .expect("fixture owns its runner")
        .thread_ownership
        .insert(
            "scientist-slack".to_owned(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
    let message = owned_slack_message("anything else?", true);
    let expected = message
        .thread_continuation
        .as_ref()
        .expect("Agent continuation")
        .claim
        .clone();

    run_session(
        runner,
        route(model_config()),
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert!(ownership.claimed.lock().is_empty());
    assert_eq!(*ownership.revoked.lock(), [expected]);
    assert_eq!(driver.replies(), [UNAUTHORIZED_REPLY]);
    assert_eq!(models.requests(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owned_unaddressed_thread_message_may_end_without_any_slack_post() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            memory_surface_response(),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Succeeded, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ],
    )
    .await;
    let models = InterruptibleModel::new([decline_reply()]);
    let driver = Arc::new(RecordingDriver::default().with_status());
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 4);
    let route = persistent_route(model_config(), window());
    let mut message = owned_slack_message("OK, thanks", true);
    message.liveness = Some(LivenessTarget::Slack {
        channel_id: "c0123abc".to_owned(),
        thread_ts: "1700000000.000001".to_owned(),
        message_ts: "1700000000.000002".to_owned(),
        initiator_user_id: "u9xyz".to_owned(),
        conversation_id: message.conversation.key(),
    });
    let key = ConversationKey::of(&route.agent, &route.transport, &message.conversation, None);

    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route,
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(
        Duration::from_secs(10),
        driver
            .status_object()
            .expect("the driver publishes native status")
            .wait_for_calls(1),
    )
    .await
    .expect("Working status arrives before model release");
    models.release();
    session.await.expect("decline session completes");

    assert!(
        driver.replies().is_empty(),
        "declining must not call chat.postMessage"
    );
    tokio::time::timeout(
        Duration::from_secs(10),
        driver
            .status_object()
            .expect("the driver publishes native status")
            .wait_for_calls(2),
    )
    .await
    .expect("status returns to idle after decline");
    assert_eq!(
        driver.rendered().last().map(String::as_str),
        Some("status:idle"),
        "declining must return the native status to its inactive state"
    );
    assert_eq!(models.requests(), 1);
    assert!(
        models
            .tool_names(0)
            .iter()
            .any(|name| name == DECLINE_REPLY_TOOL_NAME)
    );
    assert!(
        models
            .prompt(0)
            .iter()
            .any(|(role, text)| role == "system" && text.contains("decline_chat_reply"))
    );
    let remembered = begin_owned(
        &runner.conversations,
        &key,
        &granted(&["memory.chat.recent", "memory.chat.search"]),
        Instant::now(),
    );
    assert_eq!(remembered.history().turns().len(), 1);
    assert_eq!(
        remembered.history().turns()[0].user(),
        "[gateway: unmapped participant]\nOK, thanks"
    );
    assert_eq!(remembered.history().turns()[0].answer(), None);
    assert!(matches!(
        observed
            .recv()
            .await
            .expect("authorization request")
            .request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    assert!(
        observed.try_recv().is_err(),
        "no Slack acceptance means no durable-memory record request"
    );
}
