use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn an_authorized_message_reaches_its_agent_and_answers_in_chat() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Everything looks fine.")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("how are things?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec!["Everything looks fine.".to_owned()]);
    assert_eq!(models.requests(), 1);

    let request = observed.recv().await.expect("stub broker saw one request");
    let BrokerRequest::Capabilities {
        attestation: Some(claim),
        ..
    } = request.request
    else {
        panic!("a session must open a chat-scoped attested leg: {request:?}");
    };
    assert_eq!(claim.subjects.name().canonical(), SUBJECT);
    assert_eq!(claim.agent.as_str(), "reviewer");
    assert_eq!(claim.scope.expect("chat scope").transport.as_str(), "dev");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_attachment_reaches_the_reply_without_entering_the_transcript() {
    const PICTURE: &[u8] = b"\x89PNG\r\n\x1a\nkitty pixels";
    let directory = temporary();
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(asset_ls::listing(&["cli-probe.upper", "asset.send"])),
            plain_response(upper_proposal("kitty")),
            asset_response(PICTURE, "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(1),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("probe upper --text kitty"),
        script_call("probe upper --text send"),
        answer("Here is your kitty."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = route(model_config());

    run_session(
        runner,
        route,
        message("draw me a kitty cat"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["Here is your kitty."]);
    assert_eq!(driver.image_bytes(), [vec![20]]);
    let tool = tool_message(&models, 1);
    assert!(tool.contains("chat-asset:1"), "{tool}");
    assert!(tool.contains("stored bytes"), "{tool}");
    for request in 0..models.requests() {
        let prompt = models.prompt(request);
        assert!(
            prompt
                .iter()
                .all(|(_, content)| !content.contains(&STANDARD.encode(PICTURE))),
            "attachment bytes reached the model in request {request}: {prompt:?}"
        );
    }
    assert!(
        tool.lines().any(|line| line
            == "[gateway: chat-asset:1 (image/png, 20 stored bytes) is ready, not in your reply yet; `asset send chat-asset:1` adds it]"),
        "the asset note is its own stdout line: {tool}"
    );

    let directory = temporary();
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(asset_ls::listing(&["cli-probe.upper", "asset.ls"])),
            plain_response(upper_proposal("clip")),
            asset_response(b"mp4\0frames", "video/mp4"),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("probe upper --text clip"), answer("Attached.")]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        self::runner(broker, Arc::clone(&models), 4),
        self::route(model_config()),
        message("make a clip"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Attached."]);
    assert_eq!(driver.image_bytes(), [Vec::<usize>::new()]);
    assert!(
        tool_message(&models, 1)
            .contains("(video/mp4, 10 stored bytes) is ready, not in your reply yet]")
    );
}
