use super::*;

fn generate_image(prompt: &str) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "image-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "generate_image".to_owned(),
                arguments: json!({"prompt": prompt}).to_string(),
            },
        }],
        None,
    )
}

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
    let directory = temporary();
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(upper_proposal("kitty")),
            asset_response(b"\x89PNG\r\n\x1a\nkitty pixels", "image/png"),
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
    assert!(
        !tool.contains(&STANDARD.encode(b"kitty pixels")),
        "attachment bytes reached the model: {tool}"
    );
    assert!(
        tool.lines().any(|line| line
            == "[gateway: chat-asset:1 (image/png, 20 stored bytes) attached, not sent]"),
        "the asset note is its own stdout line: {tool}"
    );

    let directory = temporary();
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(probe_listing()),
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
    assert!(tool_message(&models, 1).contains("(video/mp4, 10 stored bytes) attached, not sent"));
}

fn longest_base64_run(text: &str) -> usize {
    let mut longest = 0_usize;
    let mut run = 0_usize;
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/' || byte == b'=' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    longest
}

#[tokio::test(flavor = "multi_thread")]
async fn no_model_message_in_a_session_carries_an_attachment_blob() {
    let directory = temporary();
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.extend(std::iter::repeat_n(b'Z', 64 * 1024));
    let (broker, _observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(upper_proposal("kitty")),
            asset_response(&png, "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(1),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("probe upper --text kitty"),
        script_call("probe upper --text send"),
        answer("Posted."),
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

    assert_eq!(driver.image_bytes(), [vec![png.len()]]);
    for request in 0..models.requests() {
        let transcript = models
            .prompt(request)
            .into_iter()
            .map(|(role, content)| format!("{role}:{content}"))
            .collect::<Vec<_>>()
            .join("\n");
        let longest = longest_base64_run(&transcript);
        assert!(
            longest <= 1024,
            "request {request} carried a {longest}-character base64 run"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_call_to_generate_image_is_now_an_unknown_tool() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([generate_image("a cheerful watercolor kitten")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("draw me a kitty cat"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), [FAILURE_REPLY]);
    assert_eq!(driver.image_bytes(), [Vec::<usize>::new()]);
    assert!(
        models
            .tool_names(0)
            .iter()
            .all(|name| name != "generate_image"),
        "no session offers the removed tool: {:?}",
        models.tool_names(0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_delivers_the_model_answer() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Done.")]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, models, 1),
        route(model_config()),
        message("do it"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["Done."]);
}
