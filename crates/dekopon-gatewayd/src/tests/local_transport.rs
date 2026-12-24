use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn the_local_transport_takes_its_conversation_from_the_caller() {
    let directory = temporary();
    let socket_path = directory.path().join("dev.sock");
    let mut transport = crate::transport::local::LocalTransport::new(
        "dev".to_owned(),
        socket_path.clone(),
        [subject()].into(),
        LivenessSettings::default(),
    );
    transport
        .connect()
        .await
        .expect("the development transport binds");

    use tokio::io::AsyncWriteExt as _;
    let mut client = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("a local caller connects");
    for request in [
        json!({"subject": SUBJECT, "text": "first"}),
        json!({"subject": SUBJECT, "text": "second"}),
        json!({"subject": SUBJECT, "conversation": {"kind": "directMessage", "id": "session-7"}, "text": "over here"}),
    ] {
        client
            .write_all(format!("{request}\n").as_bytes())
            .await
            .expect("the request is written");
    }

    let first = next_message(&mut transport).await;
    let second = next_message(&mut transport).await;
    let named = next_message(&mut transport).await;

    assert_eq!(first.text, "first");
    assert_eq!(first.conversation.key(), "dev");
    assert_eq!(
        first.conversation.key(),
        second.conversation.key(),
        "two requests on one connection continue one conversation"
    );
    assert_eq!(
        second.text, "second",
        "two requests on one connection are still two messages"
    );
    let first_id = first.message_id.to_string();
    let parts = first_id.split('-').collect::<Vec<_>>();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0].len(), 32, "a 128-bit boot nonce prefixes every ID");
    assert!(
        parts[0]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    assert_eq!(named.conversation.key(), "session-7");

    let reply = tokio::spawn({
        let driver = transport.driver();
        let target = first.reply.clone();
        async move {
            driver
                .reply(&target, OutboundReply::text("accepted locally"))
                .await
        }
    });
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    let mut client = BufReader::new(client);
    let mut line = String::new();
    client
        .read_line(&mut line)
        .await
        .expect("the flushed reply reaches the local caller");
    let text_response = serde_json::from_str::<Value>(&line).expect("local reply is JSON");
    assert_eq!(text_response["reply"], "accepted locally");
    assert!(
        text_response.get("images").is_none(),
        "text-only local replies omit the images field"
    );
    reply
        .await
        .expect("reply task completes")
        .expect("local write and flush are accepted");

    let image_reply = tokio::spawn({
        let driver = transport.driver();
        let target = second.reply.clone();
        async move {
            driver
                .reply(
                    &target,
                    OutboundReply::with_images(
                        "two local kitties",
                        vec![generated_image(), generated_video()],
                    ),
                )
                .await
        }
    });
    line.clear();
    client
        .read_line(&mut line)
        .await
        .expect("the generated image reaches the local caller");
    let response = serde_json::from_str::<Value>(&line).expect("image reply is JSON");
    assert_eq!(response["reply"], "two local kitties");
    assert_eq!(
        response["images"]
            .as_array()
            .expect("an images array")
            .len(),
        2,
        "every attachment reaches the local caller"
    );
    assert_eq!(response["images"][0]["filename"], "asset-1.png");
    assert_eq!(response["images"][1]["filename"], "asset-2.mp4");
    assert_eq!(response["images"][1]["mediaType"], "video/mp4");
    assert_eq!(
        STANDARD
            .decode(response["images"][1]["data"].as_str().unwrap())
            .unwrap(),
        b"mp4\0frames"
    );
    assert_eq!(response["images"][0]["mediaType"], "image/png");
    assert_eq!(
        STANDARD
            .decode(
                response["images"][0]["data"]
                    .as_str()
                    .expect("base64 image")
            )
            .expect("image data decodes"),
        generated_image().bytes().expect("read image")
    );
    image_reply
        .await
        .expect("image reply task completes")
        .expect("image write and flush are accepted");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opted_in_script_note_uses_the_local_progress_frame() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let directory = temporary();
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![
                    capability("gateway-actions.progress"),
                    capability("probe.upper"),
                ],
                vec!["chat-progress".into(), "probe".into()],
                BTreeMap::new(),
            ),
            ResponseEnvelope::command_run(
                serde_json::from_value(json!({
                    "outcome": "proposed", "capability": "gateway-actions.progress",
                    "input": {"text": "rendering the image", "eta": 40},
                }))
                .unwrap(),
            ),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            upper_proposal("hi"),
        ],
        ResponseEnvelope::invocation(
            record_result(InvocationOutcome::Succeeded, None),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ),
    )
    .await;
    let models = ModelScript::new([
        script_call("chat-progress \"rendering the image\" --eta 40; probe upper --text hi"),
        answer("done"),
    ]);
    let runner = runner(broker, models, 4);
    let settings = LivenessSettings {
        mode: LivenessMode::Native,
        progress: ProgressSurface::Off,
        ..LivenessSettings::default()
    };
    let mut route = route(model_config());
    route.progress_detail = ProgressDetail::Off;
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            settings,
            ..ResolvedLiveness::default()
        }),
    );
    let socket_path = directory.path().join("notes.sock");
    let mut transport = crate::transport::local::LocalTransport::new(
        "dev".to_owned(),
        socket_path.clone(),
        [subject()].into(),
        settings,
    );
    transport.connect().await.unwrap();
    let mut client = tokio::net::UnixStream::connect(&socket_path).await.unwrap();
    client
        .write_all(
            format!(
                "{}\n",
                json!({"subject": SUBJECT, "text": "render an image"})
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let inbound = next_message(&mut transport).await;
    let session = tokio::spawn(run_session(runner, route, inbound, transport.driver()));
    tokio::time::timeout(Duration::from_secs(10), reached.notified())
        .await
        .unwrap();
    let mut lines = BufReader::new(client).lines();
    let frame = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines.next_line().await.unwrap().expect("a local frame");
            let frame: Value = serde_json::from_str(&line).unwrap();
            assert!(frame.get("note").is_none());
            if frame["progress"]["text"] == "rendering the image (~40 s)…" {
                break frame;
            }
        }
    })
    .await
    .unwrap();
    assert!(frame["progress"]["id"].is_string());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), session)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn files_larger_than_a_line_reach_the_gateway_whole_and_in_order() {
    let directory = temporary();
    let socket = directory.path().join("dev.sock");
    let mut transport = crate::transport::local::LocalTransport::new(
        "dev".to_owned(),
        socket.clone(),
        [subject()].into(),
        LivenessSettings::default(),
    );
    transport.connect().await.unwrap();
    let sent = [
        (
            "noise.bin",
            (0..300_001_u32).map(|n| (n % 251) as u8).collect(),
        ),
        ("empty.txt", Vec::new()),
        ("diff.txt", b"+ one line\n".to_vec()),
    ];
    for (name, bytes) in &sent {
        std::fs::write(directory.path().join(name), bytes).unwrap();
    }
    let args = crate::cli::ChatArgs {
        subject: Some(subject()),
        conversation: "review".to_owned(),
        files: sent
            .iter()
            .map(|(name, _)| directory.path().join(name))
            .collect(),
        out: None,
        json: false,
        listen: false,
        stop: false,
        pipe: false,
        socket: Some(socket),
        message: None,
    };
    let chat = tokio::spawn(async move { crate::chat::run(&args).await });
    let mut message = next_message(&mut transport).await;
    let arrived: Vec<_> = std::mem::take(&mut message.assets)
        .into_iter()
        .map(|asset| {
            let Some(crate::asset::AssetSourceRef::Local {
                arriving: Some(bytes),
            }) = asset.source
            else {
                panic!("{} arrived without its bytes", asset.name);
            };
            (asset.name, bytes.read().unwrap())
        })
        .collect();
    assert!(
        arrived
            .iter()
            .map(|(name, bytes)| (name.as_str(), bytes))
            .eq(sent.iter().map(|(name, bytes)| (*name, bytes)))
    );
    message
        .tracking
        .finished(crate::session::MessageOutcome::Answered);
    assert_eq!(chat.await.unwrap(), 0);
}
