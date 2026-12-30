use super::*;
use crate::progress::{SignInputs, WaitingSign};
use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
use dekopon_test_support::BrokerFixture;

async fn check_reload(
    mut spec: Value,
    [active, quiet]: [&str; 2],
    http: &HttpMock,
    mut send: impl AsyncFnMut(u32, &str),
) -> (String, String) {
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    spec["name"] = json!("dev");
    config["transports"] = json!([spec]);
    let service = match config["transports"][0]["kind"].as_str().unwrap() {
        "discordGateway" => "discord",
        "telegramLongPoll" => "telegram",
        "whatsappCloudApi" => "whatsapp",
        _ => unreachable!(),
    };
    let parent = format!("/{service}/dev/dm");
    let mut route = config["routes"]["/fauxlack/dev/dm"].clone();
    route["id"] = json!(active);
    let mut other = route.clone();
    other["id"] = json!(quiet);
    other["indicators"] = json!({"reaction":{"working":"off"}});
    config["routes"] =
        json!({(format!("{parent}/active")):route,(format!("{parent}/quiet")):other});
    let path = write_config(root.path(), &config);
    let (candidate, mut prepared) = crate::boot_candidate(&path).await.unwrap();
    let mut transport = prepared.transports.pop().unwrap();
    transport.connect().await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        (0..2).map(|_| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let mut typing = None;
    for (id, chat, change, expected) in [
        (1, active, None, 1),
        (2, active, Some("on"), 3),
        (3, quiet, None, 1),
        (4, active, Some("off"), 1),
    ] {
        if let Some(mode) = change {
            config["routes"][&parent]["indicators"] = json!({"reaction":{"working":mode}});
            write_config(root.path(), &config);
            let before = gateway.digest_for_test();
            reconcile_to_observe(&mut gateway, &mut broker).await;
            assert_ne!(before, gateway.digest_for_test());
        }
        send(id, chat).await;
        let message = next_message(transport.as_mut()).await;
        assert_eq!(message.conversation.id, chat);
        let route = gateway.route_for_test(&message).expect("serving route");
        let before = http.calls.lock().len();
        if let Some(inputs) = SignInputs::of(&route, &message) {
            let (sign, shown) = WaitingSign::raise(Box::new(inputs));
            tokio::join!(shown.show(transport.driver()), sign.clear());
        }
        let calls = http.calls.lock();
        let effects = &calls[before..];
        assert_eq!(effects.len(), expected, "message {id}: {effects:?}");
        if id == 1 {
            typing = Some(effects[0].clone());
        }
    }
    typing.expect("typing on the enabled route")
}

#[tokio::test]
async fn discord_typing_continues_across_reaction_reloads() {
    let socket = spawn_discord_socket_mock(Vec::new(), None);
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    let (path, _) = check_reload(
        json!({"kind":"discordGateway", "botTokenEnv":"CARGO_PKG_VERSION", "endpoint":http.base}),
        [DISCORD_CHANNEL, "222222222222222223"],
        &http,
        async |id, chat| {
            let event = discord_message(&id.to_string(), chat, None, chat, false, "hello");
            socket
                .push
                .send(discord_dispatch(u64::from(id) + 1, "MESSAGE_CREATE", event))
                .unwrap();
        },
    )
    .await;
    assert_eq!(path, format!("/api/v10/channels/{DISCORD_CHANNEL}/typing"));
}

#[tokio::test]
async fn telegram_typing_continues_across_reaction_reloads() {
    let update = Arc::new(Mutex::new(Value::Null));
    let pending = Arc::clone(&update);
    let http = spawn_http_mock(move |path, _| {
        if path.contains("getUpdates") {
            return json!({"ok":true, "result":[pending.lock().take()]});
        }
        json!({"ok":true, "result":{"username":"example_bot"}})
    });
    let (path, body) = check_reload(
        json!({"kind":"telegramLongPoll", "botTokenEnv":"CARGO_PKG_VERSION", "endpoint":http.base}),
        ["42", "43"],
        &http,
        async |id, chat| {
            let message = telegram_chat_message(
                chat.parse().unwrap(),
                "private",
                chat.parse().unwrap(),
                false,
                i64::from(id),
                "hello",
            );
            *update.lock() = json!({"update_id":id, "message":message});
        },
    )
    .await;
    assert!(path.ends_with("/sendChatAction"));
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({"chat_id":42, "action":"typing"})
    );
}

#[tokio::test]
async fn whatsapp_typing_continues_across_reaction_reloads() {
    use crate::transport::whatsapp::tests_media::message_webhook;

    let http = spawn_http_mock(|_, _| json!({"success":true}));
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let client = reqwest::Client::new();
    let (path, body) = check_reload(
        json!({"kind":"whatsappCloudApi", "appSecretEnv":"CARGO_PKG_NAME",
            "verifyTokenEnv":"CARGO_PKG_VERSION", "accessTokenEnv":"CARGO_PKG_VERSION",
            "bind":address, "callbackPath":"/wa", "wabaId":"123", "phoneNumberId":"456",
            "graphApiVersion":"v25.0", "graphEndpoint":http.base}),
        ["15550000001", "15550000002"],
        &http,
        async |id, chat| {
            let mut webhook = message_webhook("text", json!({"body":"hello"}));
            let value = &mut webhook["entry"][0]["changes"][0]["value"];
            value["contacts"][0]["wa_id"] = json!(chat);
            value["messages"][0]["from"] = json!(chat);
            value["messages"][0]["id"] = json!(format!("wamid.{id}"));
            let response = post_signed(
                &client,
                format!("http://{address}/wa"),
                env!("CARGO_PKG_NAME").as_bytes(),
                serde_json::to_vec(&webhook).unwrap(),
                &[],
            )
            .await;
            assert_eq!(response.status(), reqwest::StatusCode::OK);
        },
    )
    .await;
    assert_eq!(path, "/v25.0/456/messages");
    let payload: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["message_id"], "wamid.1");
    assert_eq!(payload["typing_indicator"]["type"], "text");
}
