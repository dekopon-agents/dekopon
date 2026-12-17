use super::*;
use crate::{
    session::ConfiguredModels,
    transport::whatsapp::tests_media::{
        MediaPeer, admitted, bytes_reply, message_webhook, metadata,
    },
};
use base64::engine::general_purpose::STANDARD;

const VOICE: &[u8] = include_bytes!("../../tests/fixtures/media/cat-meow-opus.ogg");
const M4A: &[u8] = include_bytes!("../../tests/fixtures/media/cat-meow.m4a");

fn audio_route(base: &str, models: &[(&str, Value)]) -> crate::routes::BoundRoute {
    let mut config = document(Path::new("/tmp"));
    config["models"] = models
        .iter()
        .map(|(name, modalities)| {
            json!({
                "kind": "openaiCompatible", "name": name, "model": name,
                "endpoint": format!("{base}/v1"), "stream": false, "timeoutMs": 60_000,
                "modalities": modalities
            })
        })
        .collect();
    config["routes"][0]["failover"] = models
        .iter()
        .map(|(name, _)| json!({ "model": name }))
        .collect();
    if models.len() > 1 {
        config["routes"][0]["failoverSticky"] = json!("conversation");
    }
    let mut route = super::failover::chain(config);
    route.transport = "wa".to_owned();
    route.memory = MemoryPolicy::Persistent(window());
    route.memory_knobs = Some(knobs(window()));
    route
}

fn model_server(turns: Vec<AssistantTurn>) -> (String, Arc<Mutex<Vec<Value>>>) {
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = Arc::clone(&requests);
    let turns = Mutex::new(VecDeque::from(turns));
    let base = serve_http(move |path, _, body| {
        assert_eq!(path, "/v1/chat/completions");
        observed.lock().push(serde_json::from_str(body).unwrap());
        let turn = turns.lock().pop_front().expect("a scripted model turn");
        super::failover::response(
            200,
            json!({"choices":[{"message": turn, "finish_reason": "stop"}]}),
        )
    });
    (base, requests)
}

fn audio_parts(request: &Value) -> Vec<Value> {
    request["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "input_audio")
        .cloned()
        .collect()
}

fn tool_results(request: &Value) -> Vec<String> {
    request["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .filter(|message| message["role"] == "tool")
        .filter_map(|message| message["content"].as_str().map(str::to_owned))
        .collect()
}

async fn voice_note(
    peer: &MediaPeer,
    mime: &str,
) -> (
    crate::transport::whatsapp::WhatsappTransport,
    InboundMessage,
) {
    admitted(
        &peer.origin,
        &message_webhook(
            "audio",
            json!({"id":"789", "mime_type": mime, "voice": true}),
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whatsapp_voice_note_reaches_a_model_that_hears_ogg_as_input_audio_once() {
    let peer = MediaPeer::new(|origin, index| match index {
        0 => metadata(origin, "audio/ogg", VOICE),
        1 => bytes_reply(VOICE),
        _ => panic!("one metadata and one download request"),
    })
    .await;
    let (transport, note) = voice_note(&peer, "audio/ogg; codecs=opus").await;
    let (base, requests) = model_server(vec![
        fetch_asset_call(1),
        answer("A cat meows."),
        answer("It was a cat."),
    ]);
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let mut runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    Arc::get_mut(&mut runner)
        .expect("unique runner")
        .asset_fetchers
        .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
    let route = audio_route(&base, &[("hears", json!([{"audio": ["ogg"]}]))]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        note,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let (_, question) = admitted(
        &peer.origin,
        &message_webhook("text", json!({"body": "What was that?"})),
    )
    .await;
    run_session(
        runner,
        route,
        question,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["A cat meows.", "It was a cat."]);
    let requests = requests.lock().clone();
    assert_eq!(requests.len(), 3);
    let inventory = requests[0].to_string();
    assert!(
        inventory.contains("chat-asset:1 — voice note (audio/ogg"),
        "{inventory}"
    );
    assert!(inventory.contains("or to hear audio"), "{inventory}");
    assert!(!inventory.contains("not readable here"), "{inventory}");
    assert_eq!(
        audio_parts(&requests[1]),
        [json!({"type": "input_audio", "input_audio": {
            "data": STANDARD.encode(VOICE),
            "format": "ogg",
        }})]
    );
    assert!(audio_parts(&requests[2]).is_empty());
    assert!(!requests[2].to_string().contains(&STANDARD.encode(VOICE)));
    assert_eq!(peer.requests.lock().len(), 2);
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_voice_note_is_refused_at_fetch_unless_every_model_hears_its_format() {
    for (case, mime, bytes, models, refusal) in [
        (
            "a deaf fallback",
            "audio/ogg; codecs=opus",
            VOICE,
            vec![
                ("hears", json!([{"audio": ["ogg"]}])),
                ("deaf", json!(["image"])),
            ],
            "chat-asset:1 cannot be opened: not a type the gateway can show you.",
        ),
        (
            "an unlisted format",
            "audio/mp4",
            M4A,
            vec![("hears", json!([{"audio": ["ogg"]}]))],
            "chat-asset:1 cannot be opened: this agent's model hears ogg audio, not m4a.",
        ),
    ] {
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, mime, bytes),
            1 => bytes_reply(bytes),
            _ => panic!("no more than one download"),
        })
        .await;
        let (transport, note) = voice_note(&peer, mime).await;
        let (base, requests) = model_server(vec![fetch_asset_call(1), answer("I cannot hear it.")]);
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let mut runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        let models = models
            .iter()
            .map(|(name, modalities)| (*name, modalities.clone()))
            .collect::<Vec<_>>();
        run_session(
            runner,
            audio_route(&base, &models),
            note,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let requests = requests.lock().clone();
        assert_eq!(requests.len(), 2, "{case}");
        assert_eq!(tool_results(&requests[1]), [refusal], "{case}");
        assert!(
            requests
                .iter()
                .all(|request| audio_parts(request).is_empty()),
            "{case}"
        );
        assert!(peer.requests.lock().is_empty(), "{case}");
        peer.finish().await;
    }
}
