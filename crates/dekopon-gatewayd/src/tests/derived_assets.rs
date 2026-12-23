use super::*;

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    reason = "one long test scenario"
)]
async fn three_persistent_edits_reuse_each_generated_result_and_deliver_the_same_stored_bytes() {
    use crate::transport::whatsapp::tests_media::{
        JPEG, MediaPeer, PNG, accepted, admitted_photo, bytes_reply, json_reply, metadata,
    };
    for (mime, bytes, caption) in [
        ("image/jpeg", JPEG, Some("Make the sky purple")),
        ("image/png", PNG, None),
    ] {
        let peer = MediaPeer::new(move |origin, index| match index {
            0 => metadata(origin, mime, bytes),
            1 => bytes_reply(bytes),
            2 | 4 | 6 => json_reply(json!({"id":"987"})),
            3 | 5 | 7 => accepted(),
            _ => panic!("no retry or extra media calls"),
        })
        .await;
        let (transport, inbound) = admitted_photo(&peer.origin, mime, caption).await;
        assert!(peer.requests.lock().is_empty(), "admission must be lazy");
        let directory = temporary();
        let (broker,mut observed)=stub_broker_assets(directory.path(), (0..3).flat_map(|edit| vec![
            plain_response(ResponseEnvelope::capabilities(vec![capability("gpt-image.edit")],vec!["gpt-image".to_owned()], BTreeMap::new())),
            plain_response(ResponseEnvelope::command_run(serde_json::from_value(json!({"outcome":"proposed","capability":"gpt-image.edit","input":{"prompt":"purple sky","images":[format!("chat-asset:{}", edit + 1)]}})).unwrap())),
            asset_response(&[PNG, &[edit as u8]].concat(), "image/png"),
            plain_response(ResponseEnvelope::command_run(serde_json::from_value(json!({"outcome":"proposed", "capability":"gpt-image.edit", "input":{}})).unwrap())),
            queued_response(edit + 2),
        ]).collect()).await;
        let models = ModelScript::new((0..3).flat_map(|edit| {
            [
                AssistantTurn::new(
                    Some(String::new()),
                    vec![ModelToolCall {
                        id: "asset-call".into(),
                        kind: "function".to_owned(),
                        function: ModelFunctionCall {
                            name: "fetch_chat_asset".to_owned(),
                            arguments: json!({"id":edit + 1}).to_string(),
                        },
                    }],
                    None,
                ),
                script_call(&format!(
                    "gpt-image edit --prompt 'purple sky' --image chat-asset:{}",
                    edit + 1
                )),
                script_call("gpt-image send"),
                answer("Edited image."),
            ]
        }));
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
        let mut model = model_config();
        if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
            *modalities = vec![crate::config::Modality::Image];
        }
        let mut route = persistent_route(model, window());
        route.transport = "wa".to_owned();
        for edit in 0..3 {
            let mut message = inbound.clone();
            if edit > 0 {
                message.assets.clear();
                message.text = "Edit the most recent generated result".to_owned();
                message.message_id = MessageId::Native(format!("follow-up-{edit}"));
            }
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                transport.driver(),
            )
            .await;
        }
        assert_eq!(models.requests(), 12);
        let first = models.prompt(0);
        assert!(
            first.iter().any(|(_, text)| text.contains("chat-asset:1")),
            "{first:?}"
        );
        let tool = tool_message(&models, 2);
        assert!(
            tool.contains("chat-asset:2") && tool.contains("attached") && tool.contains("not sent"),
            "{tool}"
        );
        for index in 0..12 {
            for (_, text) in models.prompt(index) {
                assert!(
                    !text.contains(&STANDARD.encode(bytes))
                        && !text.contains(&STANDARD.encode(PNG)),
                    "bytes in model transcript"
                );
            }
        }
        for edit in 0..3 {
            assert!(
                tool_message(&models, edit * 4 + 2).contains(&format!("chat-asset:{}", edit + 2))
            );
            assert!(
                models
                    .prompt(edit * 4)
                    .iter()
                    .any(|(_, text)| text.contains(&format!("chat-asset:{}", edit + 1))),
                "generated IDs must be visible in later-turn inventory"
            );
            if edit > 0 {
                assert!(
                    models
                        .prompt(edit * 4)
                        .iter()
                        .any(|(role, text)| role == "assistant" && text == "Edited image.")
                );
            }
            let listing = observed.recv().await.expect("fresh capabilities");
            assert!(matches!(
                listing.request,
                BrokerRequest::Capabilities { .. }
            ));
            let BrokerRequest::Run {
                invocation,
                word,
                argv,
                assets,
                attestation: Some(claim),
                ..
            } = observed.recv().await.expect("edit run").request
            else {
                panic!("attested run");
            };
            assert_eq!(word, "gpt-image");
            if edit == 0 {
                assert_eq!(assets[0].origin, "chat");
            }
            assert_eq!(
                assets.iter().map(|row| row.id).collect::<Vec<_>>(),
                [u64::try_from(edit + 1).unwrap()]
            );
            assert!(argv.contains(&dekopon_broker_protocol::Arg::Asset(
                dekopon_broker_protocol::AssetIndex::try_from(0).unwrap()
            )));
            assert!(claim.binds(&invocation));
            assert!(matches!(
                observed.recv().await.expect("send run").request,
                BrokerRequest::Run { .. }
            ));
            assert_eq!(
                claim.subjects.name().canonical(),
                "drn:whatsapp:number::15550000001"
            );
            assert_eq!(claim.scope.expect("scope").transport.as_str(), "wa");
        }
        {
            let prompts = models.prompts.lock();
            for edit in 0..3 {
                let data = prompts[edit * 4 + 1]
                    .iter()
                    .filter_map(ModelMessage::parts)
                    .flatten()
                    .find_map(|part| match part {
                        dekopon_model::model::ContentPart::Image { data, .. } => Some(data),
                        _ => None,
                    })
                    .expect("model received original image lease");
                assert_eq!(
                    data.read().expect("read weak reference"),
                    if edit == 0 {
                        bytes.to_vec()
                    } else {
                        [PNG, &[(edit - 1) as u8]].concat()
                    }
                );
            }
        }
        {
            let requests = peer.requests.lock();
            assert_eq!(
                requests.len(),
                8,
                "one inbound fetch reused by model and provider, then three uploads and captioned image sends"
            );
            for edit in 0..3 {
                assert!(
                    requests[edit * 2 + 2]
                        .body
                        .windows(PNG.len())
                        .any(|window| window == PNG)
                );
                let sent: Value =
                    serde_json::from_slice(&requests[edit * 2 + 3].body).expect("image send");
                let text = sent["image"]["caption"].as_str().unwrap();
                let seconds = text
                    .strip_prefix("Edited image.\n\n_portable · 4 steps · ")
                    .unwrap()
                    .strip_suffix(" s_")
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                assert_eq!(
                    sent["image"],
                    json!({"id":"987","caption":format!("Edited image.\n\n_portable · 4 steps · {seconds} s_")})
                );
            }
        }
        peer.finish().await;
    }
}

struct DerivedTurns {
    route: crate::routes::BoundRoute,
    second_listing: Vec<&'static str>,
    second_output: Option<&'static [u8]>,
    retention: Option<usize>,
    prompt_check: Option<&'static str>,
    declared: bool,
}

const DERIVATION_STDOUT: &str = "{\"format\":\"png\"}\n";

async fn derived_two_turns(
    turns: DerivedTurns,
) -> (Vec<Vec<dekopon_broker_protocol::AssetRow>>, Arc<AssetStore>) {
    use crate::transport::whatsapp::tests_media::{
        JPEG, MediaPeer, PNG, admitted_photo, bytes_reply, metadata,
    };
    use dekopon_broker_protocol::{BrokerResponse, Derivation, Reuse};

    let peer = MediaPeer::new(|origin, index| match index {
        0 => metadata(origin, "image/jpeg", JPEG),
        1 => bytes_reply(JPEG),
        _ => panic!("the retained photo should only be downloaded once"),
    })
    .await;
    let (transport, inbound) = admitted_photo(&peer.origin, "image/jpeg", None).await;
    let listing = |ids: &[&str]| {
        let capabilities = ids
            .iter()
            .map(|id| {
                let mut available = capability(id);
                if *id == "convert.image" && turns.declared {
                    available.capability.reuse = Reuse::Derived;
                }
                available
            })
            .collect();
        ResponseEnvelope::capabilities(capabilities, vec!["convert".to_owned()], BTreeMap::new())
    };
    let proposal = ResponseEnvelope::command_run(
        serde_json::from_value(json!({
            "outcome": "proposed",
            "capability": "convert.image",
            "input": {"format":"png", "source":"chat-asset:1"}
        }))
        .unwrap(),
    );
    let converted = |bytes: &[u8], derived: bool| {
        let (success, descriptors) = asset_response(bytes, "image/png");
        let BrokerResponse::Invocation {
            result,
            mut attached,
            ..
        } = success.response
        else {
            panic!("expected an attachment response");
        };
        attached[0].derivation = derived.then(|| Derivation {
            source: 1,
            key: "a".repeat(64),
            stdout: DERIVATION_STDOUT.to_owned(),
        });
        (
            ResponseEnvelope::invocation(result, attached, vec![], vec![]),
            descriptors,
        )
    };
    let second = match turns.second_output {
        Some(bytes) => converted(bytes, false),
        None => plain_response(ResponseEnvelope::invocation(
            record_success(),
            vec![],
            vec![],
            vec![],
        )),
    };
    let directory = temporary();
    let (broker, mut observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(listing(&["convert.image", "extra.read"])),
            plain_response(proposal.clone()),
            converted(PNG, true),
            plain_response(listing(&turns.second_listing)),
            plain_response(proposal),
            second,
        ],
    )
    .await;
    let models = ModelScript::new((0..2).flat_map(|_| {
        [
            script_call("convert --format png chat-asset:1"),
            answer("Converted."),
        ]
    }));
    let mut runner = runner(broker, Arc::clone(&models), 4);
    let unique = Arc::get_mut(&mut runner).expect("unique runner");
    unique
        .asset_fetchers
        .insert("wa".to_owned(), transport.asset_fetcher().expect("fetcher"));
    if let Some(budget) = turns.retention {
        unique.assets = Arc::new(AssetStore::with_retention(
            4,
            Duration::from_secs(60 * 60),
            budget,
        ));
    }

    let mut route = turns.route;
    route.transport = "wa".to_owned();
    let driver = Arc::new(RecordingDriver::default());
    let mut followup = inbound.clone();
    followup.assets.clear();
    followup.message_id = MessageId::Native("convert-followup".to_owned());
    for message in [inbound, followup] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    let mut requests = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { assets, .. } = request.request {
            requests.push(assets);
        }
    }
    peer.finish().await;
    if let Some(prompt) = turns.prompt_check {
        assert!(
            models
                .prompt(2)
                .iter()
                .any(|(_, text)| text.contains(prompt))
        );
    }
    (requests, Arc::clone(&runner.assets))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_call_on_the_same_source_offers_the_derived_asset_to_the_broker() {
    let (requests, _) = derived_two_turns(DerivedTurns {
        route: persistent_route(image_model(), window()),
        second_listing: vec!["convert.image", "extra.read"],
        second_output: None,
        retention: None,
        prompt_check: Some("derived from chat-asset:1"),
        declared: true,
    })
    .await;
    let [first, repeated] = requests.as_slice() else {
        panic!("expected two runs, saw {requests:?}");
    };
    assert_eq!(first[0].derived.as_deref(), Some([].as_slice()));
    let [retained] = repeated[0].derived.as_deref().unwrap() else {
        panic!("expected the derived attachment on the repeated call");
    };
    assert_eq!(retained.id, 2);
    assert_eq!(retained.derivation.source, 1);
    assert_eq!(retained.derivation.stdout, DERIVATION_STDOUT);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_offered_derived_asset_does_not_hold_the_room_a_new_output_needs() {
    use crate::transport::whatsapp::tests_media::{JPEG, PNG};
    let rebuilt: &[u8] = &[0x89; 22];
    let (requests, store) = derived_two_turns(DerivedTurns {
        route: persistent_route(image_model(), window()),
        second_listing: vec!["convert.image", "extra.read"],
        second_output: Some(rebuilt),
        retention: Some(JPEG.len() + PNG.len() + 1),
        prompt_check: None,
        declared: true,
    })
    .await;
    assert_eq!(requests[1][0].derived.as_ref().map(Vec::len), Some(1));
    assert_eq!(store.retained_bytes(), JPEG.len() + rebuilt.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_listing_no_derived_capability_offers_and_locks_nothing() {
    let (requests, _) = derived_two_turns(DerivedTurns {
        route: persistent_route(image_model(), window()),
        second_listing: vec!["convert.image", "extra.read"],
        second_output: None,
        retention: None,
        prompt_check: None,
        declared: false,
    })
    .await;
    assert_eq!(requests.len(), 2);
    assert!(
        requests
            .iter()
            .all(|rows| rows.iter().all(|row| row.derived.is_none()))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_shot_grant_change_offers_no_earlier_derived_asset() {
    let (requests, _) = derived_two_turns(DerivedTurns {
        route: route(image_model()),
        second_listing: vec!["convert.image"],
        second_output: None,
        retention: None,
        prompt_check: None,
        declared: true,
    })
    .await;
    assert_eq!(
        requests.len(),
        1,
        "the narrowed grant no longer sees chat-asset:1"
    );
    assert_eq!(requests[0][0].derived.as_deref(), Some([].as_slice()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_shot_conversation_under_one_grant_keeps_its_inventory_and_reuses() {
    let (requests, _) = derived_two_turns(DerivedTurns {
        route: route(image_model()),
        second_listing: vec!["convert.image", "extra.read"],
        second_output: None,
        retention: None,
        prompt_check: Some("derived from chat-asset:1"),
        declared: true,
    })
    .await;
    let [_, repeated] = requests.as_slice() else {
        panic!("expected two runs, saw {requests:?}");
    };
    assert_eq!(repeated[0].derived.as_ref().map(Vec::len), Some(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn generated_only_session_publishes_fetch_tool_and_reuses_result_before_next_turn() {
    let directory = temporary();
    let png = b"\x89PNG\r\n\x1a\nfirst generated image";
    let (broker, mut observed) = stub_broker_assets(directory.path(), vec![
        plain_response(ResponseEnvelope::capabilities(vec![capability("gpt-image.edit")], vec!["gpt-image".to_owned()], BTreeMap::new())),
        plain_response(ResponseEnvelope::command_run(serde_json::from_value(json!({"outcome":"proposed", "capability":"gpt-image.edit", "input":{"prompt":"first"}})).unwrap())),
        asset_response(png, "image/png"),
        plain_response(ResponseEnvelope::command_run(serde_json::from_value(json!({"outcome":"proposed", "capability":"gpt-image.edit", "input":{"prompt":"edit result", "images":["chat-asset:1"]}})).unwrap())),
        asset_response(b"second generated image", "image/png"),
    ]).await;
    let models = ModelScript::new([
        script_call("gpt-image edit --prompt first"),
        AssistantTurn::new(
            Some(String::new()),
            vec![ModelToolCall {
                id: "generated-fetch".into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".into(),
                    arguments: "{\"id\":1}".into(),
                },
            }],
            None,
        ),
        script_call("gpt-image edit --prompt 'edit result' --image chat-asset:1"),
        answer("Two produced images."),
    ]);
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let route = persistent_route(model, window());
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route,
        message("produce then edit"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 4);
    assert!(
        models
            .tool_names(0)
            .contains(&"fetch_chat_asset".to_owned())
    );
    assert_eq!(models.tool_names(0), models.tool_names(1));
    assert!(tool_message(&models, 1).contains("chat-asset:1"));
    for _ in 0..2 {
        observed.recv().await.unwrap();
    }
    let BrokerRequest::Run { argv, assets, .. } = observed.recv().await.unwrap().request else {
        panic!("second run");
    };
    assert_eq!(assets.iter().map(|row| row.id).collect::<Vec<_>>(), [1]);
    assert!(argv.contains(&dekopon_broker_protocol::Arg::Asset(
        dekopon_broker_protocol::AssetIndex::try_from(0).unwrap()
    )));
    assert_eq!(driver.replies(), vec!["Two produced images.".to_owned()]);
}
