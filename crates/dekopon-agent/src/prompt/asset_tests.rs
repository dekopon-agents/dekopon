use std::ops::ControlFlow;

use dekopon_broker_protocol::AssetEncoding;
use dekopon_core::base64::{Engine as _, STANDARD};
use dekopon_model::TurnEvent;
use dekopon_model::asset::DiskBlob;
use dekopon_model::error::InferenceError;
use dekopon_model::model::{
    AssistantTurn, ChatModel, CompletionOptions, ModelFunctionCall, ModelMessage, ModelTool,
    ModelToolCall,
};
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::memory::Outcome;

use super::{
    ASSET_TOOL_NAME, AssetSource, AudioAsset, FetchedAsset, FixedAssets, LISTEN_TOOL_NAME,
    Listener, PromptError, RecordingRuntime, ScriptedModel, SessionInputs, Textual, answer,
    asset_argument, exchanges, limits, run_prompt_session, script_call, text_asset, textual_asset,
};

fn asset_call(id: u64) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "asset-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: ASSET_TOOL_NAME.to_owned(),
                arguments: json!({ "id": id }).to_string(),
            },
        }],
        None,
    )
}

#[test]
fn recorded_media_fetches_name_the_refetch_while_live_messages_keep_the_media() {
    let file = |name: &str, mime: &str| FetchedAsset {
        encoding: dekopon_broker_protocol::AssetEncoding::Identity,
        name: name.into(),
        mime: mime.into(),
        data: dekopon_model::asset::DiskBlob::from_bytes(b"media")
            .unwrap()
            .into(),
    };
    let assets = FixedAssets(vec![
        file("image.png", "image/png"),
        file("doc.pdf", "application/pdf"),
        text_asset("text-canary"),
    ]);
    let model = ScriptedModel::new([asset_call(1), asset_call(2), asset_call(3), answer("done")]);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("fetch", limits(4, 8)).with_assets(&assets),
        &[],
    );
    result.unwrap();
    let captured = captured.unwrap();
    let results = exchanges(&captured)
        .into_iter()
        .map(|exchange| exchange.result.text.text())
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            "chat-asset:1 was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again.",
            "chat-asset:2 was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again.",
            "text-canary",
        ]
    );
    let requests = model.observed_messages.lock();
    let last = requests.last().unwrap();
    for id in [1, 2] {
        assert!(last.iter().any(|message| message.content()
            == Some(format!("chat-asset:{id} follows in the next message.").as_str())));
    }
    assert_eq!(
        last.iter()
            .filter(|message| message.parts().is_some())
            .count(),
        2
    );
}

#[test]
fn a_listening_call_takes_a_text_request_and_is_recorded_by_its_literal_name() {
    struct Recording;
    impl AssetSource for Recording {
        fn fetch(&self, _: u64) -> Result<FetchedAsset, String> {
            panic!("listening never fetches for the agent's own model")
        }
        fn listen(&self, id: u64) -> Result<AudioAsset, String> {
            assert_eq!(id, 7);
            Ok(AudioAsset {
                format: dekopon_model::model::AudioFormat::Ogg,
                data: dekopon_model::asset::DiskBlob::from_bytes(b"audio")
                    .unwrap()
                    .into(),
            })
        }
        fn offers_fetch(&self) -> bool {
            true
        }
    }
    for (arguments, heard, reply) in [
        (
            json!({"id": 7, "request": "name the bird"}),
            Some("name the bird"),
            "a wren",
        ),
        (
            json!({"id": "chat-asset:7", "request": null}),
            Some("Transcribe this word for word, in the language spoken."),
            "a wren",
        ),
        (
            json!({"id": 7, "request": " "}),
            Some("Transcribe this word for word, in the language spoken."),
            "a wren",
        ),
        (json!({"id":7, "request":"identify"}), Some("identify"), ""),
        (json!({"id": 7, "request": 5}), None, ""),
        (json!({"request": "name the bird"}), None, ""),
    ] {
        let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
        let mut call = asset_call(7);
        call.tool_calls[0].function = ModelFunctionCall {
            name: LISTEN_TOOL_NAME.to_owned(),
            arguments: arguments.to_string(),
        };
        let model = ScriptedModel::new([call, answer("done")]);
        let ears = ScriptedModel::new([answer(reply)]);
        let options = CompletionOptions::default();
        let (result, captured) = run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("listen", limits(2, 2))
                .with_assets(&Recording)
                .with_listener(Listener {
                    model: &ears,
                    options: &options,
                }),
            &[],
        );
        result.unwrap();
        let captured = captured.unwrap();
        let [exchange] = exchanges(&captured)[..] else {
            panic!("one exchange")
        };
        assert_eq!(
            exchange.call.tool,
            crate::memory::Tool::Rejected(crate::memory::Kept::new(LISTEN_TOOL_NAME, 64))
        );
        let requests = ears.observed_messages.lock();
        assert_eq!(spans.statuses("tool.call").len(), 1);
        assert!(spans.statuses("prompt.asset_listen").is_empty());
        if let Some(heard) = heard {
            assert!(
                spans
                    .find(
                        "tool.call",
                        &[
                            ("gen_ai.tool.name", LISTEN_TOOL_NAME),
                            ("gen_ai.tool.call.id", "asset-call"),
                            ("asset.id", "7"),
                        ]
                    )
                    .is_some()
            );
            if reply.is_empty() {
                spans.assert_outcome("tool.call", "failed");
                assert_eq!(exchange.result.outcome, Outcome::Failed);
            } else {
                spans.assert_outcome("tool.call", "succeeded");
                assert_eq!(exchange.result.text.text(), reply);
                assert_eq!(exchange.result.outcome, Outcome::Exit(0));
            }
            let [ModelMessage::System { .. }, message] = &requests[0][..] else {
                panic!("the instruction, then one user message")
            };
            let Some(
                [
                    super::ContentPart::Text(text),
                    super::ContentPart::Audio { .. },
                ],
            ) = message.parts()
            else {
                panic!("the request, then the audio")
            };
            assert_eq!(text, heard);
        } else {
            spans.assert_outcome("tool.call", "exited_nonzero");
            assert_eq!(exchange.result.outcome, Outcome::Refused);
            assert!(requests.is_empty());
        }
    }
}

#[test]
fn media_fetched_by_parallel_calls_follows_every_tool_result() {
    let image = || FetchedAsset {
        encoding: dekopon_broker_protocol::AssetEncoding::Identity,
        name: "image.png".into(),
        mime: "image/png".into(),
        data: dekopon_model::asset::DiskBlob::from_bytes(b"media")
            .unwrap()
            .into(),
    };
    let assets = FixedAssets(vec![image(), image()]);
    let fetch = |id: u64| ModelToolCall {
        id: format!("fetch-{id}").into(),
        kind: "function".to_owned(),
        function: ModelFunctionCall {
            name: ASSET_TOOL_NAME.to_owned(),
            arguments: json!({ "id": id }).to_string(),
        },
    };
    let bash = script_call("bash-1", "true").tool_calls.remove(0);
    for (calls, roles, media) in [
        (
            vec![fetch(1), fetch(2)],
            vec!["tool", "tool", "user", "user"],
            vec!["chat-asset:1:", "chat-asset:2:"],
        ),
        (
            vec![fetch(1), bash.clone()],
            vec!["tool", "tool", "user"],
            vec!["chat-asset:1:"],
        ),
    ] {
        let ids = calls.iter().map(|call| call.id.clone()).collect::<Vec<_>>();
        let model = ScriptedModel::new([AssistantTurn::new(None, calls, None), answer("done")]);
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("fetch", limits(2, 8)).with_assets(&assets),
            &[],
        )
        .0
        .unwrap();
        let requests = model.observed_messages.lock();
        let last = requests.last().unwrap();
        let assistant = last
            .iter()
            .position(|message| message.role() == "assistant")
            .unwrap();
        let after = &last[assistant + 1..];
        assert_eq!(
            after.iter().map(ModelMessage::role).collect::<Vec<_>>(),
            roles
        );
        assert_eq!(
            after
                .iter()
                .filter_map(|message| {
                    if let ModelMessage::ToolResults { tool_call_id, .. } = message {
                        Some(tool_call_id.clone())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>(),
            ids
        );
        assert_eq!(
            after
                .iter()
                .filter_map(ModelMessage::parts)
                .map(|parts| {
                    let super::ContentPart::Text(text) = &parts[0] else {
                        panic!("media opens with its label")
                    };
                    text.as_str()
                })
                .collect::<Vec<_>>(),
            media
        );
    }
}

#[test]
fn the_offered_tool_set_is_fixed_for_the_whole_session_while_assets_change() {
    use dekopon_test_support::CaptureLayer;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tracing_subscriber::prelude::*;

    struct ChangingAssets(AtomicBool);
    impl AssetSource for ChangingAssets {
        fn fetch(&self, _: u64) -> Result<FetchedAsset, String> {
            Err("not found".into())
        }
        fn offers_fetch(&self) -> bool {
            self.0.load(Ordering::Relaxed)
        }
    }
    struct ChangingModel<'a> {
        scripted: ScriptedModel,
        assets: &'a ChangingAssets,
    }
    impl ChatModel for ChangingModel<'_> {
        fn complete(
            &self,
            messages: &[ModelMessage],
            tools: &[ModelTool],
            options: &CompletionOptions,
            on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            let turn = self.scripted.complete(messages, tools, options, on_event);
            self.assets.0.fetch_xor(true, Ordering::Relaxed);
            turn
        }
    }
    for (offered_at_start, tools) in [
        (false, "bash,suggest_improvement"),
        (true, "bash,suggest_improvement,fetch_chat_asset"),
    ] {
        let capture = CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let assets = ChangingAssets(AtomicBool::new(offered_at_start));
        let model = ChangingModel {
            scripted: ScriptedModel::new([asset_call(1), answer("done")]),
            assets: &assets,
        };
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("check", limits(2, 2)).with_assets(&assets),
            &[],
        )
        .0
        .unwrap();
        for step in ["1", "2"] {
            let prompts = capture.events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.model.prompt"), ("step.number", step)],
            );
            assert_eq!(prompts.len(), 1);
            let definitions = prompts[0].field("gen_ai.tool.definitions");
            if step == "1" {
                let definitions: Value = serde_json::from_str(definitions.unwrap()).unwrap();
                assert_eq!(
                    definitions
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|tool| tool["name"].as_str().unwrap())
                        .collect::<Vec<_>>()
                        .join(","),
                    tools
                );
            } else {
                assert!(definitions.is_none());
            }
        }
        let observed = model.scripted.observed_tools.lock();
        assert_eq!(observed.len(), 2);
        assert_eq!(observed[0], observed[1]);
    }
}

#[test]
fn prompt_deltas_continue_until_the_recorded_image_changes() {
    use dekopon_model::asset::BlobReference;
    use dekopon_model::model::{ContentPart, MessageContent};
    use dekopon_test_support::CaptureLayer;
    use std::sync::Arc;
    use tracing_subscriber::prelude::*;

    struct ImageModel(ScriptedModel);
    impl ImageModel {
        fn image(bytes: &[u8]) -> BlobReference {
            BlobReference::new(
                Arc::new(DiskBlob::from_bytes(bytes).unwrap()),
                bytes.len(),
                1,
            )
        }
    }
    impl AssetSource for ImageModel {
        fn fetch(&self, id: u64) -> Result<FetchedAsset, String> {
            assert_eq!(id, 1);
            Ok(FetchedAsset {
                encoding: AssetEncoding::Identity,
                name: "photo.png".into(),
                mime: "image/png".into(),
                data: Self::image(b"abc"),
            })
        }
        fn offers_fetch(&self) -> bool {
            true
        }
        fn prepare_request(&self, messages: &mut [ModelMessage], _: usize) -> super::AssetRequest {
            let step = self.0.observed_messages.lock().len() + 1;
            for message in messages {
                if let ModelMessage::User {
                    content: MessageContent::Parts(parts),
                } = message
                    && let [ContentPart::Text(_), part] = parts.as_mut_slice()
                    && let ContentPart::Image { data, .. } = part
                {
                    match step {
                        2..=4 => *data = Self::image(b"abc"),
                        5 => *data = Self::image(b"xyz"),
                        6 => *part = ContentPart::Text(data.release_notice()),
                        _ => panic!("unexpected image at step {step}"),
                    }
                }
            }
            super::AssetRequest::default()
        }
    }
    impl ChatModel for ImageModel {
        fn complete(
            &self,
            messages: &[ModelMessage],
            tools: &[ModelTool],
            options: &CompletionOptions,
            on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            for part in messages.iter().filter_map(ModelMessage::parts).flatten() {
                if let ContentPart::Image { data, .. } = part {
                    data.read().unwrap();
                    assert!(data.sha256().is_some());
                }
            }
            self.0.complete(messages, tools, options, on_event)
        }
    }

    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let model = ImageModel(ScriptedModel::new([
        asset_call(1),
        script_call("first", "true"),
        script_call("second", "true"),
        script_call("third", "true"),
        script_call("fourth", "true"),
        answer("done"),
    ]));
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("fetch", limits(6, 8)).with_assets(&model),
        &[],
    )
    .0
    .unwrap();

    let prompts = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.model.prompt")],
    );
    let requests = model.0.observed_messages.lock();
    let tools = model.0.observed_tools.lock();
    let scopes = ["full", "delta", "delta", "delta", "full", "full"];
    assert_eq!(prompts.len(), scopes.len());
    assert_eq!(requests.len(), scopes.len());
    let mut rebuilt = Vec::new();
    for (index, scope) in scopes.into_iter().enumerate() {
        let prompt = &prompts[index];
        assert_eq!(
            prompt.field("transcript.scope"),
            Some(scope),
            "step {}",
            index + 1
        );
        let definitions = prompt.field("gen_ai.tool.definitions");
        if scope == "full" {
            rebuilt.clear();
            assert_eq!(
                serde_json::from_str::<Value>(definitions.unwrap()).unwrap(),
                json!(tools[index])
            );
        } else {
            assert!(definitions.is_none());
        }
        let emitted: Vec<Value> = serde_json::from_str(prompt.field("messages").unwrap()).unwrap();
        let expected = json!(requests[index]);
        let expected = expected.as_array().unwrap();
        assert_eq!(emitted, expected[rebuilt.len()..]);
        rebuilt.extend(emitted);
        assert_eq!(&rebuilt, expected);
    }
}

#[test]
fn request_preparation_receives_the_retained_text_attachment_charge() {
    struct MeasuredText {
        source: FixedAssets,
        charges: Mutex<Vec<usize>>,
    }
    impl AssetSource for MeasuredText {
        fn fetch(&self, id: u64) -> Result<FetchedAsset, String> {
            self.source.fetch(id)
        }
        fn offers_fetch(&self) -> bool {
            true
        }
        fn prepare_request(
            &self,
            _: &mut [ModelMessage],
            text_bytes: usize,
        ) -> super::AssetRequest {
            self.charges.lock().push(text_bytes);
            super::AssetRequest::default()
        }
    }
    let source = MeasuredText {
        source: FixedAssets(vec![
            text_asset("text attachment"),
            FetchedAsset {
                encoding: dekopon_broker_protocol::AssetEncoding::Identity,
                name: "photo.png".into(),
                mime: "image/png".into(),
                data: dekopon_model::asset::DiskBlob::from_bytes(b"aaa")
                    .unwrap()
                    .into(),
            },
        ]),
        charges: Mutex::new(vec![]),
    };
    let model = ScriptedModel::new([asset_call(1), asset_call(2), answer("seen")]);
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("read", limits(3, 2)).with_assets(&source),
        &[],
    )
    .0
    .unwrap();
    assert_eq!(
        *source.charges.lock(),
        [0, "text attachment".len(), "text attachment".len()]
    );
}

#[test]
fn eight_distinct_photos_reach_one_model_request() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let photos = (1..=8)
        .map(|id| {
            let (extension, mime) = if id == 8 {
                ("jpg", "image/jpeg")
            } else {
                ("png", "image/png")
            };
            FetchedAsset {
                encoding: dekopon_broker_protocol::AssetEncoding::Identity,
                name: format!("photo-{id}.{extension}"),
                mime: mime.into(),
                data: dekopon_model::asset::DiskBlob::from_bytes(&[id; 32])
                    .unwrap()
                    .into(),
            }
        })
        .collect();
    let assets = FixedAssets(photos);
    let model = ScriptedModel::new((1..=8).map(asset_call).chain([answer("seen")]));
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("look at each photo", limits(10, 32)).with_assets(&assets),
        &[],
    )
    .0
    .unwrap();
    let requests = model.observed_messages.lock();
    let last = requests.last().unwrap();
    let images: Vec<_> = last
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .filter_map(|part| match part {
            dekopon_model::model::ContentPart::Image { data, .. } => Some(data.read().unwrap()),
            dekopon_model::model::ContentPart::Text(_)
            | dekopon_model::model::ContentPart::File { .. }
            | dekopon_model::model::ContentPart::Audio { .. } => None,
        })
        .collect();
    assert_eq!(images, (1..=8).map(|id| vec![id; 32]).collect::<Vec<_>>());
    assert_eq!(
        capture
            .events_where(
                "dekopon_agent::audit",
                &[
                    ("audit.event", "agent.asset.fetched"),
                    ("asset.id", "8"),
                    ("asset.mime", "image/jpeg"),
                ]
            )
            .len(),
        1
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.asset.fetched")]
            )
            .len(),
        8
    );
}

#[test]
fn crossing_photo_is_named_but_prior_images_stay_in_the_model_request() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let spans = dekopon_test_support::ExportedSpans::default();
    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .with(spans.layer())
        .set_default();
    let photos = (1..=9)
        .map(|id| FetchedAsset {
            encoding: dekopon_broker_protocol::AssetEncoding::Identity,
            name: format!("photo-{id}.png"),
            mime: "image/png".into(),
            data: dekopon_model::asset::DiskBlob::from_bytes(&vec![
                id;
                if id == 9 {
                    1
                } else {
                    5 * 1024 * 1024
                }
            ])
            .unwrap()
            .into(),
        })
        .collect();
    let assets = FixedAssets(photos);
    let model = ScriptedModel::new((1..=9).map(asset_call).chain([answer("seen")]));
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("look at each photo", limits(11, 32)).with_assets(&assets),
        &[],
    )
    .0
    .unwrap();
    let span = spans
        .find("tool.call", &[("asset.id", "9"), ("outcome", "over_limit")])
        .unwrap();
    assert_eq!(span.status, opentelemetry::trace::Status::Unset);
    let requests = model.observed_messages.lock();
    let last = requests.last().unwrap();
    let images: Vec<_> = last
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .filter_map(|part| match part {
            dekopon_model::model::ContentPart::Image { data, .. } => Some(data),
            dekopon_model::model::ContentPart::Text(_)
            | dekopon_model::model::ContentPart::File { .. }
            | dekopon_model::model::ContentPart::Audio { .. } => None,
        })
        .collect();
    assert_eq!(images.len(), 8);
    assert_eq!(
        images.iter().map(|image| image.len()).sum::<usize>(),
        40 * 1024 * 1024
    );
    for (index, image) in images.iter().enumerate() {
        assert_eq!(image.read().unwrap()[0], (index + 1) as u8);
    }
    assert!(last.iter().any(|message| {
        message.role() == "tool"
            && message
                .content()
                .is_some_and(|text| text.contains("chat-asset:9 will not be shown"))
    }));
    assert_eq!(
        capture
            .events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.asset.refused"), ("asset.id", "9")]
            )
            .len(),
        1
    );
}

#[test]
fn invalid_utf8_fails_the_fetch_and_leaves_the_original_available() {
    let mut bad_head = vec![b'x'; 60_000];
    bad_head[8] = 0xff;
    let mut bad_tail = vec![b'x'; 60_000];
    bad_tail[59_999] = 0xff;
    for (bytes, encoding) in [
        (b"item,caf\xe9\n".as_slice(), AssetEncoding::Identity),
        (b"item,caf\xe9\n", AssetEncoding::Base64),
        (b"item,caf\xc3", AssetEncoding::Identity),
        (b"item,caf\xc3", AssetEncoding::Base64),
        (&bad_head, AssetEncoding::Identity),
        (&bad_tail, AssetEncoding::Base64),
    ] {
        let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
        let (message, outcome) = fetch_csv(bytes, encoding);
        assert_eq!(outcome, Outcome::Failed);
        assert!(message.contains("report.csv") && message.contains("could not be read as UTF-8"));
        assert!(!message.contains('�'));
        assert!(
            spans
                .find(
                    "tool.call",
                    &[("outcome", "failed"), ("error.type", "invalid-utf8")]
                )
                .is_some()
        );
    }
}

#[test]
fn a_literal_replacement_character_survives_a_text_fetch() {
    let text = "item,caf�\n";
    for encoding in [AssetEncoding::Identity, AssetEncoding::Base64] {
        let (message, outcome) = fetch_csv(text.as_bytes(), encoding);
        assert_eq!(outcome, Outcome::Exit(0));
        assert_eq!(message, text);
    }
}

#[test]
fn only_the_retained_parts_of_a_preview_need_to_be_utf8() {
    let mut bytes = "�".repeat(20_000).into_bytes();
    bytes[30_000] = 0xff;
    let (message, outcome) = fetch_csv(&bytes, AssetEncoding::Identity);
    assert_eq!(outcome, Outcome::Exit(0));
    assert_eq!(message.matches('�').count(), 2 * (20_000 / 3));
    assert!(message.contains("[incomplete: 60000 bytes,"));
}

fn fetch_csv(bytes: &[u8], encoding: AssetEncoding) -> (String, Outcome) {
    let encoded;
    let stored = match encoding {
        AssetEncoding::Identity => bytes,
        AssetEncoding::Base64 => {
            encoded = STANDARD.encode(bytes);
            encoded.as_bytes()
        }
    };
    let assets = FixedAssets(vec![FetchedAsset {
        encoding,
        name: "report.csv".into(),
        mime: "text/csv".into(),
        data: DiskBlob::from_bytes(stored).unwrap().into(),
    }]);
    let model = ScriptedModel::new([asset_call(1), answer("done")]);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("read", limits(2, 2)).with_assets(&assets),
        &[],
    );
    assert_eq!(result.unwrap().answer, "done");
    assert_eq!(assets.fetch(1).unwrap().data.read().unwrap(), stored);
    let captured = captured.unwrap();
    let [exchange] = exchanges(&captured)[..] else {
        panic!("one fetch")
    };
    let [message] = model.tool_messages().try_into().unwrap();
    (message, exchange.result.outcome)
}

#[test]
fn a_textual_asset_within_the_bound_reaches_the_model_verbatim() {
    let model = ScriptedModel::new([asset_call(1), answer("It is a log line.")]);
    let runtime = RecordingRuntime::new(0);
    let assets = FixedAssets(vec![text_asset("2026-08-20 request failed\n")]);

    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("what is in the file?", limits(3, 32)).with_assets(&assets),
        &[],
    )
    .0
    .expect("asset session succeeds");

    assert_eq!(
        model.tool_messages(),
        vec!["2026-08-20 request failed\n".to_owned()]
    );
}

#[test]
fn an_asset_id_is_read_as_a_number_or_the_chat_asset_label() {
    for arguments in [r#"{"id":3}"#, r#"{"id":"3"}"#, r#"{"id":" chat-asset:3 "}"#] {
        assert_eq!(
            asset_argument(ASSET_TOOL_NAME, arguments).expect(arguments),
            3
        );
    }
    for arguments in [r#"{"id":"chat-asset:"}"#, r#"{"id":"asset 3"}"#] {
        assert!(matches!(
            asset_argument(ASSET_TOOL_NAME, arguments),
            Err(PromptError::MissingAssetId { .. })
        ));
    }
}

#[test]
fn an_oversized_textual_asset_is_clamped_rather_than_ending_the_session() {
    let text = "☃".repeat(50_000);
    let model = ScriptedModel::new([asset_call(1), answer("The file was too large to read.")]);
    let runtime = RecordingRuntime::new(0);
    let assets = FixedAssets(vec![text_asset(&text)]);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("what is in the file?", limits(3, 32)).with_assets(&assets),
        &[],
    )
    .0
    .expect("an oversized asset is an outcome, not a failed session");

    assert_eq!(outcome.answer, "The file was too large to read.");
    let messages = model.tool_messages();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].starts_with("Warning: truncated output (original token count: 37500)"));
    assert!(messages[0].ends_with("[incomplete: 150000 bytes, 1 lines; the whole output is in chat-asset:1; asset cat is unavailable]"));
    assert_eq!(messages[0].matches('☃').count(), 2 * (20_000 / 3));
    assert!(!messages[0].contains('�'));
}

#[test]
fn a_base64_text_asset_counts_and_shows_decoded_bytes() {
    let mut document = text_asset(&STANDARD.encode("line\n".repeat(10000)));
    document.encoding = dekopon_broker_protocol::AssetEncoding::Base64;
    let Textual::Truncated(text) = textual_asset(&document, 2, &Default::default(), true).unwrap()
    else {
        panic!("uncut")
    };
    assert!(text.contains("Total output lines: 10000\nline\n"));
    assert!(text.contains("[incomplete: 50000 bytes, 10000 lines;"));
}

#[test]
fn repeated_text_fetches_keep_only_the_route_window_and_name_the_available_reader() {
    let document = text_asset(&"z".repeat(1_000_000));
    let strategies = dekopon_core::tool_output::builtins();
    for (name, expected) in [("pi", 51_200), ("claude", 2_000), ("codex", 40_000)] {
        let Textual::Truncated(text) =
            textual_asset(&document, 3, &strategies[name], true).unwrap()
        else {
            panic!("uncut")
        };
        assert_eq!(text.matches('z').count(), expected);
        assert!(text.contains("asset cat chat-asset:3 | head"));
        assert!(!text.contains("spool/"));
        assert!(text.len() < expected + 400);
    }
}
