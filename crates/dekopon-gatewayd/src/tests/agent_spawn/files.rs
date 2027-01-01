use super::*;
use crate::children::tests::{scope_of, task};
use dekopon_broker_protocol::{Arg, Streams};
use dekopon_test_support::BrokerFixture;
use std::io::Write as _;

const PICTURE: &[u8] = b"\x89PNG\r\n\x1a\nmoon";
const DRAW: &str = "dekopon agent spawn --model local-qwen Draw";

fn parent_broker(directory: &Path, live: Arc<LiveCalls>, children: Children) -> BrokerFixture {
    BrokerFixture::scripted(directory, move |request, mut fds| {
        if let BrokerRequest::Capabilities { .. } = &request.request {
            return Some(plain_response(ResponseEnvelope::chat_capabilities(
                [ACTION, "asset.stat", "asset.send"]
                    .map(capability)
                    .to_vec(),
                vec!["asset".into(), "dekopon".into()],
                BTreeMap::new(),
                Some("alice".parse().unwrap()),
            )));
        }
        let BrokerRequest::Run {
            word,
            argv,
            assets,
            attestation: Some(claim),
            invocation,
            streams,
            ..
        } = &request.request
        else {
            panic!("{:?}", request.request)
        };
        let streams = Streams::split_from(&mut fds, *streams).unwrap();
        let mut out = fs::File::from(streams.stdout);
        if word == "dekopon" {
            assert_eq!(
                *argv,
                ["agent", "spawn", "--model", "local-qwen", "Draw"]
                    .map(|word| Arg::Text(word.into()))
            );
            let parent = live.parent(&scope_of(claim, "alice", invocation)).unwrap();
            let line = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(children.run(
                    parent,
                    "local-qwen",
                    task("Draw"),
                ))
            })
            .unwrap();
            writeln!(out, "{line}").unwrap();
            return Some(plain_response(invoked(ACTION, json!({}))));
        }
        assert_eq!(word, "asset");
        let [Arg::Text(command), Arg::Asset(_)] = argv.as_slice() else {
            panic!("{argv:?}")
        };
        let [row] = assets.as_slice() else {
            panic!("{assets:?}")
        };
        assert_eq!(row.id, 1);
        assert_eq!(row.content_type, "image/png");
        assert_eq!(row.bytes, Some(PICTURE.len() as u64));
        assert!(!row.sent);
        if command == "stat" {
            writeln!(out, "{} {}", row.content_type, row.bytes.unwrap()).unwrap();
            return Some(plain_response(invoked("asset.stat", json!({}))));
        }
        assert_eq!(command, "send");
        dekopon_test_support::next_broker_reply(
            request,
            &mut VecDeque::from([
                plain_response(invoked("asset.send", json!({}))),
                queued_response(row.id),
            ]),
        )
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_can_inspect_and_send_its_subagents_picture() {
    picture(DRAW, Read::Now).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_picture_from_a_subagents_own_job_returns_with_its_answer() {
    for spawn in [DRAW, &format!("{DRAW} & wait")] {
        picture(spawn, Read::AfterHelperWait).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_for_a_job_returns_its_subagents_picture() {
    picture(&format!("{DRAW} & wait"), Read::Now).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_turn_can_inspect_and_send_a_job_subagents_picture() {
    picture(&format!("{DRAW} &"), Read::Later).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_reports_why_its_subagents_picture_is_unavailable() {
    picture(&format!("{DRAW} & wait"), Read::Reclaimed).await;
}

#[derive(PartialEq)]
enum Read {
    Now,
    AfterHelperWait,
    Later,
    Reclaimed,
}

fn drawing(background: bool) -> (Arc<ModelScript>, Vec<dekopon_test_support::Reply>) {
    let mut replies = vec![plain_response(probe_listing())];
    let command = if background {
        replies.push(plain_response(probe_listing()));
        "probe upper --text moon & wait"
    } else {
        "probe upper --text moon"
    };
    replies.extend([
        plain_response(upper_proposal("moon")),
        asset_response(PICTURE, "image/png"),
    ]);
    let helper = ModelScript::new([script_call(command), answer("Drawn.")]);
    (helper, replies)
}

async fn picture(spawn: &str, read: Read) {
    let (later, reclaimed) = match read {
        Read::Now | Read::AfterHelperWait => (false, false),
        Read::Later => (true, false),
        Read::Reclaimed => (true, true),
    };
    let directory = temporary();
    let child_dir = temporary();
    let (helper, replies) = drawing(read == Read::AfterHelperWait);
    let (endpoint, mut observed) = stub_broker_assets(child_dir.path(), replies).await;
    let mut turns = vec![script_call(spawn)];
    if later {
        turns.extend([answer("Ready."), script_call("jobs --result 1")]);
    }
    let index = turns.len();
    if !reclaimed {
        turns.push(script_call(
            "asset stat chat-asset:1 && asset send chat-asset:1",
        ));
    }
    turns.push(answer("Done."));
    let writer = ModelScript::new(turns);
    let mut runner = runner_with(
        endpoint,
        Arc::new(Models {
            writer: Arc::new(Arc::clone(&writer)),
            reviewer: Arc::new(Arc::clone(&helper)),
        }),
        4,
    );
    if reclaimed {
        Arc::get_mut(&mut runner).unwrap().assets =
            Arc::new(AssetStore::with_retention(1, Duration::from_secs(60), 1));
    }
    let calls = Arc::new(LiveCalls::default());
    let children = Children::new(Arc::clone(&calls), &runner);
    let mut broker = parent_broker(directory.path(), Arc::clone(&calls), children);
    Arc::get_mut(&mut runner).unwrap().broker.socket_path = broker.socket().to_owned();
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let mut bound = route(&routes, "writer");
    bound.limits.max_steps = 10;
    bound.limits.max_capability_calls = 10;
    let driver = Arc::new(RecordingDriver::default().capturing_images());
    for text in ["Draw", "Send it"]
        .into_iter()
        .take(if later { 2 } else { 1 })
    {
        let mut inbound = message_from(SUBJECT, text);
        inbound.conversation = direct("second");
        run_session_serving(
            Arc::clone(&runner),
            bound.clone(),
            (inbound, Default::default()),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            generation.load().serving(Some(&calls)),
            |_, _| None,
        )
        .await;
        if read == Read::Later && text == "Draw" {
            yield_until("detached job finished", || {
                runner.jobs.activity().running == 0
            })
            .await;
        }
    }
    runner.thread_owner.drain().await;
    let receipt = tool_message(&helper, 1);
    assert!(receipt.contains("goes back with your answer"), "{receipt}");
    let mut runs = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run {
            word,
            sends_remaining,
            ..
        } = request.request
        {
            runs.push((word, sends_remaining));
        }
    }
    assert_eq!(runs, [("probe".to_owned(), 0)]);
    let result = tool_message(&writer, index);
    assert!(result.contains("Drawn."), "{result}");
    if later {
        let job: Value =
            serde_json::from_str(result.lines().find(|line| line.starts_with('{')).unwrap())
                .unwrap();
        if reclaimed {
            let reason = dekopon_model::asset::BlobError::Reclaimed;
            assert_eq!(job["assets"], json!([]));
            assert_eq!(
                job["asset_errors"],
                json!([format!("job asset 1: {reason}")])
            );
            assert!(tool_message(&writer, 1).contains(&format!("asset 1: {reason}")));
            assert!(!result.contains("chat-asset:"));
            return;
        }
        assert_eq!(job["assets"], json!(["chat-asset:1"]));
    }
    assert_eq!(result.matches("chat-asset:").count(), 1, "{result}");
    assert!(result.contains("chat-asset:1"), "{result}");
    let sent = tool_message(&writer, index + 1);
    assert!(
        sent.contains("image/png 12") && sent.ends_with("[exit code: 0]"),
        "{sent}"
    );
    assert_eq!(*driver.delivered.as_ref().unwrap().lock(), [PICTURE]);
    assert_eq!(
        broker
            .recorded()
            .iter()
            .filter(|request| matches!(request.request, BrokerRequest::Run { .. }))
            .count(),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_after_spawn_in_the_same_script_keeps_the_subagents_picture() {
    let directory = temporary();
    let root = directory.path();
    let child_dir = temporary();
    let (helper, replies) = drawing(false);
    let (endpoint, _) = stub_broker_assets(child_dir.path(), replies).await;
    let writer = ModelScript::new([script_call(&format!(
        "{DRAW}; asset stat chat-asset:1; sleep 60"
    ))]);
    let models = Arc::new(Models {
        writer: Arc::new(writer),
        reviewer: Arc::new(helper),
    });
    let mut runner = journaled_runner(endpoint, models, &root.join("journal"));
    let open = || {
        AssetStore::new(1, Duration::from_secs(60))
            .with_storage(&root.join("assets"))
            .unwrap()
    };
    let calls = Arc::new(LiveCalls::default());
    let children = Children::new(Arc::clone(&calls), &runner);
    let mut broker = parent_broker(root, Arc::clone(&calls), children);
    let session = Arc::get_mut(&mut runner).unwrap();
    session.broker.socket_path = broker.socket().to_owned();
    session.assets = Arc::new(open());
    session.running = crate::session::Folder::new(Some(durable_store(root)));
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let mut bound = route(&routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    bound.limits.max_capability_calls = 10;
    let mut inbound = message_from(SUBJECT, "Draw");
    inbound.conversation = direct("second");
    let turn = run_session_serving(
        Arc::clone(&runner),
        bound.clone(),
        (inbound, Default::default()),
        Arc::new(RecordingDriver::default()),
        generation.load().serving(Some(&calls)),
        |_, _| None,
    );
    let (_, cut) = tokio::join!(turn, async {
        loop {
            if let BrokerRequest::Run { word, .. } = broker.request().await.request
                && word == "asset"
            {
                break;
            }
        }
        let cut = running_rows(&root.join("state"));
        runner.running.leave_files();
        assert!(runner.gate.stop_for_shutdown().is_empty());
        cut
    });
    runner.thread_owner.drain().await;
    let endpoint = runner.broker.clone();
    drop(runner);
    let restart = temporary();
    let store = durable_store(restart.path());
    assert_eq!(cut.len(), 1);
    for (name, lines) in cut {
        put_running(&store, &name, &lines);
    }
    let send = ModelScript::new([script_call("asset send chat-asset:1"), answer("Sent.")]);
    let mut restarted = journaled_runner(endpoint, Arc::new(send), &restart.path().join("journal"));
    let session = Arc::get_mut(&mut restarted).unwrap();
    session.assets = Arc::new(open());
    session.running = crate::session::Folder::new(Some(store));
    let journal = session.journal.as_deref().unwrap();
    crate::session::Start {
        assets: &session.assets,
        histories: &crate::children::Histories::default(),
        folder: &session.running,
        journal: Some(journal),
        follow: None,
        routes: &RoutingTable::default(),
        now: SystemTime::now(),
    }
    .recover(&BTreeMap::new())
    .unwrap();
    session.assets.attach_journal(journal).unwrap();
    assert_eq!(session.assets.retained_bytes(), PICTURE.len());
    let driver = Arc::new(RecordingDriver::default().capturing_images());
    let mut inbound = message_from(SUBJECT, "Send it");
    inbound.conversation = direct("second");
    run_session(
        Arc::clone(&restarted),
        bound,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    restarted.thread_owner.drain().await;
    assert_eq!(*driver.delivered.as_ref().unwrap().lock(), [PICTURE]);
}

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_helpers_return_only_their_own_files_or_the_reclamation_reason() {
    use crate::children::tests::{Fixture, claim};
    use dekopon_broker_protocol::ChatTransportKind;
    use dekopon_model::asset::BlobError;

    for budget in [2 * PICTURE.len(), PICTURE.len()] {
        let directory = temporary();
        let (broker, _) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(upper_proposal("moon")),
                asset_response(PICTURE, "image/png"),
                plain_response(probe_listing()),
                plain_response(upper_proposal("sun")),
                asset_response(b"\x89PNG\r\n\x1a\nsun", "image/png"),
                plain_response(probe_listing()),
            ],
        )
        .await;
        let models = InterruptibleModel::at_request(
            [
                script_call("probe upper --text moon"),
                script_call("probe upper --text sun"),
                answer(&"€".repeat(25_000)),
                answer("Moon."),
                answer("Just text."),
            ],
            2,
        );
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 2);
        let mut fixture = Fixture::new(false, vec![], 2).await;
        let access = AssetAccess::persistent(
            private_conversation_key("dev", "second", SUBJECT),
            1,
            Arc::new(asset::AssetFence::new()),
        );
        fixture.assets = Some(Arc::new(SessionAssets::new(
            Arc::new(AssetStore::with_retention(
                1,
                Duration::from_secs(60),
                budget,
            )),
            access,
            None,
            tokio::runtime::Handle::current(),
            asset::NativeInputs::ALL,
        )));
        let tree = fixture.tree(Duration::from_secs(30));
        let parent = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let children = Children::new(Arc::clone(&fixture.live), &runner);
        let draw = |prompt: &str| children.run(fixture.call(&parent), "local-qwen", task(prompt));
        let (moon, sun) = tokio::join!(draw("Moon"), async {
            models.wait_until_entered().await;
            let sun = draw("Sun").await;
            models.release();
            sun
        });
        let sun = sun.unwrap();
        assert!(sun.len() <= 65_536);
        assert!(
            sun.ends_with(
                "[gateway: the answer was cut at the size limit]\n[gateway: chat-asset:2]"
            )
        );
        let moon = moon.unwrap();
        if budget == PICTURE.len() {
            assert_eq!(
                moon,
                format!("Moon.\n[gateway: asset 1: {}]", BlobError::Reclaimed)
            );
        } else {
            assert_eq!(moon, "Moon.\n[gateway: chat-asset:1]");
        }
        assert_eq!(draw("Text").await.unwrap(), "Just text.");
        assert_eq!(
            models.prompt(4).last().unwrap().1,
            format!(
                "Text\n\n[gateway: your final answer goes back to the agent that started you; an answer over 65536 bytes is cut. {NO_FILES}]"
            )
        );
        runner.thread_owner.drain().await;
    }
}
