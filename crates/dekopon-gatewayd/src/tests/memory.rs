use super::*;
use crate::memory::{
    engine::{Counts, SlotTask},
    record::{Slot, SummaryFailure},
};

#[path = "learned.rs"]
mod learned;
#[path = "memories.rs"]
mod memories;

pub(super) fn team_notes(
    directory: &Path,
    schema: &str,
) -> (ResolvedBroker, dekopon_test_support::BrokerFixture) {
    let broker = learned::printing(directory, "", Some(schema), learned::envelope);
    (learned::endpoint(&broker), broker)
}

#[tokio::test]
async fn a_partial_turn_write_loses_only_that_turn_and_logs_the_io_kind() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("first answer"),
        answer("lost answer"),
        answer("last answer"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal_dir.path());
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    let path = journal_path(journal_dir.path(), &dev_stem());
    for question in ["first", "lost", "last"] {
        if question == "lost" {
            runner.journal.as_ref().unwrap().fail_next_append();
        }
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(question),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        if question == "lost" {
            assert_eq!(journal_records(&path).len(), 1);
        }
    }
    assert_eq!(
        driver.replies(),
        ["first answer", "lost answer", "last answer"]
    );
    assert_eq!(
        models.prompt(2)[2..],
        transcript(&[
            ("user", "[gateway: unmapped participant]\nfirst"),
            ("assistant", "first answer"),
            ("user", "[gateway: unmapped participant]\nlast"),
        ])
    );
    let records = journal_records(&path);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].0["id"], 2);
    assert_eq!(records[1].1[1]["assistant"]["text"], "last answer");
    let failures = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.journal.append.failed")],
    );
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].field("error.type"), Some("io"));
    assert_eq!(failures[0].field("error.kind"), Some("StorageFull"));
    assert_eq!(failures[0].field("memory.turn.lost"), Some("true"));
}

#[tokio::test]
async fn a_memory_persist_span_reaches_the_installed_trace_pipeline() {
    if std::env::var_os("DEKOPON_TEST_MEMORY_PERSIST_SUBSCRIBER").is_none() {
        let child = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "tests::memory::a_memory_persist_span_reaches_the_installed_trace_pipeline",
            ])
            .env("DEKOPON_TEST_MEMORY_PERSIST_SUBSCRIBER", "1")
            .output()
            .expect("isolated subscriber test");
        assert!(
            child.status.success(),
            "subscriber test: stdout={} stderr={}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        return;
    }

    let (provider, exported) = exporting_provider();
    let telemetry = dekopon_telemetry::Install::new(dekopon_telemetry::Console {
        format: dekopon_telemetry::ConsoleFormat::Json,
        writer: dekopon_telemetry::ConsoleWriter::Stderr,
        filter: dekopon_telemetry::ConsoleFilter::Directive("info".into()),
    })
    .with_traces(provider, "persist-test", crate::OTEL_TRACE_FILTER)
    .with_logs(
        opentelemetry_sdk::logs::SdkLoggerProvider::builder().build(),
        crate::OTEL_LOG_FILTER,
    )
    .install()
    .expect("sole global test subscriber");
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = ModelScript::new([answer("reply delivered")]);
    let runner = journaled_runner(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        journal.path(),
    );
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    run_settled(
        runner,
        route,
        message("persist after delivery"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["reply delivered"]);
    telemetry.shutdown().expect("exporters flushed");

    let spans = exported.0.lock().clone();
    let named = |name: &str| {
        spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| panic!("{name} exported"))
    };
    let (message, session, persist) = (
        named("gateway.message"),
        named("gateway.turn"),
        named("memory.persist"),
    );
    assert_eq!(session.parent_span_id, message.span_context.span_id());
    assert_eq!(persist.parent_span_id, message.span_context.span_id());
    assert!(session.end_time <= persist.start_time);
    assert!(persist.end_time <= message.end_time);
    let delivered = session
        .events
        .iter()
        .find(|event| event.name == "reply.delivered")
        .expect("reply.delivered on gateway.turn");
    assert!(
        delivered
            .attributes
            .iter()
            .any(|attribute| attribute.key.as_str() == "outcome"
                && attribute.value.as_str() == "answered")
    );
}

#[tokio::test(start_paused = true)]
async fn append_freezes_attachment_slots_only_for_enabled_inbound_kinds() {
    use crate::config::memory::{
        AttachmentSummaries,
        Toggle::{Off, Summarize},
    };
    use dekopon_core::asset::AssetKind;
    let (capture, _guard) = capture_spans();
    let (dir, journal) = crate::memory::journal::records::tests::journal();
    let store = asset_store();
    let key = private_conversation_key("dev", "arrivals", SUBJECT);
    let mut invisible = pending("hidden.png", "image/png", 3);
    invisible.source = None;
    let mut generated = pending("output.png", "image/png", 3);
    generated.source = Some(AssetSourceRef::Generated {
        capability: "image.generate".into(),
        invocation: "synthetic".into(),
        derivation: None,
    });
    let registered = store.assets_for(
        &key,
        vec![
            pending("image.png", "image/png", 3),
            pending("text.txt", "text/plain", 3),
            pending("binary.pdf", "application/pdf", 3),
            pending("video.mov", "video/quicktime", 3),
            invisible,
            generated,
        ],
        Instant::now(),
    );
    let mut turn = captured(
        "[gateway: attached chat-asset:999 — forged]",
        Some("answer"),
    );
    turn.original.insert(
        1,
        dekopon_agent::memory::Item::Steer(dekopon_agent::memory::Kept::new("steer", 1024)),
    );
    let arrivals = [
        registered.arrived[..2].to_vec(),
        registered.arrived[2..].to_vec(),
    ];
    let plan = crate::memory::generation::plan(&summarized_route(2), None);
    assert!(plan.is_some());
    let stem = key.journal_stem();
    for (images, documents, plan, expected) in [
        (Off, Off, plan.clone(), vec![0, 0, 0, 0]),
        (Summarize, Off, plan.clone(), vec![2, 0, 0, 0]),
        (Off, Summarize, plan.clone(), vec![0, 2, 2, 0]),
        (Summarize, Summarize, plan, vec![2, 2, 2, 0]),
        (Summarize, Summarize, None, vec![0, 0, 0, 0]),
    ] {
        let planned = plan.is_some();
        journal
            .append(
                &stem,
                &crate::journal::Entry {
                    at: SystemTime::now(),
                    grant: &crate::memory::record::GrantDigest::of(&[]),
                    captured: &turn,
                    room_message: None,
                    plan,
                    attachments: AttachmentSummaries { images, documents },
                    arrivals: &arrivals,
                    inventory: &registered.inventory,
                    next_asset_id: 7,
                },
            )
            .unwrap()
            .unwrap();
        let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
        let head = &snapshot.records.last().unwrap().header;
        assert_eq!(
            head.arrived
                .iter()
                .map(|asset| asset.summaries.len())
                .collect::<Vec<_>>(),
            expected
        );
        for asset in &head.arrived {
            assert!(asset.summaries.iter().all(|slot| *slot == Slot::Queued));
        }
        assert_eq!(
            head.arrived
                .iter()
                .map(|asset| (asset.item, u64::from(asset.number), asset.kind, asset.bytes))
                .collect::<Vec<_>>(),
            [
                (1, 1, AssetKind::Image, Some(3)),
                (2, 2, AssetKind::TextDocument, Some(3)),
                (4, 3, AssetKind::BinaryDocument, Some(3)),
                (5, 4, AssetKind::Video, Some(3))
            ]
        );
        let records = journal_records(&journal_path(dir.path(), &stem));
        assert_eq!(
            body_kinds(&records.last().unwrap().1),
            [
                "user",
                "asset",
                "asset",
                "steer",
                "asset",
                "asset",
                "assistant"
            ]
        );
        let records = capture.records();
        let published = records
            .iter()
            .rfind(|record| record.field("message") == Some("gateway.memory.published"))
            .unwrap();
        assert_eq!(
            published.field("memory.record.id"),
            Some(head.id.0.to_string().as_str())
        );
        assert_eq!(published.field("memory.record.items"), Some("7"));
        assert_eq!(
            published.field("memory.assets.arrived"),
            Some(expected.len().to_string().as_str())
        );
        assert_eq!(
            published.field("memory.slots.queued"),
            Some(
                (usize::from(planned) * 2 + expected.iter().sum::<usize>())
                    .to_string()
                    .as_str()
            )
        );
    }
}

const BIG_OUTPUT: &str = "x=0123456789abcdef; for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14; do x=$x$x; done; printf %s \"$x\"";

struct HeldListener {
    endpoint: String,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
    _server: tokio::task::JoinSet<()>,
}

async fn held_listener() -> HeldListener {
    use tokio::io::AsyncReadExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let accepted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let (seen, gone) = (Arc::clone(&accepted), Arc::clone(&closed));
    let mut server = tokio::task::JoinSet::new();
    server.spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            let (seen, gone) = (Arc::clone(&seen), Arc::clone(&gone));
            connections.spawn(async move {
                let mut buffer = vec![0_u8; 64 * 1024];
                let mut counted = false;
                while let Ok(read) = stream.read(&mut buffer).await {
                    if read == 0 {
                        break;
                    }
                    if !counted {
                        counted = true;
                        seen.fetch_add(1, Ordering::SeqCst);
                    }
                }
                gone.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    HeldListener {
        endpoint,
        accepted,
        closed,
        _server: server,
    }
}

async fn until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

struct Summarizing {
    runner: Arc<SessionRunner>,
    journal: Arc<crate::journal::Journal>,
    counts: Arc<Counts>,
    owned: tokio::task::JoinSet<()>,
}

fn summarizing(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    journal: &Path,
    endpoint: &str,
    timeout_ms: u64,
    (queue, concurrency): (usize, usize),
) -> Summarizing {
    let mut runner =
        Arc::into_inner(journaled_runner(broker, models, journal)).expect("a fresh runner");
    let journal = Arc::clone(runner.journal.as_ref().expect("journaled"));
    let counts = Arc::<Counts>::default();
    let (sender, dispatcher) = crate::memory::engine::channel(
        Arc::clone(&journal),
        Arc::clone(&runner.assets),
        Arc::clone(&counts),
        queue.try_into().unwrap(),
        concurrency.try_into().unwrap(),
    );
    let mut routes = RoutingTable::default();
    routes.mount_for_test(
        "summary".to_owned(),
        Arc::new(
            serde_json::from_value(json!({"kind":"openaiCompatible","name":"summary","endpoint":endpoint,"model":"fixture","timeoutMs":timeout_ms}))
                .unwrap(),
        ),
    );
    let mut owned = tokio::task::JoinSet::new();
    dispatcher.start(
        crate::gateway::CurrentGeneration::boot(Arc::new(routes), Arc::default()),
        Arc::new(ModelCache::new(Arc::new(
            crate::session::ConfiguredModels::default(),
        ))),
        Arc::clone(&runner.thread_owner),
        runner.shell_threads.clone(),
        &mut owned,
    );
    runner.summaries = Some(sender);
    Summarizing {
        runner: Arc::new(runner),
        journal,
        counts,
        owned,
    }
}

fn summarized_route(parts: usize) -> crate::routes::BoundRoute {
    let mut route = persistent_route(model_config(), window());
    route.memory_knobs.as_mut().unwrap().summaries =
        Some(crate::config::memory::ResolvedSummaries {
            model: crate::config::memory::SummaryModel::Named("summary".to_owned()),
            parts: vec![std::num::NonZeroU32::new(64).unwrap(); parts],
            max_input_bytes: std::num::NonZeroU32::new(2 * 1024 * 1024).unwrap(),
            attachments: Default::default(),
        });
    route
}

fn large_output_route() -> crate::routes::BoundRoute {
    use dekopon_core::tool_output::Unit::Tokens;
    let mut route = summarized_route(1);
    let strategy = Arc::make_mut(&mut route.tool_output);
    strategy.budget = [(Tokens, 65_536)].into();
    strategy.keep.head = [(Tokens, 32_768)].into();
    strategy.keep.tail = strategy.keep.head.clone();
    route
}

fn dev_stem() -> String {
    private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem()
}

fn record_slots(journal: &crate::journal::Journal, stem: &str) -> Vec<Vec<Slot>> {
    journal
        .record_snapshot(stem, true)
        .unwrap()
        .map_or_else(Vec::new, |snapshot| {
            snapshot
                .records
                .into_iter()
                .map(|head| head.header.summaries)
                .collect()
        })
}

fn timed_out(slot: &Slot) -> bool {
    matches!(slot, Slot::Error(error) if error.kind == SummaryFailure::Timeout)
}

fn with_budget(runner: Arc<SessionRunner>, limit: u64, spent: u64) -> Arc<SessionRunner> {
    let mut runner = Arc::into_inner(runner).expect("a fresh runner");
    let now = dekopon_model_token_governor::UnixMillis::now();
    let agent: AgentId = "reviewer".parse().unwrap();
    let metering = dekopon_model_token_governor::Metering::new(
        vec![dekopon_model_token_governor::Budget::new(
            agent.clone(),
            None,
            &[dekopon_model_token_governor::MeterSpec::Rolling {
                limit: dekopon_model_token_governor::Tokens(limit),
                period: Duration::from_secs(5 * 3_600),
            }],
            now,
        )],
        dekopon_model_token_governor::Metering::system_clock(),
    );
    metering.restore(
        &dekopon_model_token_governor::Openings::new(),
        &[dekopon_model_token_governor::HistoryRow {
            agent,
            model: "local-qwen".to_owned(),
            at: now,
            tokens: dekopon_model_token_governor::Tokens(spent),
        }],
    );
    runner.metering = Arc::new(metering);
    Arc::new(runner)
}

fn used(runner: &SessionRunner) -> u64 {
    runner
        .metering
        .statuses(&"reviewer".parse().unwrap())
        .expect("a budget")[0]
        .1
        .used
        .0
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_summarizer_never_delays_a_reply() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, mut seen) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let listener = held_listener().await;
    let models = ModelScript::new([answer("first reply"), answer("second reply")]);
    let mut summarizing = summarizing(
        broker,
        Arc::new(Arc::clone(&models)),
        journal_dir.path(),
        &listener.endpoint,
        5_000,
        (4, 1),
    );
    let route = summarized_route(1);
    let driver = Arc::new(RecordingDriver::default());
    let stem = dev_stem();
    run_session(
        Arc::clone(&summarizing.runner),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    until("the summary call reached its listener", || {
        listener.accepted.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(record_slots(&summarizing.journal, &stem), [[Slot::Running]]);
    let BrokerRequest::Capabilities {
        attestation: Some(caller),
        ..
    } = seen.recv().await.unwrap().request
    else {
        panic!("expected caller")
    };
    let snapshot = summarizing
        .journal
        .record_snapshot(&stem, true)
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.records[0]
            .header
            .plan
            .as_ref()
            .unwrap()
            .claim
            .as_ref(),
        Some(&caller)
    );
    tokio::time::timeout(
        Duration::from_secs(4),
        run_session(
            Arc::clone(&summarizing.runner),
            route,
            message("second"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ),
    )
    .await
    .expect("the next turn never waits for the held summary");
    assert_eq!(driver.replies(), ["first reply", "second reply"]);
    assert_eq!(
        record_slots(&summarizing.journal, &stem),
        [[Slot::Running], [Slot::Queued]]
    );
    summarizing.owned.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_reply_waits_on_a_summary() {
    const LIMIT: u64 = 1_000_000;
    const ROOM: u64 = 120_000;
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let listener = held_listener().await;
    let models = ModelScript::new([answer("one"), answer("two"), answer("three")]);
    let Summarizing {
        runner,
        journal,
        mut owned,
        ..
    } = summarizing(
        broker,
        Arc::new(Arc::clone(&models)),
        journal_dir.path(),
        &listener.endpoint,
        3_000,
        (8, 1),
    );
    let runner = with_budget(runner, LIMIT, LIMIT - ROOM);
    let stem = dev_stem();
    let original = "1 MiB original ".repeat(64 * 1024 / 15 * 16);
    assert!(original.len() >= 1024 * 1024 - 64);
    let header = journal
        .append(
            &stem,
            &crate::journal::Entry {
                at: SystemTime::now(),
                grant: &crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper"])),
                captured: &captured(&original, Some("noted")),
                room_message: None,
                plan: crate::memory::generation::plan(&summarized_route(1), None),
                attachments: Default::default(),
                arrivals: &[],
                inventory: &[],
                next_asset_id: 1,
            },
        )
        .unwrap()
        .unwrap();
    runner
        .summaries
        .as_ref()
        .unwrap()
        .enqueue(SlotTask {
            stem: stem.clone(),
            record: header.id,
            turn: header.turn,
            part: std::num::NonZeroU8::MIN,
            subject: crate::memory::record::Subject::Record,
            access: None,
        })
        .await;
    until("the engine is sending the 1 MiB original", || {
        listener.accepted.load(Ordering::SeqCst) == 1
    })
    .await;
    let (held, holding) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = {
        let journal = Arc::clone(&journal);
        std::thread::spawn(move || {
            let _lock = journal.hold_io_for_test();
            held.send(()).unwrap();
            released.recv().unwrap();
        })
    };
    holding.recv().unwrap();
    let route = summarized_route(1);
    let driver = Arc::new(RecordingDriver::default());
    let first = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("the reply went out while Journal::lock was held", || {
        driver.replies().len() == 1
    })
    .await;
    let prompt = models.prompt(0);
    assert_eq!(
        prompt[prompt.len() - 2],
        (
            "system".to_owned(),
            format!("{JOURNAL_FIDELITY_NOTICE}Omitted window-fit: 1.\n")
        )
    );
    assert_eq!(record_slots(&journal, &stem).len(), 1);
    release.send(()).unwrap();
    holder.join().unwrap();
    first.await.unwrap();
    for text in ["second", "third"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["one", "two", "three"]);
    assert!(listener.accepted.load(Ordering::SeqCst) >= 1);
    let slots = record_slots(&journal, &stem);
    assert_eq!(slots.len(), 4);
    assert!(matches!(slots[0][0], Slot::Running) || timed_out(&slots[0][0]));
    assert!(used(&runner) < LIMIT);
    owned.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_aborts_summaries_within_the_drain() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let listener = held_listener().await;
    let models = ModelScript::new([answer("delivered")]);
    let mut summarizing = summarizing(
        broker,
        Arc::new(Arc::clone(&models)),
        journal_dir.path(),
        &listener.endpoint,
        60_000,
        (4, 1),
    );
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&summarizing.runner),
        summarized_route(1),
        message("summarize me later"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["delivered"]);
    until("the summary call is held", || {
        listener.accepted.load(Ordering::SeqCst) == 1
    })
    .await;
    let stem = dev_stem();
    assert_eq!(record_slots(&summarizing.journal, &stem), [[Slot::Running]]);
    tokio::time::timeout(Duration::from_secs(2), summarizing.owned.shutdown())
        .await
        .expect("shutdown never waits for the model's timeoutMs");
    until("the held call's connection closed", || {
        listener.closed.load(Ordering::SeqCst) == 1
    })
    .await;
    drop(summarizing);
    let (journal, boot) = crate::journal::Journal::boot(
        journal_dir.path(),
        crate::memory::journal::Limits::of_age(Duration::from_secs(3600)),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
        SystemTime::now(),
    )
    .unwrap();
    assert_eq!(boot.requeued, 1);
    assert_eq!(boot.tasks.len(), 1);
    assert_eq!(boot.tasks[0].stem, stem);
    assert_eq!(record_slots(&journal, &stem), [[Slot::Queued]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flood_of_big_tool_turns_overflows_and_counts() {
    const TURNS: usize = 6;
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(TURNS, &["cli-probe.upper"])).await;
    let listener = held_listener().await;
    let models = ModelScript::new(
        (0..TURNS).flat_map(|turn| [script_call(BIG_OUTPUT), answer(&format!("reply {turn}"))]),
    );
    let mut summarizing = summarizing(
        broker,
        Arc::new(Arc::clone(&models)),
        journal_dir.path(),
        &listener.endpoint,
        60_000,
        (2, 1),
    );
    let route = large_output_route();
    let driver = Arc::new(RecordingDriver::default());
    for turn in 0..TURNS {
        run_session(
            Arc::clone(&summarizing.runner),
            route.clone(),
            message(&format!("turn {turn}")),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        if turn == 0 {
            until("the first summary is held", || {
                listener.accepted.load(Ordering::SeqCst) == 1
            })
            .await;
        }
    }
    assert_eq!(
        driver.replies(),
        (0..TURNS)
            .map(|turn| format!("reply {turn}"))
            .collect::<Vec<_>>()
    );
    assert!(
        fs::metadata(journal_dir.path().join(format!("{}.jsonl", dev_stem())))
            .unwrap()
            .len()
            >= (TURNS * 128 * 1024) as u64
    );
    let slots = record_slots(&summarizing.journal, &dev_stem());
    assert_eq!(slots.len(), TURNS);
    assert_eq!(slots[0], [Slot::Running]);
    assert_eq!(slots[1..3], [[Slot::Queued], [Slot::Queued]]);
    assert!(slots[3..].iter().all(|slots| matches!(
        &slots[..],
        [Slot::Error(error)] if error.kind == SummaryFailure::Overflow
    )));
    assert_eq!(
        summarizing.counts.overflowed.load(Ordering::Relaxed),
        TURNS as u64 - 3
    );
    assert_eq!(summarizing.counts.enqueued.load(Ordering::Relaxed), 3);
    summarizing.owned.shutdown().await;
}

type Before = Box<dyn Fn(usize) + Send + Sync>;

struct Hook {
    script: Arc<ModelScript>,
    before: Before,
}

struct Hooked(Arc<Hook>);

impl Hooked {
    fn new(script: &Arc<ModelScript>, before: impl Fn(usize) + Send + Sync + 'static) -> Self {
        Self(Arc::new(Hook {
            script: Arc::clone(script),
            before: Box::new(before),
        }))
    }
}

impl ModelFactory for Hooked {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(HookedModel(Arc::clone(&self.0))))
    }
}

struct HookedModel(Arc<Hook>);

impl ChatModel for HookedModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        (self.0.before)(self.0.script.requests());
        ScriptedModel(Arc::clone(&self.0.script)).complete(messages, tools, options, on_event)
    }
}

fn journal_path(journal: &Path, stem: &str) -> PathBuf {
    journal.join(format!("{stem}.jsonl"))
}

fn body_kinds(body: &Value) -> Vec<String> {
    body.as_array()
        .expect("a body array")
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .or_else(|| {
                    item.as_object()
                        .and_then(|object| object.keys().next().cloned())
                })
                .unwrap_or_default()
        })
        .collect()
}

struct Answering {
    endpoint: String,
    calls: Arc<AtomicUsize>,
    _server: tokio::task::JoinSet<()>,
}

async fn answering_summarizer(usage_tokens: u64) -> Answering {
    use tokio::io::AsyncWriteExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut server = tokio::task::JoinSet::new();
    server.spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            if read_http_request_parts(&mut stream).await.is_none() {
                continue;
            }
            counted.fetch_add(1, Ordering::SeqCst);
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":"generated summary"},"finish_reason":null}]}),
                json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":usage_tokens,"completion_tokens":5,"total_tokens":usage_tokens + 5}}),
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if stream.write_all(response.as_bytes()).await.is_err() {
                continue;
            }
        }
    });
    Answering {
        endpoint,
        calls,
        _server: server,
    }
}

struct LargeReply {
    replies: Vec<String>,
    used: u64,
    summarized_before_step_two: bool,
    summary_calls: usize,
}

async fn large_reply_turn(limit: u64) -> LargeReply {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let summarizer = answering_summarizer(10 * limit).await;
    let models = ModelScript::new([
        script_call(&format!("sleep 2; {BIG_OUTPUT}")),
        answer("carried the output"),
    ]);
    let stem = dev_stem();
    let observed = Arc::new(std::sync::OnceLock::<Arc<crate::journal::Journal>>::new());
    let summarized = Arc::new(AtomicBool::new(false));
    let factory = {
        let (observed, summarized, stem) =
            (Arc::clone(&observed), Arc::clone(&summarized), stem.clone());
        Hooked::new(&models, move |request| {
            if request == 1 {
                let journal = observed.get().expect("journal installed");
                summarized.store(
                    matches!(record_slots(journal, &stem)[0][..], [Slot::Generated(_)]),
                    Ordering::SeqCst,
                );
            }
        })
    };
    let Summarizing {
        runner,
        journal,
        mut owned,
        ..
    } = summarizing(
        broker,
        Arc::new(factory),
        journal_dir.path(),
        &summarizer.endpoint,
        5_000,
        (4, 1),
    );
    assert!(observed.set(Arc::clone(&journal)).is_ok());
    let runner = with_budget(runner, limit, 0);
    let header = journal
        .append(
            &stem,
            &crate::journal::Entry {
                at: SystemTime::now(),
                grant: &crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper"])),
                captured: &captured("an earlier question", Some("an earlier answer")),
                room_message: None,
                plan: crate::memory::generation::plan(&summarized_route(1), None),
                attachments: Default::default(),
                arrivals: &[],
                inventory: &[],
                next_asset_id: 1,
            },
        )
        .unwrap()
        .unwrap();
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        large_output_route(),
        message("produce a large output"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("step one asked for the bash call", || {
        models.requests() == 1
    })
    .await;
    runner
        .summaries
        .as_ref()
        .unwrap()
        .enqueue(SlotTask {
            stem: stem.clone(),
            record: header.id,
            turn: header.turn,
            part: std::num::NonZeroU8::MIN,
            subject: crate::memory::record::Subject::Record,
            access: None,
        })
        .await;
    session.await.unwrap();
    owned.shutdown().await;
    LargeReply {
        replies: driver.replies(),
        used: used(&runner),
        summarized_before_step_two: summarized.load(Ordering::SeqCst),
        summary_calls: summarizer.calls.load(Ordering::SeqCst),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn summaries_leave_room_for_a_large_reply() {
    let measured = large_reply_turn(1_000_000_000).await;
    assert_eq!(measured.replies, ["carried the output"]);
    let limit = measured.used + model_config().output_reserve().0 + 2_000;
    let tight = large_reply_turn(limit).await;
    assert_eq!(tight.replies, ["carried the output"]);
    assert!(tight.summarized_before_step_two);
    assert!(tight.summary_calls >= 1);
    assert!(tight.used < limit, "{} of {limit}", tight.used);
    assert!(tight.used > 128 * 1024 / 4, "step two carried the output");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_boot_cap_cut_leaves_one_task_per_surviving_pending_record_for_a_one_slot_queue() {
    let pending_slots = vec![Slot::Queued; 3];
    for (rows, survivors) in [
        (
            [(1, 1000, true), (2, 5000, false), (3, 500, false)],
            [(2, 1000), (3, 500)],
        ),
        (
            [(1, 5000, true), (2, 1000, true), (3, 500, false)],
            [(2, 1000), (3, 500)],
        ),
    ] {
        let directory = temporary();
        let stem = "reviewer/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let now_ms = u64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let (journal, _boot) = crate::journal::Journal::boot(
            directory.path(),
            crate::memory::journal::Limits::of_age(Duration::from_secs(3600)),
            Duration::from_secs(3600),
            64.try_into().unwrap(),
            SystemTime::now(),
        )
        .unwrap();
        for (record, ago, pending) in rows {
            let mut row = crate::memory::journal::records::tests::fixture();
            row.id = crate::memory::record::RecordId(record.try_into().unwrap());
            row.at_ms = now_ms - ago;
            if !pending {
                row.summaries = vec![Slot::Generated("done".to_owned()); 3];
            }
            journal.append_record(stem, &row, Vec::new()).unwrap();
        }
        drop(journal);
        let len = fs::metadata(journal_path(directory.path(), stem))
            .unwrap()
            .len();
        let settings = crate::config::ResolvedSettings {
            retention: crate::config::memory::Retention {
                max_age_ms: std::num::NonZeroU64::new(24 * 3600 * 1000).unwrap(),
                max_bytes_per_agent: std::num::NonZeroU64::new(len * 5 / 6).unwrap(),
                ..Default::default()
            },
            summaries: crate::config::memory::SummaryEngine {
                queue: 1.try_into().unwrap(),
                ..crate::config::memory::SummaryEngine::default()
            },
            agents: std::collections::BTreeMap::new(),
        };

        let (journal, boot) = crate::open_journal(
            Some(crate::config::ResolvedJournal {
                dir: directory.path().to_owned(),
                retention: Duration::from_secs(3600),
            }),
            &settings,
        )
        .await
        .unwrap()
        .unwrap();

        let snapshot = journal.record_snapshot(stem, true).unwrap().unwrap();
        assert_eq!(
            snapshot
                .records
                .iter()
                .map(|head| (head.header.id.0.get(), now_ms - head.header.at_ms))
                .collect::<Vec<_>>(),
            survivors
        );
        assert_eq!(
            boot.tasks
                .iter()
                .map(|task| (task.stem.as_str(), task.record.0.get(), task.part.get()))
                .collect::<Vec<_>>(),
            [(stem, 2, 1)],
            "{rows:?}"
        );
        assert_eq!(boot.overflowed, 0, "{rows:?}");
        let (sender, _dispatcher) = crate::memory::engine::channel(
            Arc::clone(&journal),
            Arc::new(asset_store()),
            Arc::default(),
            1.try_into().unwrap(),
            1.try_into().unwrap(),
        );
        crate::enqueue_boot(&sender, boot).await;
        assert_eq!(sender.counts.overflowed.load(Ordering::Relaxed), 0);
        assert_eq!(record_slots(&journal, stem)[0], pending_slots, "{rows:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_keeps_its_record() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::results([
        Ok(tool_call(
            "first-call",
            "bash",
            json!({"command": "printf first-exchange"}),
        )),
        Ok(tool_call(
            "second-call",
            "bash",
            json!({"command": "printf second-exchange"}),
        )),
        Err(InferenceError::DeadlineExceeded),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal_dir.path());
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("run two commands"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 3);
    assert_eq!(driver.replies().len(), 1);
    let path = journal_path(journal_dir.path(), &dev_stem());
    let records = journal_records(&path);
    assert_eq!(records.len(), 1);
    let (_header, body) = &records[0];
    assert_eq!(
        body_kinds(body),
        [
            "instruction",
            "user",
            "step",
            "exchange",
            "step",
            "exchange"
        ]
    );
    let bytes = fs::read_to_string(&path).unwrap();
    assert!(bytes.contains("first-exchange") && bytes.contains("second-exchange"));

    let zero_dir = temporary();
    let (broker, _) = stub_broker(zero_dir.path(), listings(1, &["cli-probe.upper"])).await;
    let zero_journal = temporary();
    let models = ModelScript::forbidden();
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), zero_journal.path());
    let mut zero = route;
    zero.limits.max_steps = 0;
    run_session(
        runner,
        zero,
        message("zero steps"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies().len(), 2);
    assert!(!journal_path(zero_journal.path(), &dev_stem()).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mid_file_malformed_line_is_reset_after_delivery() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let stem = dev_stem();
    let path = journal_path(journal_dir.path(), &stem);
    let models = ModelScript::new([answer("fresh answer")]);
    let before = Arc::new(Mutex::new(Vec::new()));
    let unchanged = Arc::new(AtomicBool::new(false));
    let factory = {
        let (unchanged, path, before) = (Arc::clone(&unchanged), path.clone(), Arc::clone(&before));
        Hooked::new(&models, move |_| {
            unchanged.store(fs::read(&path).unwrap() == *before.lock(), Ordering::SeqCst);
        })
    };
    let runner = journaled_runner(broker, Arc::new(factory), journal_dir.path());
    let journal = runner.journal.as_ref().unwrap();
    append_captured(
        journal,
        &stem,
        &["cli-probe.upper"],
        &captured("older-canary", Some("older")),
    );
    append_captured(
        journal,
        &stem,
        &["cli-probe.upper"],
        &captured("newer-canary", Some("newer")),
    );
    let written = fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = written.split_inclusive('\n').collect();
    assert_eq!(lines.len(), 4);
    fs::write(
        &path,
        [lines[0], lines[1], "{broken\n", lines[2], lines[3]].concat(),
    )
    .unwrap();
    *before.lock() = fs::read(&path).unwrap();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        persistent_route(model_config(), window()),
        message("fresh question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["fresh answer"]);
    assert!(
        unchanged.load(Ordering::SeqCst),
        "the reader left the file alone"
    );
    assert!(
        models
            .prompt(0)
            .iter()
            .all(|(_, text)| !text.contains("older-canary") && !text.contains("newer-canary"))
    );
    let records = journal_records(&path);
    assert_eq!(records.len(), 1);
    assert_eq!(journal_lines(&path).len(), 2);
    assert!(records[0].1.to_string().contains("fresh question"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_is_appended_by_persist() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let pin = |representation: &str| script_call(&format!("record pin 1 {representation}"));
    let models = ModelScript::new([
        answer("remembered"),
        pin("metadata"),
        answer("pinned"),
        pin("native"),
        answer("never delivered"),
    ]);
    let stem = dev_stem();
    let path = journal_path(journal_dir.path(), &stem);
    let lines_before_persist = Arc::new(Mutex::new(Vec::new()));
    let runner_slot = Arc::new(std::sync::OnceLock::<Arc<SessionRunner>>::new());
    let factory = {
        let (lines, path, runner_slot) = (
            Arc::clone(&lines_before_persist),
            path.clone(),
            Arc::clone(&runner_slot),
        );
        Hooked::new(&models, move |request| match request {
            2 => lines.lock().push(journal_lines(&path).len()),
            4 => {
                runner_slot
                    .get()
                    .expect("runner installed")
                    .gate
                    .cancel(&cancel(SUBJECT, CancelVia::NativeStop));
            }
            _ => {}
        })
    };
    let runner = journaled_runner(broker, Arc::new(factory), journal_dir.path());
    assert!(runner_slot.set(Arc::clone(&runner)).is_ok());
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    for text in ["remember this", "pin it", "pin again and stop"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(*lines_before_persist.lock(), [2]);
    let lines = journal_lines(&path);
    let pins: Vec<&Value> = lines.iter().filter_map(|line| line.get("p")).collect();
    assert_eq!(
        pins.iter().map(|pin| &pin["pin"]).collect::<Vec<_>>(),
        ["metadata", "native"],
        "{lines:?}"
    );
    assert_eq!(journal_records(&path).len(), 3);
    assert!(!driver.replies().contains(&"never delivered".to_owned()));
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.memory.pin.dropped")],
            )
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn admission_remains_held_until_the_record_is_appended() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("first answer"), answer("second answer")]);
    let journal_slot = Arc::new(std::sync::OnceLock::<Arc<crate::journal::Journal>>::new());
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(Some(released)));
    let holder = Arc::new(Mutex::new(None));
    let factory = {
        let (journal_slot, released, holder) = (
            Arc::clone(&journal_slot),
            Arc::clone(&released),
            Arc::clone(&holder),
        );
        Hooked::new(&models, move |request| {
            if request != 0 {
                return;
            }
            let journal = Arc::clone(journal_slot.get().expect("journal installed"));
            let released = released.lock().take().expect("one hold");
            let (held, holding) = std::sync::mpsc::channel();
            *holder.lock() = Some(std::thread::spawn(move || {
                let _lock = journal.hold_io_for_test();
                held.send(()).unwrap();
                released.recv().unwrap();
            }));
            holding.recv().unwrap();
        })
    };
    let runner = journaled_runner(broker, Arc::new(factory), journal_dir.path());
    assert!(
        journal_slot
            .set(Arc::clone(runner.journal.as_ref().unwrap()))
            .is_ok()
    );
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    let first = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("first question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("turn 1 delivered while its append waits", || {
        driver.replies().len() == 1
    })
    .await;
    let second = tokio::spawn(run_session(
        Arc::clone(&runner),
        route,
        message("second question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(models.requests(), 1, "turn 2 has not started");
    let path = journal_path(journal_dir.path(), &dev_stem());
    assert!(!path.exists());
    release.send(()).unwrap();
    holder.lock().take().unwrap().join().unwrap();
    for turn in [first, second] {
        tokio::time::timeout(Duration::from_secs(10), turn)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(driver.replies(), ["first answer", "second answer"]);
    assert_eq!(
        models.prompt(1)[2..],
        transcript(&[
            ("user", "[gateway: unmapped participant]\nfirst question"),
            ("assistant", "first answer"),
            ("user", "[gateway: unmapped participant]\nsecond question"),
        ])
    );
    assert_eq!(journal_records(&path).len(), 2);
}

pub(crate) struct Vendor {
    pub(crate) endpoint: String,
    pub(crate) bodies: Arc<Mutex<Vec<Value>>>,
    _server: tokio::task::JoinSet<()>,
}

pub(crate) async fn vendor(responses: Vec<String>) -> Vendor {
    use tokio::io::AsyncWriteExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/api/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&bodies);
    let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
    let mut server = tokio::task::JoinSet::new();
    server.spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let Some((_uri, _headers, body)) = read_http_request_parts(&mut stream).await else {
                continue;
            };
            recorded
                .lock()
                .push(serde_json::from_str::<Value>(&body).expect("a JSON request body"));
            let body = responses
                .lock()
                .pop_front()
                .unwrap_or_else(|| router_answer("unscripted"));
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if stream.write_all(response.as_bytes()).await.is_err() {
                continue;
            }
        }
    });
    Vendor {
        endpoint,
        bodies,
        _server: server,
    }
}

pub(super) fn router_sse(chunk: Value) -> String {
    format!("data: {chunk}\n\ndata: [DONE]\n\n")
}

pub(crate) fn router_answer(text: &str) -> String {
    router_sse(
        json!({"model":"vendor/model","choices":[{"delta":{"content":text},"finish_reason":"stop"}]}),
    )
}

pub(crate) fn router_reasoned_call(call: &str, command: &str, sentinel: &str) -> String {
    router_sse(json!({"model":"vendor/model","choices":[{"delta":{
        "reasoning_details":[
            {"index":0,"type":"reasoning.text","id":"r0","text":format!("plain-{sentinel}"),"signature":null},
            {"index":1,"type":"reasoning.encrypted","id":"r1","format":"opaque","data":format!("cipher-{sentinel}")}
        ],
        "tool_calls":[{"index":0,"id":call,"type":"function","function":{"name":"bash","arguments":json!({"command":command}).to_string()}}]
    },"finish_reason":"tool_calls"}]}))
}

type Gate = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

pub(crate) struct Router {
    endpoint: String,
    client: std::sync::OnceLock<Arc<dekopon_model::inference::ModelClient>>,
    gate: Mutex<Option<Gate>>,
}

impl Router {
    pub(crate) fn new(vendor: &Vendor) -> Self {
        Self {
            endpoint: vendor.endpoint.clone(),
            client: std::sync::OnceLock::new(),
            gate: Mutex::new(None),
        }
    }
}

impl ModelFactory for Router {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        let client = self.client.get_or_init(|| {
            Arc::new(dekopon_model::inference::ModelClient::OpenRouter(
                dekopon_model::openrouter::OpenRouterClient::new(
                    "vendor/model",
                    "router-test-token".to_owned(),
                    Duration::from_secs(10),
                    Default::default(),
                    &[],
                )
                .unwrap()
                .with_loopback_endpoint(&self.endpoint)
                .unwrap(),
            ))
        });
        Ok(Arc::new(GatedModel {
            inner: Arc::new(dekopon_model::blocking::BlockingModel::new(
                Arc::clone(client),
                runtime,
                cancel,
                Duration::from_secs(10),
            )),
            gate: Mutex::new(self.gate.lock().take()),
        }))
    }
}

struct GatedModel {
    inner: SharedModel,
    gate: Mutex<Option<Gate>>,
}

impl ChatModel for GatedModel {
    fn model_key(&self) -> dekopon_model::model::ModelKey {
        self.inner.model_key()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        if let Some((entered, release)) = self.gate.lock().take() {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        self.inner.complete(messages, tools, options, on_event)
    }
}

fn router_route(window: MemoryWindow) -> crate::routes::BoundRoute {
    persistent_route(
        serde_json::from_value(json!({"kind":"openrouter","name":"router","model":"vendor/model","apiKeyEnv":"DEKOPON_ROUTER_TEST_KEY","timeoutMs":10_000}))
            .unwrap(),
        window,
    )
}

pub(super) fn reasoning_details(body: &Value) -> Vec<Value> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message.get("reasoning_details").is_some())
        .map(|message| message["reasoning_details"].clone())
        .collect()
}

#[derive(Clone, Debug, Default)]
struct MeterLogSink(Arc<Mutex<Vec<opentelemetry_sdk::logs::SdkLogRecord>>>);

impl opentelemetry_sdk::logs::LogExporter for MeterLogSink {
    async fn export(
        &self,
        batch: opentelemetry_sdk::logs::LogBatch<'_>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().extend(
            batch
                .iter()
                .filter(|(record, _)| record.target().is_some_and(|target| target == "meter"))
                .map(|(record, _)| record.clone()),
        );
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn native_only_restart_preserves_the_openrouter_history_prefix() {
    use crate::config::memory::JournalProjection::NativeOnly;

    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let vendor = vendor(vec![
        router_answer("first answer"),
        router_answer("second answer"),
    ])
    .await;
    let router = Arc::new(Router::new(&vendor));
    let mut route = router_route(window());
    let knobs = route.memory_knobs.as_mut().unwrap();
    knobs.journal_projection = NativeOnly;
    knobs.hot_turns = 1;
    let driver = Arc::new(RecordingDriver::default());

    for (index, text) in ["first question", "second question"]
        .into_iter()
        .enumerate()
    {
        let runner = journaled_runner(
            broker.clone(),
            Arc::<Router>::clone(&router),
            journal_dir.path(),
        );
        if index == 0 {
            let journal = runner.journal.as_ref().unwrap();
            for original in ["older original", "newer original"] {
                append_captured(
                    journal,
                    &dev_stem(),
                    &["cli-probe.upper"],
                    &captured(original, Some("saved answer")),
                );
            }
        }
        let mut inbound = message(text);
        inbound.message_id = MessageId::Native(format!("native-restart-{index}"));
        run_session(
            runner,
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    let bodies = vendor.bodies.lock();
    let [first, second] = bodies.as_slice() else {
        panic!("expected two OpenRouter requests");
    };
    let old = first["messages"].as_array().unwrap();
    let new = second["messages"].as_array().unwrap();
    assert_eq!(&old[..old.len() - 1], &new[..old.len() - 1]);
    for text in ["older original", "newer original", "first answer"] {
        assert!(new.iter().any(|message| message.to_string().contains(text)));
    }
    assert_eq!(driver.replies(), ["first answer", "second answer"]);
}

#[tokio::test]
async fn openrouter_calls_export_known_cache_counts_and_one_count_per_thread() {
    if std::env::var_os("DEKOPON_TEST_COMPLETION_SUBSCRIBER").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::memory::openrouter_calls_export_known_cache_counts_and_one_count_per_thread",
            ])
            .env("DEKOPON_TEST_COMPLETION_SUBSCRIBER", "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "subscriber test: stdout={} stderr={}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        return;
    }

    use opentelemetry_sdk::logs::SdkLoggerProvider;

    let (provider, exported) = exporting_provider();
    let logs = MeterLogSink::default();
    let telemetry = dekopon_telemetry::Install::new(dekopon_telemetry::Console {
        format: dekopon_telemetry::ConsoleFormat::Json,
        writer: dekopon_telemetry::ConsoleWriter::Stderr,
        filter: dekopon_telemetry::ConsoleFilter::Directive("off".into()),
    })
    .with_traces(provider, "completion-test", crate::OTEL_TRACE_FILTER)
    .with_logs(
        SdkLoggerProvider::builder()
            .with_simple_exporter(logs.clone())
            .build(),
        crate::OTEL_LOG_FILTER,
    )
    .install()
    .unwrap();
    let cases = [("1761900000.000100", 0, 12), ("1761900000.000200", 75, 30)];
    let mut responses = cases
        .map(|(_, cached, completion)| {
            router_sse(json!({"model":"vendor/model",
                "choices":[{"delta":{"content":"answered"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":100,"completion_tokens":completion,
                    "total_tokens":100 + completion,
                    "prompt_tokens_details":{"cached_tokens":cached,"cache_write_tokens":0},
                    "completion_tokens_details":{"reasoning_tokens":0}}
            }))
        })
        .to_vec();
    responses.push(format!(
        "data: {}\n\n",
        json!({"model":"vendor/model","choices":[{"delta":{"content":"partial"}}]})
    ));
    let vendor = vendor(responses).await;
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let router = Arc::new(Router::new(&vendor));
    let runner = journaled_runner(broker, Arc::<Router>::clone(&router), journal_dir.path());
    let route = router_route(window());
    let driver = Arc::new(RecordingDriver::default());
    for (thread, _, _) in cases {
        let mut message = in_channel(message("answer this"));
        message.conversation.container = Some("T0123ABCD".to_owned());
        message.conversation.id = "C0123ABCD".to_owned();
        message.conversation.thread = Some(thread.to_owned());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["answered", "answered"]);

    let (_cancel, cancellation) = tokio::sync::watch::channel(false);
    let model = router
        .build_bound(
            &route.model,
            tokio::runtime::Handle::current(),
            cancellation,
        )
        .unwrap();
    let model = crate::metering::ChatProviderGovernor::wrap(
        model,
        &runner.metering,
        &route.agent,
        &route.model,
        None,
    );
    let cancelled = tokio::task::spawn_blocking(move || {
        model.complete(
            &[ModelMessage::user("stop after the first delta")],
            &[],
            &CompletionOptions::default(),
            &mut |_| ControlFlow::Break(()),
        )
    })
    .await
    .unwrap();
    assert!(matches!(cancelled, Err(InferenceError::Cancelled)));
    assert_eq!(vendor.bodies.lock().len(), 3);
    telemetry.shutdown().unwrap();

    let spans = exported.0.lock();
    let completions = spans
        .iter()
        .filter(|span| span.name == "model.complete")
        .collect::<Vec<_>>();
    let logs = logs.0.lock();
    assert_eq!(completions.len(), 3);
    assert_eq!(logs.len(), 3);
    for (index, (span, log)) in completions.iter().zip(logs.iter()).enumerate() {
        let reported = cases
            .get(index)
            .map(|&(thread, cached, _)| (thread, cached));
        assert_completion_fields(span, log, reported);
    }

    for (thread, _, completion) in cases {
        assert_thread_counted_once(&spans, &completions, thread, (100, completion));
    }
}

fn assert_completion_fields(
    span: &opentelemetry_sdk::trace::SpanData,
    log: &opentelemetry_sdk::logs::SdkLogRecord,
    reported: Option<(&'static str, i64)>,
) {
    use opentelemetry::{Value as SpanValue, logs::AnyValue};

    let span_field = |name| {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    };
    let log_field = |name| {
        log.attributes_iter()
            .find(|(key, _)| key.as_str() == name)
            .map(|(_, value)| value)
    };
    let expected_cache = reported.map(|(_, cached)| cached);
    for (span_key, log_key, expected) in [
        (
            "gen_ai.usage.cache_read.input_tokens",
            "usage.cached_input_tokens",
            expected_cache,
        ),
        (
            "gen_ai.usage.cache_write.input_tokens",
            "usage.cache_write_tokens",
            expected_cache.map(|_| 0),
        ),
        (
            "gen_ai.usage.reasoning.output_tokens",
            "usage.reasoning_output_tokens",
            expected_cache.map(|_| 0),
        ),
    ] {
        assert_eq!(span_field(span_key), expected.map(SpanValue::I64).as_ref());
        assert_eq!(log_field(log_key), expected.map(AnyValue::Int).as_ref());
    }
    if let Some((thread, _)) = reported {
        for (key, value) in [
            ("gen_ai.agent.name", "reviewer"),
            ("conversation.kind", "channel"),
            ("conversation.container", "T0123ABCD"),
            ("conversation.id", "C0123ABCD"),
            ("conversation.thread", thread),
        ] {
            assert_eq!(span_field(key), Some(&SpanValue::String(value.into())));
        }
    }
}

fn assert_thread_counted_once(
    spans: &[opentelemetry_sdk::trace::SpanData],
    completions: &[&opentelemetry_sdk::trace::SpanData],
    thread: &str,
    (input, output): (u64, u64),
) {
    let tokens = |span: &opentelemetry_sdk::trace::SpanData, name: &str| {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map_or(0, |attribute| {
                let opentelemetry::Value::I64(count) = attribute.value else {
                    panic!("{name} must be an integer");
                };
                u64::try_from(count).expect("nonnegative token count")
            })
    };
    let provider_total = input + output;
    let calls = completions
        .iter()
        .filter(|span| {
            span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "conversation.thread"
                    && attribute.value.as_str() == thread
            })
        })
        .collect::<Vec<_>>();
    let [call] = calls.as_slice() else {
        panic!(
            "expected one model call for thread {thread}, got {}",
            calls.len()
        );
    };
    assert_eq!(tokens(call, "usage.total_tokens"), provider_total);
    let turn = spans
        .iter()
        .filter(|span| span.span_context.trace_id() == call.span_context.trace_id())
        .collect::<Vec<_>>();
    let wrappers = turn
        .iter()
        .filter(|span| span.name == "prompt.step")
        .collect::<Vec<_>>();
    assert!(
        !wrappers.is_empty(),
        "the turn's trace holds the agent's span around the call"
    );
    for wrapper in wrappers {
        let repeated = wrapper
            .attributes
            .iter()
            .filter(|attribute| {
                let key = attribute.key.as_str();
                key.starts_with("usage.") || key.starts_with("gen_ai.usage.")
            })
            .map(|attribute| attribute.key.as_str())
            .collect::<Vec<_>>();
        assert!(repeated.is_empty(), "prompt.step repeats {repeated:?}");
    }
    for (name, provider) in [
        ("gen_ai.usage.input_tokens", input),
        ("gen_ai.usage.output_tokens", output),
        ("usage.total_tokens", provider_total),
    ] {
        let summed: u64 = turn.iter().map(|span| tokens(span, name)).sum();
        assert_eq!(
            summed, provider,
            "{name} summed over thread {thread}'s turn"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn opaque_replays_as_an_object_and_never_reaches_the_trace() {
    const SENTINEL: &str = "opaque-sentinel-7f3a";
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let vendor = vendor(vec![
        router_reasoned_call("call-1", "printf ran", SENTINEL),
        router_answer("first done"),
        router_answer("second done"),
    ])
    .await;
    let runner = journaled_runner(broker, Arc::new(Router::new(&vendor)), journal_dir.path());
    let route = router_route(window());
    let driver = Arc::new(RecordingDriver::default());
    for text in ["first", "second"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["first done", "second done"]);
    let bodies = vendor.bodies.lock().clone();
    assert_eq!(bodies.len(), 3);
    let expected = json!([
        {"type":"reasoning.text","id":"r0","text":format!("plain-{SENTINEL}"),"signature":null,"index":0},
        {"type":"reasoning.encrypted","id":"r1","format":"opaque","data":format!("cipher-{SENTINEL}"),"index":1}
    ]);
    for (step, body) in [("in-RAM step 2", &bodies[1]), ("stored record", &bodies[2])] {
        let details = reasoning_details(body);
        assert_eq!(details.len(), 1, "{step}: {body}");
        assert!(details[0].is_array(), "{step}: {}", details[0]);
        let mut actual = details[0].clone();
        let mut wanted = expected.clone();
        for list in [&mut actual, &mut wanted] {
            for item in list.as_array_mut().unwrap() {
                item.as_object_mut().unwrap().remove("index");
            }
        }
        assert_eq!(actual, wanted, "{step}");
    }
    assert!(
        fs::read_to_string(journal_path(journal_dir.path(), &dev_stem()))
            .unwrap()
            .contains(SENTINEL)
    );
    assert!(!capture.text().contains(SENTINEL));
    assert!(!capture.events_text().contains(SENTINEL));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_turn_replays_its_tool_result_from_the_configured_memory_path() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"memory":{"path":"journal"},"assets":{"path":"assets"}});
    let config = load(directory.path(), &input).await.unwrap();
    let path = journal_path(&directory.path().join("journal"), &dev_stem());
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let now = crate::journal::millis(SystemTime::now());
    let record = include_str!("saved-turn.jsonl")
        .replace(r#""atMs":1797257534571"#, &format!(r#""atMs":{now}"#));
    fs::write(path, record).unwrap();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let vendor = vendor(vec![router_answer("after restart")]).await;
    let runner = journaled_runner(
        broker,
        Arc::new(Router::new(&vendor)),
        &config.journal.unwrap().dir,
    );
    let mut route = router_route(config.routes[0].memory.window().unwrap());
    route.memory_knobs = config.routes[0].memory_knobs.clone();
    run_session(
        runner,
        route,
        message("second"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let bodies = vendor.bodies.lock();
    let replayed = bodies[0]["messages"].as_array().unwrap();
    assert!(
        replayed.iter().any(|item| item["role"] == "tool"
            && item["tool_call_id"] == "call-1"
            && item["content"] == "ran\n[exit code: 0]"),
        "{replayed:?}"
    );
    assert!(
        replayed
            .iter()
            .any(|item| item["role"] == "assistant" && item["content"] == "before restart")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chat_memory_with_a_field_from_a_newer_release_is_kept_at_boot_and_remembered() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Two things broke."), answer("The database.")]);
    let path = journal_path(journal.path(), &dev_stem());
    for text in ["what broke?", "and the second one?"] {
        let restarted = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
            journal.path(),
        );
        assert_eq!(path.exists(), text == "and the second one?");
        run_session(
            restarted,
            persistent_route(model_config(), window()),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let saved = fs::read_to_string(&path).unwrap();
        let newer = saved.replacen("{\"h\":{", "{\"h\":{\"unknown\":[1],", 1);
        assert_ne!(newer, saved);
        fs::write(&path, newer).unwrap();
    }
    assert!(
        models
            .prompt(1)
            .contains(&("assistant".to_owned(), "Two things broke.".to_owned()))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_text_record_id_explains_how_to_pin_a_conversation_record() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let pin = |record: &str| script_call(&format!("record pin {record} metadata"));
    let model = ModelScript::new([
        answer("remembered"),
        pin("first-one"),
        pin("1"),
        answer("pinned"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    for text in ["remember this", "pin it"] {
        run_session(
            Arc::clone(&runner),
            persistent_route(model_config(), window()),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    let prompt = model.prompt(2);
    let (role, guidance) = prompt.last().unwrap();
    assert_eq!(role, "tool");
    assert!(
        guidance.contains("expected a number") && guidance.contains("record --help"),
        "{guidance}"
    );
    let lines = journal_lines(&journal_path(journal.path(), &dev_stem()));
    let pins: Vec<_> = lines.iter().filter_map(|line| line.get("p")).collect();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0]["pin"], "metadata");
}

#[tokio::test(flavor = "multi_thread")]
async fn stored_memory_keeps_exchanges_and_arrivals_beside_their_messages() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let vendor = vendor(vec![
        router_reasoned_call("call-1", "printf exchange-sentinel", "reasoning-sentinel"),
        router_answer("answer-sentinel"),
    ])
    .await;
    let router = Router::new(&vendor);
    let (entered, entering) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    *router.gate.lock() = Some((entered, released));
    let (runner, table) = followed(broker, Arc::new(router), journal_dir.path());
    let mut route = router_route(window());
    route.steering = crate::config::Steering::Boundary;
    route.follow = true;
    let mut line = message("earlier-sentinel");
    let key = route.follow_key(&line.conversation);
    let now = SystemTime::now();
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, now)
        .unwrap();
    let invitation = table.ticket(&key, now).invitation().unwrap();
    line.message_id = MessageId::Follow("earlier".into(), invitation);
    assert!(matches!(
        runner.gate.admit_due(
            &route,
            line,
            crate::collection::Dispositions::new(Vec::new()),
            crate::session::Due::WhenQuiet,
        ),
        crate::session::Admit::Queued
    ));
    let driver = Arc::new(RecordingDriver::default());
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        {
            let mut inbound = message("user-sentinel");
            inbound.assets.push(pending("first.png", "image/png", 3));
            inbound
        },
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::task::spawn_blocking(move || entering.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the turn reached its model");
    run_session(
        Arc::clone(&runner),
        route,
        {
            let mut inbound = message("steer-sentinel");
            inbound
                .assets
                .push(pending("second.pdf", "application/pdf", 3));
            inbound
        },
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), held)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(driver.replies(), ["answer-sentinel"]);
    let bodies = vendor.bodies.lock().clone();
    assert!(bodies[1].to_string().contains("steer-sentinel"));
    let path = journal_path(journal_dir.path(), &dev_stem());
    let bytes = fs::read_to_string(&path).unwrap();
    assert!(bytes.contains("exchange-sentinel"));
    let records = journal_records(&path);
    let head = &records[0].0;
    let body = &records[0].1;
    let arrived = head["arrived"].as_array().unwrap();
    assert_eq!(arrived.len(), 2);
    assert!(
        body[1]["user"]["text"]
            .as_str()
            .unwrap()
            .contains("earlier-sentinel")
    );
    for (asset, sent) in arrived.iter().zip(["user-sentinel", "steer-sentinel"]) {
        let item = asset["item"].as_u64().unwrap() as usize;
        assert!(
            body[item - 1]["steer"]["text"]
                .as_str()
                .unwrap()
                .contains(sent)
        );
        assert_eq!(body[item]["asset"], asset["number"]);
        assert_eq!(asset["summaries"], json!([]));
    }
}

fn follow_capability(action: &str) -> AvailableCapability {
    serde_json::from_value(json!({
        "provider": "dekopon-provider-follow",
        "capability": {
            "id": format!("dekopon-provider-follow.{action}"),
            "description": "Follow the conversation",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }
    }))
    .expect("test-only provider declaration")
}

fn stay_responses() -> Vec<ResponseEnvelope> {
    vec![
        ResponseEnvelope::capabilities(
            vec![follow_capability("stay")],
            vec!["follow".into()],
            BTreeMap::new(),
        ),
        invoked("dekopon-provider-follow.stay", json!({})),
        ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
    ]
}

fn followed(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    journal: &Path,
) -> (Arc<SessionRunner>, Arc<crate::follow::FollowTable>) {
    let mut runner = Arc::into_inner(journaled_runner(broker, models, journal)).unwrap();
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    runner.follow = Some(Arc::clone(&table));
    (Arc::new(runner), table)
}

fn follow_route() -> crate::routes::BoundRoute {
    let mut route = persistent_route(model_config(), window());
    route.follow = true;
    route
}

fn dev_follow_key(route: &crate::routes::BoundRoute) -> String {
    crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        message("").conversation.container.as_deref(),
        &message("").conversation.key(),
    )
}

pub(super) struct Held {
    release: std::sync::mpsc::Sender<()>,
    holder: std::thread::JoinHandle<()>,
}

pub(super) fn hold_journal(journal: &Arc<crate::journal::Journal>) -> Held {
    let (held, holding) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let journal = Arc::clone(journal);
    let holder = std::thread::spawn(move || {
        let _lock = journal.hold_io_for_test();
        held.send(()).unwrap();
        released.recv().unwrap();
    });
    holding.recv().unwrap();
    Held { release, holder }
}

impl Held {
    pub(super) fn release(self) {
        self.release.send(()).unwrap();
        self.holder.join().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_left_mid_turn_is_not_revived() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), stay_responses()).await;
    let models = ModelScript::new([script_call("follow stay"), answer("staying")]);
    let route = follow_route();
    let key = dev_follow_key(&route);
    let table_slot = Arc::new(std::sync::OnceLock::<Arc<crate::follow::FollowTable>>::new());
    let invited = Arc::new(AtomicBool::new(false));
    let factory = {
        let (table_slot, key, invited) =
            (Arc::clone(&table_slot), key.clone(), Arc::clone(&invited));
        Hooked::new(&models, move |request| {
            if request == 1 {
                let table = table_slot.get().expect("table installed");
                invited.store(
                    matches!(
                        table.ticket(&key, SystemTime::now()),
                        crate::follow::FollowTicket::Active { .. }
                    ),
                    Ordering::SeqCst,
                );
                table.leave(&key).unwrap();
            }
        })
    };
    let (runner, table) = followed(broker, Arc::new(factory), journal_dir.path());
    assert!(table_slot.set(Arc::clone(&table)).is_ok());
    let driver = Arc::new(RecordingDriver::default());
    let mut inbound = message("please stay");
    inbound.conversation.kind = ConversationKind::Channel;
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["staying"]);
    assert!(invited.load(Ordering::SeqCst), "the turn invited a follow");
    assert_eq!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_journal_write_precedes_delivery() {
    let route = follow_route();
    let stem = dev_stem();

    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), stay_responses()).await;
    let models = ModelScript::new([
        script_call("follow stay"),
        script_call("record pin 1 metadata"),
        answer("invited and pinned"),
    ]);
    let (runner, _table) = followed(broker, Arc::new(Arc::clone(&models)), journal_dir.path());
    let journal = Arc::clone(runner.journal.as_ref().unwrap());
    append_captured(
        &journal,
        &stem,
        &["dekopon-provider-follow.stay"],
        &captured("earlier", Some("earlier answer")),
    );
    let path = journal_path(journal_dir.path(), &stem);
    let before = fs::read(&path).unwrap();
    let held = hold_journal(&journal);
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("stay and pin"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("the invite-and-pin turn delivered", || {
        driver.replies().len() == 1
    })
    .await;
    assert_eq!(fs::read(&path).unwrap(), before);
    held.release();
    session.await.unwrap();
    assert_eq!(driver.replies(), ["invited and pinned"]);
    assert_eq!(journal_records(&path).len(), 2);
    assert!(
        journal_lines(&path)
            .iter()
            .any(|line| line.get("p").is_some())
    );

    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::new([]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal_dir.path());
    let held = hold_journal(runner.journal.as_ref().unwrap());
    let mut stopped = persistent_route(model_config(), window());
    stopped.max_duration = Some(Duration::from_millis(300));
    let mut inbound = message("take too long");
    inbound.conversation.kind = ConversationKind::Thread;
    let stopped_stem = ConversationKey::of(
        &stopped.agent,
        &stopped.transport,
        &inbound.conversation,
        None,
    )
    .journal_stem();
    let stopped_path = journal_path(journal_dir.path(), &stopped_stem);
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        stopped,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("the wall-clock stop delivered", || {
        driver.replies().len() == 1
    })
    .await;
    assert!(!stopped_path.exists());
    held.release();
    session.await.unwrap();
    assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(journal_records(&stopped_path).len(), 1);

    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), stay_responses()).await;
    let models = ModelScript::new([script_call("follow stay"), answer("never")]);
    let factory = Hooked::new(&models, |request| {
        assert_ne!(request, 1, "the session task fails after the invite");
    });
    let (runner, _table) = followed(broker, Arc::new(factory), journal_dir.path());
    let held = hold_journal(runner.journal.as_ref().unwrap());
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route,
        message("stay then fail"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    until("the task failure delivered", || driver.replies().len() == 1).await;
    held.release();
    session.await.unwrap();
    assert!(!journal_path(journal_dir.path(), &stem).exists());
}

pub(super) struct ChatFiles;

impl AssetFetcher for ChatFiles {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        _limit: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::Slack { file_id, .. } = source else {
            panic!("the fixture assets come from Slack");
        };
        let bytes = match file_id.as_str() {
            "F-chart.png" => b"\x89PNG\r\n\x1a\nchart-pixels".to_vec(),
            "F-report.pdf" => b"%PDF-1.4 report-bytes".to_vec(),
            "F-data.csv" => b"item,price\npear,2".to_vec(),
            _ => b"text-asset-content".to_vec(),
        };
        Box::pin(async move { Ok(bytes) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_image_fetch_never_promises_a_following_message() {
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let fetch = |id: u64| {
        tool_call(
            &format!("fetch-{id}"),
            "fetch_chat_asset",
            json!({"id": id}),
        )
    };
    let models = ModelScript::new([fetch(1), fetch(2), fetch(3), answer("all seen")]);
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let route = persistent_route(model, window());
    let driver = Arc::new(RecordingDriver::default());
    let mut inbound = message("look at these");
    inbound.assets = vec![
        pending("chart.png", "image/png", 20),
        pending("report.pdf", "application/pdf", 21),
        pending("notes.txt", "text/plain", 18),
    ];
    let with_files = |runner: Arc<SessionRunner>| {
        let mut runner = Arc::into_inner(runner).unwrap();
        runner.asset_fetchers.insert(
            "dev".to_owned(),
            Arc::new(ChatFiles) as Arc<dyn AssetFetcher>,
        );
        Arc::new(runner)
    };
    run_session(
        with_files(journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal_dir.path(),
        )),
        route.clone(),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["all seen"]);
    let live_text_result = tool_message(&models, 3);
    assert!(live_text_result.contains("text-asset-content"));
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(_, text)| text.contains("follows in the next message")),
        "the live turn shows the image in a following message"
    );

    let replay = ModelScript::new([answer("remembered")]);
    run_session(
        with_files(journaled_runner(
            broker,
            Arc::new(Arc::clone(&replay)),
            journal_dir.path(),
        )),
        route,
        message("what did you see?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["all seen", "remembered"]);
    let replayed = replay.prompt(0);
    let results: Vec<&str> = replayed
        .iter()
        .filter(|(role, _)| role == "tool")
        .map(|(_, text)| text.as_str())
        .collect();
    assert_eq!(
        results,
        [
            "chat-asset:1 was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again.",
            "chat-asset:2 was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again.",
            live_text_result.as_str(),
        ]
    );
    assert!(
        replayed
            .iter()
            .all(|(_, text)| !text.contains("follows in the next message"))
    );
    assert!(
        replay.prompts.lock()[0]
            .iter()
            .all(|message| message.parts().is_none())
    );
}

fn exchange(
    id: &str,
    tool: dekopon_agent::memory::Tool,
    arguments: &str,
    result: &str,
) -> dekopon_agent::memory::Item {
    use dekopon_agent::memory::{Call, Exchange, Item, Kept, Outcome, ToolResult};
    Item::Exchange(Exchange {
        call: Call {
            id: id.into(),
            tool,
            arguments: Kept::new(arguments, usize::MAX),
        },
        result: ToolResult {
            receipt: None,
            outcome: Outcome::Exit(0),
            text: Kept::new(result, usize::MAX),
        },
    })
}

fn measurement(attributes: &[opentelemetry::KeyValue], name: &str) -> u64 {
    let mut fields = attributes.iter().filter(|field| field.key.as_str() == name);
    let field = fields.next().unwrap_or_else(|| panic!("missing {name}"));
    assert!(fields.next().is_none(), "duplicate {name}");
    field.value.as_str().parse().unwrap()
}

fn replayed_history(turn: &opentelemetry_sdk::trace::SpanData) -> (u64, u64) {
    (
        measurement(&turn.attributes, "conversation.turns"),
        measurement(&turn.attributes, "conversation.bytes"),
    )
}

#[test]
fn turn_spans_measure_only_the_current_journal_projection() {
    use crate::memory::record::{GrantDigest, PinLine, RecordId, Subject, TurnId};
    use dekopon_agent::memory_tools::Rung;

    let spans = Messages::of(traced(async {
        let directory = temporary();
        let journal_dir = temporary();
        let grants = &["cli-probe.upper"];
        let (broker, _) = stub_broker(directory.path(), listings(2, grants)).await;
        let model = ModelScript::new([answer("Done"), answer("Ready")]);
        let runner = journaled_runner(broker, Arc::new(model), journal_dir.path());
        let journal = runner.journal.as_ref().unwrap();
        let stem = dev_stem();
        for user in ["First", "Second"] {
            append_captured(journal, &stem, grants, &captured(user, Some("Hi")));
        }
        let mut summary = crate::memory::journal::records::tests::fixture();
        summary.id = RecordId(3.try_into().unwrap());
        summary.turn = TurnId(3);
        summary.at_ms = crate::journal::millis(SystemTime::now());
        summary.grant = GrantDigest::of(&granted(grants));
        summary.summaries = vec![Slot::Generated("Reviewed".into()); 3];
        journal.append_record(&stem, &summary, Vec::new()).unwrap();
        let record = append_captured(journal, &stem, grants, &captured("Fourth", Some("Hi")));
        journal
            .write_pin(
                &stem,
                PinLine {
                    at_ms: summary.at_ms,
                    record,
                    pin: Some(Rung::Metadata),
                    subject: Subject::Record,
                },
            )
            .unwrap();
        let mut window = window();
        window.limits.max_turns = 2;
        let mut route = persistent_route(model_config(), window);
        route.memory_knobs.as_mut().unwrap().hot_turns = 1;
        for question in ["Continue", "Anything else?"] {
            run_settled(
                Arc::clone(&runner),
                route.clone(),
                message(question),
                Arc::new(RecordingDriver::default()),
            )
            .await;
        }
    }));
    let turns = spans.named("gateway.turn");
    assert_eq!(turns.len(), 2);
    let projected = turns
        .iter()
        .zip([(4, 0), (5, 1)])
        .map(|(turn, (available, expected_metadata))| {
            let event = turn
                .events
                .iter()
                .find(|event| event.name == "gateway.memory.projection")
                .expect("projection on this turn");
            let count = |name| measurement(&event.attributes, name);
            let native = count("memory.rung.native");
            let summary = count("memory.rung.summary");
            let metadata = count("memory.rung.metadata");
            let included = native + summary + metadata;
            assert!(native > 0 && summary > 0);
            assert_eq!(metadata, expected_metadata);
            assert!(count("memory.omitted") > 0);
            assert_eq!(included + count("memory.omitted"), available);
            let bytes = count("memory.bytes");
            assert!(bytes > 0);
            (included, bytes)
        })
        .collect::<Vec<_>>();
    let reported = turns.into_iter().map(replayed_history).collect::<Vec<_>>();
    assert_eq!(reported, projected);
}

#[test]
fn turn_spans_measure_empty_journals_and_owned_history() {
    let previous = ConversationTurn::completed("Question", "Answer");
    let bytes = previous.bytes() as u64;
    let spans = Messages::of(traced(async {
        let directory = temporary();
        let journal_dir = temporary();
        let grants = &["cli-probe.upper"];
        let (broker, _) = stub_broker(directory.path(), listings(2, grants)).await;
        let model = ModelScript::new([answer("Done"), answer("Ready")]);
        let empty = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&model)),
            journal_dir.path(),
        );
        let owned = runner(broker, model, 1);
        commit(
            &owned.conversations,
            &private_conversation_key("dev", "dev", SUBJECT),
            &granted(grants),
            window(),
            previous,
            Instant::now(),
        );
        for runner in [empty, owned] {
            run_settled(
                runner,
                journal_route(),
                message("Continue"),
                Arc::new(RecordingDriver::default()),
            )
            .await;
        }
    }));
    let turns = spans.named("gateway.turn");
    assert_eq!(turns.len(), 2);
    assert_eq!(replayed_history(turns[0]), (0, 0));
    assert_eq!(replayed_history(turns[1]), (1, bytes));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_follow_up_keeps_the_whole_review_as_the_window_grows() {
    for max_turns in [2, 10] {
        check_review_follow_up(max_turns, None).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_turn_limit_keeps_the_whole_review_on_follow_up() {
    check_review_follow_up(2, Some("One more question")).await;
}

async fn check_review_follow_up(max_turns: usize, warm_up: Option<&str>) {
    use dekopon_agent::memory::Tool;

    let directory = temporary();
    let grants = &["cli-probe.upper"];
    let requests = 1 + usize::from(warm_up.is_some());
    let (broker, _) = stub_broker(directory.path(), listings(requests, grants)).await;
    let diff = "@@ -1 +1 @@\n-old\n+new é\n".repeat(2000);
    let exchanges = [
        ("diff", r#"{"command":"git diff"}"#, diff.as_str()),
        ("check", r#"{ "command": "git status" }"#, "clean"),
    ];
    let mut review = captured("Review this change", Some("Reviewed"));
    review.original.splice(
        1..1,
        exchanges.map(|(id, args, result)| exchange(id, Tool::Bash, args, result)),
    );
    let journal_dir = temporary();
    let vendor = vendor(vec![router_answer("explained"); requests]).await;
    let runner = journaled_runner(broker, Arc::new(Router::new(&vendor)), journal_dir.path());
    let journal = runner.journal.as_ref().unwrap();
    for user in ["First", "Second", "Third"] {
        append_captured(journal, &dev_stem(), grants, &captured(user, Some("Hi")));
    }
    let mut window = window();
    window.limits.max_turns = max_turns;
    let route = router_route(window);
    if let Some(user) = warm_up {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(user),
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    append_captured(journal, &dev_stem(), grants, &review);
    run_session(
        runner,
        route,
        message("Explain the last hunk"),
        Arc::new(RecordingDriver::default()),
    )
    .await;

    let bodies = vendor.bodies.lock();
    assert_eq!(bodies.len(), requests);
    let request = bodies.last().unwrap();
    let messages = request["messages"].as_array().unwrap();
    let calls = messages
        .iter()
        .find_map(|m| m["tool_calls"].as_array())
        .unwrap();
    let results: Vec<_> = messages.iter().filter(|m| m["role"] == "tool").collect();
    assert_eq!(calls.len(), exchanges.len());
    assert_eq!(results.len(), exchanges.len());
    for (index, (id, args, result)) in exchanges.into_iter().enumerate() {
        assert_eq!(calls[index]["id"], id);
        assert_eq!(calls[index]["function"]["arguments"], args);
        assert_eq!(results[index]["tool_call_id"], id);
        assert_eq!(
            results[index]["content"].as_str().unwrap().len(),
            result.len()
        );
        assert_eq!(results[index]["content"], result);
    }
    let includes = |text: &str| messages.iter().any(|m| m["content"] == text);
    assert_eq!(includes("First"), max_turns == 10);
    assert!(includes(if warm_up.is_some() {
        "explained"
    } else {
        "Third"
    }));
}

fn project_reviews(
    journal: &crate::journal::Journal,
    projection: crate::config::memory::JournalProjection,
    prior: &[crate::memory::project::PriorRecord],
    hot_turns: usize,
    budget: usize,
    strategy: &str,
) -> crate::memory::project::Projected {
    use crate::memory::project::{ProjectionInput, file_slices, project_with_strategy};

    let snapshot = journal
        .record_snapshot(&dev_stem(), false)
        .unwrap()
        .unwrap();
    let projected = project_with_strategy(
        &ProjectionInput {
            thread_reader: None,
            projection,
            file: &snapshot.file,
            records: &snapshot.records,
            prior,
            hot_turns,
            max_turns: 8,
            max_bytes: budget,
            model: &snapshot.records.last().unwrap().header.model,
            assets: None,
        },
        &dekopon_core::tool_output::builtins()[strategy],
    )
    .unwrap();
    assert!(projected.bytes <= budget as u64);
    let mut windows = 0;
    for message in &projected.messages {
        if let ModelMessage::Journal {
            message:
                dekopon_model::replay::ReplayMessage::Tool {
                    text: dekopon_model::text::Text::Owned(window),
                    ..
                },
        } = message
        {
            windows += window.len() as u64;
        }
    }
    if projected.rungs.summary + projected.rungs.metadata == 0 {
        assert_eq!(
            projected.bytes,
            file_slices(&projected.messages).bytes + windows
        );
    }
    projected
}

const PROJECTIONS: [crate::config::memory::JournalProjection; 2] = [
    crate::config::memory::JournalProjection::Ladder,
    crate::config::memory::JournalProjection::NativeOnly,
];

fn append_review(
    journal: &crate::journal::Journal,
    question: &str,
    result: &str,
) -> crate::memory::record::RecordId {
    let mut review = captured(question, Some("Done"));
    review.original.insert(
        1,
        exchange(question, dekopon_agent::memory::Tool::Bash, "{}", result),
    );
    append_captured(journal, &dev_stem(), &[], &review)
}

fn shown(projected: &crate::memory::project::Projected) -> Vec<(String, String, Vec<String>)> {
    projected
        .messages
        .iter()
        .map(|message| {
            let (role, text) = message_text(message);
            let mut commands = Vec::new();
            if let ModelMessage::Journal {
                message: dekopon_model::replay::ReplayMessage::Assistant { calls, .. },
            } = message
            {
                commands.extend(calls.iter().map(|call| text_of(&call.arguments)));
            }
            (role, text, commands)
        })
        .collect()
}

const CUT_WARNING: &str = "[gateway: result cut to save room; read it again if needed]";
const STATUS_BUDGETS: [(&str, usize); 2] =
    [("\n[failed, script continued: gh exit 3]", 164), ("", 114)];

#[test]
fn replay_treats_a_quoted_exit_code_in_a_fetched_file_as_text() {
    use dekopon_agent::memory::Tool;

    let rows = "result row\n".repeat(220);
    let file = format!("{rows}[exit code: 9]\n{rows}");
    let (_dir, journal) = crate::memory::journal::records::tests::journal();
    let mut turn = captured("First", Some("Done"));
    turn.original.insert(
        1,
        exchange("fetch", Tool::FetchChatAsset, r#"{"id":1}"#, &file),
    );
    append_captured(&journal, &dev_stem(), &[], &turn);

    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            let project = |budget| project_reviews(&journal, projection, &[], 8, budget, strategy);
            for (budget, room) in [(122, 72), (124, 74)] {
                let messages = shown(&project(budget));
                assert_eq!(messages[2].0, "tool");
                let cut = &messages[2].1;
                assert!(cut.len() <= room);
                assert!(cut.contains(CUT_WARNING) || cut.contains(" tokens truncated…"));
                assert!(!cut.contains("[exit code:"), "{strategy} {budget}: {cut}");
                assert!(cut.contains("result row"), "{strategy} {budget}: {cut}");
            }
            assert_eq!(shown(&project(8192))[2].1, file);
        }
    }
}

#[test]
fn replay_keeps_the_cut_warning_even_when_the_failed_command_and_exit_do_not_fit() {
    let ending = "[failed, script continued: gh exit 3]\n[exit code: 0]";
    let first = format!("{}\n{ending}", "result row\n".repeat(220));
    let second = "y".repeat(2048);
    let (_dir, journal) = crate::memory::journal::records::tests::journal();
    append_review(&journal, "First", &first);
    append_review(&journal, "Second", &second);

    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            let project = |budget| project_reviews(&journal, projection, &[], 8, budget, strategy);
            let with_ending = format!("{CUT_WARNING}\n{ending}");
            for (budget, expected) in [(2130, CUT_WARNING), (2911, &with_ending), (8192, &first)] {
                let projected = project(budget);
                let messages = shown(&projected);
                assert_eq!(messages.len(), 8);
                assert_eq!(messages[1].2, ["{}"]);
                assert_eq!(messages[2].0, "tool");
                assert_eq!(messages[2].1, expected, "{strategy} {budget}");
                assert_eq!(messages[5].2, ["{}"]);
                assert_eq!(messages[6].1, second);
            }
            let short = shown(&project(2910));
            assert_eq!(short.len(), 8);
            let cut = &short[2].1;
            assert!(cut.len() < with_ending.len() && cut.ends_with(CUT_WARNING));
            assert!(!cut.contains("[exit code:"));
            assert_eq!(short[6].1, second);
        }
    }
}

#[test]
fn replay_keeps_the_failure_and_exit_when_only_the_receipt_must_go() {
    use dekopon_agent::memory::{Item, Outcome, Tool};
    use dekopon_core::spool::{CopyStatus, Receipt};

    let receipt = Receipt {
        bytes: 4096,
        lines: 1,
        copy: CopyStatus::Whole {
            id: "example".into(),
        },
    };
    for (failure, budget) in STATUS_BUDGETS {
        let (_dir, journal) = crate::memory::journal::records::tests::journal();
        let mut review = captured("First", Some("Done"));
        let preview = format!("{}{failure}", "x".repeat(2048));
        let mut item = exchange("run", Tool::Bash, "{}", &preview);
        let Item::Exchange(run) = &mut item else {
            unreachable!()
        };
        run.result.outcome = Outcome::Exit(7);
        run.result.receipt = Some(receipt.clone());
        review.original.insert(1, item);
        append_captured(&journal, &dev_stem(), &[], &review);
        let ending = format!("{CUT_WARNING}{failure}\n{receipt}\n[exit code: 7]");
        let compact = format!("{CUT_WARNING}{failure}\n[exit code: 7]");
        for strategy in dekopon_core::tool_output::builtins().into_keys() {
            for projection in PROJECTIONS {
                let project =
                    |bytes| project_reviews(&journal, projection, &[], 8, bytes, strategy);
                let short = &shown(&project(budget - 1))[2].1;
                assert!(short.len() < compact.len() && short.ends_with(CUT_WARNING));
                assert!(!short.contains("[exit code:"));
                assert_eq!(shown(&project(budget))[2].1, compact, "{strategy} {budget}");
                let result = &shown(&project(1024))[2].1;
                assert!(result.ends_with(&ending), "{strategy}: {result}");
                assert_eq!(result.matches("[exit code:").count(), 1);
                assert_eq!(result.matches("[incomplete:").count(), 1);
            }
        }
    }
}

#[test]
fn replay_keeps_the_script_status_before_spending_room_on_helper_reports() {
    let helper = "\n[helper completed · example]";
    let quote = "quoted\n[failed, script continued: probe exit 1]\n[exit code: 9]\n";
    for (failure, budget) in STATUS_BUDGETS {
        let status = format!("{failure}\n[exit code: 0]");
        for (prefix, report) in [("", helper), ("", ""), (quote, "")] {
            let (_dir, journal) = crate::memory::journal::records::tests::journal();
            let text = format!("{prefix}{}{status}{report}", "result row\n".repeat(220));
            append_review(&journal, "First", &text);
            for strategy in dekopon_core::tool_output::builtins().into_keys() {
                for projection in PROJECTIONS {
                    let project =
                        |bytes| project_reviews(&journal, projection, &[], 8, bytes, strategy);
                    assert_eq!(
                        shown(&project(budget))[2].1,
                        format!("{CUT_WARNING}{status}"),
                        "{strategy}"
                    );
                    let result = &shown(&project(1024))[2].1;
                    assert!(result.contains("result row"));
                    assert!(result.ends_with(&format!("{CUT_WARNING}{status}{report}")));
                }
            }
        }
    }
}

#[test]
fn two_long_turns_over_budget_keep_both_dialogues_and_cut_only_the_older_results() {
    let diff = "x".repeat(2048);
    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            for budget in [2500, 4000] {
                let (_dir, journal) = crate::memory::journal::records::tests::journal();
                append_review(&journal, "First", &diff);
                append_review(&journal, "Second", &diff);
                let projected = project_reviews(&journal, projection, &[], 8, budget, strategy);
                assert!(projected.repacked && projected.omitted.is_empty());
                let shown = shown(&projected);
                let row = |role: &str, text: &str, commands: &[&str]| {
                    let commands = commands.iter().map(|text| (*text).to_owned()).collect();
                    (role.to_owned(), text.to_owned(), commands)
                };
                let cut = &shown[2].1;
                assert!(cut.len() < diff.len());
                assert!(
                    cut.contains(if strategy == "codex" {
                        " tokens truncated…"
                    } else {
                        "[gateway: result cut to save room; read it again if needed]"
                    }),
                    "{strategy} {budget}: {cut}"
                );
                assert_eq!(
                    shown,
                    [
                        row("user", "First", &[]),
                        row("assistant", "", &["{}"]),
                        row("tool", cut, &[]),
                        row("assistant", "Done", &[]),
                        row("user", "Second", &[]),
                        row("assistant", "", &["{}"]),
                        row("tool", &diff, &[]),
                        row("assistant", "Done", &[]),
                    ]
                );
            }
        }
    }
}

#[test]
fn a_cut_turn_keeps_its_bytes_until_the_next_repack_cuts_it_from_the_whole_again() {
    let diff = "x".repeat(2048);
    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            for hot_turns in [2, 8] {
                let (_dir, journal) = crate::memory::journal::records::tests::journal();
                let project = |prior: &[crate::memory::project::PriorRecord], budget| {
                    project_reviews(&journal, projection, prior, hot_turns, budget, strategy)
                };
                append_review(&journal, "First", &diff);
                append_review(&journal, "Second", &diff);
                let mut before = project(&[], 4000);
                assert!(before.repacked);
                for question in ["Hello", "Thanks"] {
                    append_captured(&journal, &dev_stem(), &[], &captured(question, Some("Hi")));
                    let after = project(&before.prior, 4000);
                    assert!(!after.repacked);
                    let kept = shown(&before);
                    assert_eq!(shown(&after)[..kept.len()], kept);
                    before = after;
                }
                let tighter = project(&before.prior, 3000);
                assert!(tighter.repacked);
                assert_eq!(shown(&tighter), shown(&project(&[], 3000)));
            }
        }
    }
}

#[test]
fn a_turn_whose_dialogue_alone_does_not_fit_is_dropped_and_the_rest_is_cut_only_if_still_over() {
    let diff = "x".repeat(2048);
    for projection in PROJECTIONS {
        for questions in [&["Last"][..], &["Middle", "Last"]] {
            let (_dir, journal) = crate::memory::journal::records::tests::journal();
            let first = append_review(&journal, &"q".repeat(3000), &diff);
            for question in questions {
                append_review(&journal, question, &diff);
            }
            let projected = project_reviews(&journal, projection, &[], 8, 2500, "codex");
            assert_eq!(projected.omitted, [first]);
            let shown = shown(&projected);
            let texts = |role: &str| {
                let rows = shown.iter().filter(|row| row.0 == role);
                rows.map(|row| row.1.as_str()).collect::<Vec<_>>()
            };
            assert_eq!(texts("user"), questions);
            let results = texts("tool");
            assert_eq!(results.len(), questions.len());
            assert_eq!(results.last(), Some(&diff.as_str()));
        }
    }
}

#[test]
fn the_newest_turn_that_fits_alone_stays_whole_while_older_turns_are_cut_then_dropped() {
    let diff = "x".repeat(2048);
    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            let (_dir, journal) = crate::memory::journal::records::tests::journal();
            let mut prior = Vec::new();
            let mut ids = Vec::new();
            for turn in 1..=6_usize {
                let question = format!("{turn}{}", "q".repeat(700));
                ids.push(append_review(&journal, &question, &diff));
                let projected = project_reviews(&journal, projection, &prior, 8, 4000, strategy);
                assert_eq!(projected.omitted, ids[..turn.saturating_sub(2)]);
                let shown = shown(&projected);
                let results: Vec<_> = shown.iter().filter(|row| row.0 == "tool").collect();
                let (newest, older) = results.split_last().unwrap();
                assert_eq!(newest.1, diff, "{strategy} turn {turn}");
                assert_eq!(older.len(), turn.min(2) - 1);
                assert!(older.iter().all(|row| row.1.len() < diff.len()));
                prior = projected.prior;
            }
        }
    }
}

#[test]
fn a_newest_turn_too_big_by_itself_is_cut_before_any_older_turn_is_dropped() {
    let diff = "x".repeat(2048);
    let long = "y".repeat(5000);
    for strategy in dekopon_core::tool_output::builtins().into_keys() {
        for projection in PROJECTIONS {
            for older in [&["First"][..], &["First", "Second", "Third"]] {
                let (_dir, journal) = crate::memory::journal::records::tests::journal();
                for question in older {
                    append_review(&journal, question, &diff);
                }
                append_review(&journal, "Last", &long);
                let project = |prior: &[crate::memory::project::PriorRecord]| {
                    project_reviews(&journal, projection, prior, 8, 4000, strategy)
                };
                let projected = project(&[]);
                assert!(projected.repacked && projected.omitted.is_empty());
                let kept = shown(&projected);
                let questions: Vec<_> = older.iter().copied().chain(["Last"]).collect();
                assert_eq!(kept.len(), questions.len() * 4);
                for (turn, question) in kept.chunks(4).zip(questions) {
                    let whole = if question == "Last" { &long } else { &diff };
                    let [asked, called, result, answered] = turn else {
                        unreachable!()
                    };
                    assert_eq!((asked.0.as_str(), asked.1.as_str()), ("user", question));
                    assert_eq!(called.2, ["{}"]);
                    assert_eq!(result.0, "tool");
                    assert!(!result.1.is_empty() && result.1.len() < whole.len());
                    assert_eq!(answered.1, "Done");
                }
                append_captured(&journal, &dev_stem(), &[], &captured("Thanks", Some("Hi")));
                let after = project(&projected.prior);
                assert!(!after.repacked);
                assert_eq!(shown(&after)[..kept.len()], kept);
            }
        }
    }
}

#[test]
fn an_oversized_latest_review_keeps_dialogue_and_ordered_call_pairs() {
    use dekopon_agent::memory::Tool;
    use dekopon_model::replay::ReplayMessage;

    let (_dir, journal) = crate::memory::journal::records::tests::journal();
    let mut review = captured("Review", Some("Done"));
    let diff = "é".repeat(1024);
    let ids = ["diff", "check", "status"];
    review
        .original
        .splice(1..1, ids.map(|id| exchange(id, Tool::Bash, "{}", &diff)));
    append_captured(&journal, &dev_stem(), &[], &review);
    for projection in PROJECTIONS {
        let projected = project_reviews(&journal, projection, &[], 8, 3073, "codex");
        assert!(projected.repacked && projected.omitted.is_empty());
        assert_eq!(projected.bytes, 2304);
        let [
            question,
            ModelMessage::Journal {
                message: ReplayMessage::Assistant { calls, .. },
            },
            results @ ..,
            answer,
        ] = projected.messages.as_slice()
        else {
            panic!("expected the review and its tool results");
        };
        assert_eq!(message_text(question).1, "Review");
        assert_eq!(message_text(answer).1, "Done");
        assert_eq!(calls.len(), ids.len());
        assert_eq!(results.len(), ids.len());
        for ((call, result), expected) in calls.iter().zip(results).zip(ids) {
            assert_eq!(call.id.as_str(), expected);
            assert_eq!(text_of(&call.arguments), "{}");
            let ModelMessage::Journal {
                message: ReplayMessage::Tool { id, .. },
            } = result
            else {
                panic!("expected a tool result");
            };
            assert_eq!(id, &call.id);
        }
        let cut = |kept: usize, tokens: usize| {
            let side = "é".repeat(kept);
            format!("{side}\n…{tokens} tokens truncated…\n{side}")
        };
        assert_eq!(message_text(&results[0]).1, cut(7, 505));
        assert_eq!(message_text(&results[1]).1, cut(39, 473));
        assert_eq!(message_text(&results[2]).1, diff);
    }
}

fn call_pairs(body: &Value) -> (BTreeMap<String, usize>, BTreeMap<String, usize>) {
    let mut calls = BTreeMap::new();
    let mut results = BTreeMap::new();
    for message in body["messages"].as_array().unwrap() {
        for call in message["tool_calls"].as_array().into_iter().flatten() {
            *calls
                .entry(call["id"].as_str().unwrap().to_owned())
                .or_insert(0) += 1;
            assert!(
                serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap())
                    .is_ok()
            );
        }
        if message["role"] == "tool" {
            *results
                .entry(message["tool_call_id"].as_str().unwrap().to_owned())
                .or_insert(0) += 1;
        }
    }
    (calls, results)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_degrade_never_orphans_a_call() {
    use dekopon_agent::memory::{Item, Kept, Tool};
    let journal_dir = temporary();
    let journal =
        crate::journal::Journal::open(journal_dir.path(), Duration::from_secs(3600)).unwrap();
    let stem = dev_stem();
    let grant = crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper"]));
    let key = dekopon_model::model::ModelKey::new(
        dekopon_model::model::Backend::OpenRouter,
        "vendor/model",
    );
    for turn in 0..4 {
        let original = vec![
            Item::User(Kept::new(
                &format!("question {turn} {}", "q".repeat(300)),
                usize::MAX,
            )),
            exchange(
                &format!("bash-{turn}"),
                Tool::Bash,
                &json!({"command": format!("printf {turn}")}).to_string(),
                &"r".repeat(600),
            ),
            exchange(
                &format!("wake-{turn}"),
                Tool::Wake,
                &json!({"in": "1h"}).to_string(),
                "scheduled",
            ),
            exchange(
                &format!("rejected-{turn}"),
                Tool::Rejected(Kept::new("mystery_tool", usize::MAX)),
                "not an object",
                "unknown tool",
            ),
            Item::Assistant(Kept::new(&format!("answer {turn}"), usize::MAX)),
        ];
        journal
            .append(
                &stem,
                &crate::journal::Entry {
                    at: SystemTime::now(),
                    grant: &grant,
                    captured: &dekopon_agent::prompt::CapturedTurn {
                        original,
                        model: key.clone(),
                    },
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                },
            )
            .unwrap()
            .unwrap();
    }
    let vendor = vendor(Vec::new()).await;
    let client = Arc::new(dekopon_model::inference::ModelClient::OpenRouter(
        dekopon_model::openrouter::OpenRouterClient::new(
            "vendor/model",
            "router-test-token".to_owned(),
            Duration::from_secs(10),
            Default::default(),
            &[],
        )
        .unwrap()
        .with_loopback_endpoint(&vendor.endpoint)
        .unwrap(),
    ));
    let snapshot = journal.record_snapshot(&stem, false).unwrap().unwrap();
    let (_cancel, cancelled) = tokio::sync::watch::channel(false);
    let model = Arc::new(dekopon_model::blocking::BlockingModel::new(
        Arc::clone(&client),
        tokio::runtime::Handle::current(),
        cancelled,
        Duration::from_secs(10),
    ));
    let mut budget = 64 * 1024;
    let mut sent = 0;
    loop {
        let projected = crate::memory::project::project(&crate::memory::project::ProjectionInput {
            thread_reader: None,
            projection: crate::config::memory::JournalProjection::Ladder,
            file: &snapshot.file,
            records: &snapshot.records,
            prior: &[],
            hot_turns: 2,
            max_turns: 12,
            max_bytes: budget,
            model: &key,
            assets: None,
        })
        .unwrap();
        assert!(projected.bytes <= budget as u64);
        let mut messages = vec![ModelMessage::system("Answer briefly.")];
        messages.extend(projected.messages);
        messages.push(ModelMessage::user("next question"));
        let model = Arc::clone(&model);
        tokio::task::spawn_blocking(move || {
            model.complete(&messages, &[], &CompletionOptions::default(), &mut |_| {
                ControlFlow::Continue(())
            })
        })
        .await
        .unwrap()
        .expect("the vendor accepts the encoded body");
        sent += 1;
        let body = vendor.bodies.lock()[sent - 1].clone();
        let (calls, results) = call_pairs(&body);
        assert_eq!(calls, results, "budget {budget}: {body}");
        assert!(calls.values().all(|count| *count == 1), "budget {budget}");
        if budget == 1 {
            break;
        }
        budget = (budget / 2).max(1);
    }
    assert!(sent > 10);
}

#[test]
fn a_narrowed_grant_stops_admission_past_side_lines() {
    use dekopon_agent::memory_tools::{MemoryRefusal, MemoryTools as _, Rung, Target};
    let journal_dir = temporary();
    let journal = Arc::new(
        crate::journal::Journal::open(journal_dir.path(), Duration::from_secs(3600)).unwrap(),
    );
    let stem = dev_stem();
    let wide = crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper", "extra.cap"]));
    let narrow = crate::memory::record::GrantDigest::of(&granted(&["cli-probe.upper"]));
    let append = |grant: &crate::memory::record::GrantDigest, text: &str| {
        journal
            .append(
                &stem,
                &crate::journal::Entry {
                    at: SystemTime::now(),
                    grant,
                    captured: &captured(text, Some("answer")),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                },
            )
            .unwrap()
            .unwrap()
            .id
    };
    let side_lines = |record: crate::memory::record::RecordId| {
        journal
            .write_pin(
                &stem,
                crate::memory::record::PinLine {
                    at_ms: 1,
                    record,
                    pin: Some(Rung::Metadata),
                    subject: crate::memory::record::Subject::Record,
                },
            )
            .unwrap();
        journal
            .write_choice(
                &stem,
                crate::memory::record::ChoiceLine {
                    at_ms: 1,
                    record,
                    choice: Rung::Metadata,
                },
            )
            .unwrap();
    };
    let recalled = |grant: &crate::memory::record::GrantDigest| {
        journal
            .recall(
                &stem,
                &crate::memory::journal::records::Audience::Grant(grant.clone()),
                window(),
                SystemTime::now(),
            )
            .unwrap()
    };
    let tools = |grant: &crate::memory::record::GrantDigest| {
        crate::memory::journal::JournalMemoryTools::new(
            &journal,
            stem.clone(),
            crate::memory::journal::tools::Admission {
                audience: crate::memory::journal::records::Audience::Grant(grant.clone()),
                horizon_ms: 0,
            },
        )
    };
    let wide_record = append(&wide, "wide-canary");
    side_lines(wide_record);
    let narrow_record = append(&narrow, "narrow");
    side_lines(narrow_record);
    let after_narrowing = recalled(&narrow);
    let records = &after_narrowing.snapshot.as_ref().unwrap().records;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].header.id, narrow_record);
    assert_eq!(records[0].header.pin, Some(Rung::Metadata));
    assert!(after_narrowing.grant_boundary);
    let narrowed = tools(&narrow);
    assert!(matches!(
        narrowed.read(Target::Record(wide_record.0.get()), "native", None),
        Err(MemoryRefusal::RecordIneligible)
    ));
    assert!(matches!(
        narrowed.set_pin(Target::Record(wide_record.0.get()), "metadata"),
        Err(MemoryRefusal::RecordIneligible)
    ));
    assert!(
        narrowed
            .read(Target::Record(narrow_record.0.get()), "native", None)
            .is_ok()
    );
    assert!(narrowed.take_pins().is_empty());
}

#[tokio::test(start_paused = true)]
async fn asset_summaries_go_only_to_the_summaries_model() {
    use crate::{
        asset::{AssetAccess, AssetFence},
        config::memory::{AttachmentSummaries, Toggle},
        memory::{
            generation::{Deferred, PostReply, drain},
            record::GrantDigest,
        },
    };
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal_dir = temporary();
    let (broker, mut frames) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let reply = vendor(Vec::new()).await;
    let summary = vendor((0..4).map(|_| router_answer("description")).collect()).await;
    let decoy = vendor(Vec::new()).await;
    let mut runner = Arc::into_inner(journaled_runner(
        broker,
        Arc::new(crate::session::ConfiguredModels::default()),
        journal_dir.path(),
    ))
    .unwrap();
    let journal = Arc::clone(runner.journal.as_ref().unwrap());
    let counts = Arc::<Counts>::default();
    let (sender, dispatcher) = crate::memory::engine::channel(
        Arc::clone(&journal),
        Arc::clone(&runner.assets),
        Arc::clone(&counts),
        8.try_into().unwrap(),
        1.try_into().unwrap(),
    );
    let mut routes = RoutingTable::default();
    for (name, vendor) in [("reply", &reply), ("summary", &summary), ("decoy", &decoy)] {
        routes.mount_for_test(name.into(), Arc::new(serde_json::from_value(json!({"kind":"openaiCompatible","name":name,"endpoint":vendor.endpoint,"model":"fixture","modalities":["image"],"timeoutMs":60000})).unwrap()));
    }
    let mut owned = tokio::task::JoinSet::new();
    dispatcher.start(
        crate::gateway::CurrentGeneration::boot(Arc::new(routes), Arc::default()),
        Arc::new(ModelCache::new(Arc::new(
            crate::session::ConfiguredModels::default(),
        ))),
        Arc::clone(&runner.thread_owner),
        runner.shell_threads.clone(),
        &mut owned,
    );
    runner.summaries = Some(sender);
    let key = private_conversation_key("dev", "only-summary", SUBJECT);
    let stem = key.journal_stem();
    let grant = GrantDigest::of(&[]);
    let access = AssetAccess::persistent(
        key.clone(),
        1,
        Arc::new(AssetFence::new().with_grant(grant.hex())),
    );
    let registered = runner.assets.assets_for_access(
        &access,
        vec![pending("sender-name-canary.png", "image/png", 6)],
        Instant::now(),
    );
    drop(
        runner
            .assets
            .admit(&access, registered.arrived[0], b"pixels")
            .unwrap(),
    );
    let mut plan = crate::memory::generation::plan(&summarized_route(2), None).unwrap();
    plan.parts = vec![64.try_into().unwrap(), 128.try_into().unwrap()];
    let post = |plan, arrivals, recalled| Deferred {
        record: Some(PostReply {
            key: key.clone(),
            granted: Vec::new(),
            access: access.clone(),
            publication: None,
            captured: captured("conversation-canary", Some("delivered-reply-canary")),
            next_notice: None,
            retirements_told: Vec::new(),
            arrivals,
            attachments: AttachmentSummaries {
                images: Toggle::Summarize,
                documents: Toggle::Summarize,
            },
            room_message: None,
            plan,
            recalled,
        }),
        ..Deferred::default()
    };
    assert!(journal.record_snapshot(&stem, true).unwrap().is_none());
    drain(&runner, post(Some(plan), vec![registered.arrived], None)).await;
    for part in 0..2 {
        let generated = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let joined = counts.joined.notified();
                let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
                let head = &snapshot.records[0];
                if let Slot::Generated(_) =
                    &head.header.arrived[0].join(&head.asset_lines).summaries[part]
                {
                    break;
                }
                joined.await;
            }
        })
        .await;
        if generated.is_err() {
            let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
            let head = &snapshot.records[0];
            panic!(
                "the file's part {} was not summarized\nfile: {:?}\nrecord: {:?}\nfiles enqueued: {:?}, deferred: {:?}; summaries evicted: {:?}\n{}",
                part + 1,
                head.header.arrived[0].join(&head.asset_lines).summaries,
                head.slots(crate::memory::record::Subject::Record),
                counts.asset_enqueued,
                counts.asset_deferred,
                counts.evicted,
                capture.text(),
            );
        }
        runner.summaries.as_ref().unwrap().wait_assets().await;
        if part == 0 {
            let recalled = journal.record_snapshot(&stem, true).unwrap();
            drain(&runner, post(None, vec![Vec::new()], recalled)).await;
        }
    }
    let bodies = summary.bodies.lock().clone();
    assert_eq!(bodies.len(), 4);
    let files: Vec<_> = bodies
        .iter()
        .filter(|body| {
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["content"].as_array().is_some())
        })
        .collect();
    assert_eq!(files.len(), 2);
    for (index, body) in files.iter().enumerate() {
        assert_asset_summary_request(body, index);
    }
    assert!(reply.bodies.lock().is_empty());
    assert!(decoy.bodies.lock().is_empty());
    assert!(frames.try_recv().is_err(), "summaries sent no broker frame");
    owned.shutdown().await;
}

fn assert_asset_summary_request(body: &Value, index: usize) {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    assert_eq!(body["model"], "fixture");
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[1]["role"], "user");
    let image = &messages[1]["content"][0];
    assert_eq!(image["type"], "image_url");
    let url = image["image_url"]["url"].as_str().unwrap();
    assert_eq!(
        STANDARD
            .decode(url.strip_prefix("data:image/png;base64,").unwrap())
            .unwrap(),
        b"pixels"
    );
    let text = messages[0]["content"].as_str().unwrap();
    assert_eq!(
        text.contains("Earlier, shorter descriptions:\ndescription"),
        index == 1
    );
    for canary in [
        "conversation-canary",
        "delivered-reply-canary",
        "sender-name-canary",
        "files.slack.com",
    ] {
        assert!(!body.to_string().contains(canary));
    }
}

#[tokio::test(start_paused = true)]
async fn a_native_pin_replays_the_file_and_shares_the_request_bound() {
    use crate::{
        asset::{MemoryAssets, retention_tests::NoScripts},
        memory::{
            engine::tests::assets::World,
            journal::{JournalMemoryTools, records::tests::fixture, tools::Admission},
            project::{ProjectionInput, project},
        },
    };
    use dekopon_agent::{
        memory_tools::{MemoryTools as _, Target},
        prompt::{SessionInputs, run_prompt_session},
    };
    let world = World::with_budget(64 * 1024 * 1024);
    let header = world.arrive(&["image/png"; 5], None, 1);
    let size = 36 * 1024 * 1024 / 5;
    for (index, asset) in header.arrived.iter().enumerate() {
        drop(
            world
                .store
                .admit(
                    &world.access,
                    asset.number.get(),
                    &vec![(index + 1) as u8; size],
                )
                .unwrap(),
        );
    }
    let tools = JournalMemoryTools::new(
        &world.journal,
        world.stem.clone(),
        Admission {
            audience: crate::memory::journal::records::Audience::Grant(fixture().grant),
            horizon_ms: 0,
        },
    )
    .with_assets(MemoryAssets {
        store: Arc::clone(&world.store),
        access: world.access.clone(),
        native_inputs: crate::asset::NativeInputs::ALL,
    });
    for asset in &header.arrived {
        tools
            .set_pin(Target::Asset(asset.number), "native")
            .unwrap();
    }
    for (id, pin) in tools.take_pins() {
        assert!(world.journal.write_pin_for(&world.stem, pin, id).unwrap());
    }
    world.arrive(&["application/pdf"], Some(&vec![9; 6 * 1024 * 1024]), 1);
    let snapshot = world.snapshot();
    let make_projection = |prior| {
        project(&ProjectionInput {
            thread_reader: None,
            projection: crate::config::memory::JournalProjection::Ladder,
            file: &snapshot.file,
            records: &snapshot.records,
            prior,
            hot_turns: 1,
            max_turns: 4,
            max_bytes: 64 * 1024,
            model: &fixture().model,
            assets: Some(MemoryAssets {
                store: Arc::clone(&world.store),
                access: world.access.clone(),
                native_inputs: crate::asset::NativeInputs::ALL,
            }),
        })
        .unwrap()
    };
    let first = make_projection(&[]);
    assert_eq!(first.assets.native_bytes, (size * 5) as u64);
    assert_eq!(first.assets.rungs.native, 5);
    let models = ModelScript::new([
        tool_call("pdf", "fetch_chat_asset", json!({"id":6})),
        answer("done"),
        answer("again"),
    ]);
    models.capture_images.store(true, Ordering::Relaxed);
    let session_assets = || {
        SessionAssets::new(
            Arc::clone(&world.store),
            world.access.clone(),
            None,
            tokio::runtime::Handle::current(),
            crate::asset::NativeInputs::ALL,
        )
    };
    let current = tokio::runtime::Handle::current();
    let (_cancel, cancelled) = tokio::sync::watch::channel(false);
    let model = models
        .build_bound(&Arc::new(model_config()), current, cancelled)
        .unwrap();
    let prior = first.prior.clone();
    let runner = Arc::clone(&models);
    let first_assets = session_assets();
    tokio::task::spawn_blocking(move || {
        run_prompt_session(
            model.as_ref(),
            &NoScripts,
            SessionInputs::new(
                "fetch the PDF",
                PromptLimits {
                    max_steps: 3,
                    max_capability_calls: 0,
                },
            )
            .with_assets(&first_assets)
            .with_native_asset_bytes(first.assets.native_bytes as usize),
            &first.messages,
        )
        .0
        .unwrap();
        let refused = tool_message(&runner, 1);
        assert!(refused.contains("the model request would exceed the 40 MiB decoded asset limit"));
    })
    .await
    .unwrap();
    let next = make_projection(&prior);
    assert_eq!(next.assets.native_bytes, (size * 5) as u64);
    let current = tokio::runtime::Handle::current();
    let (_cancel, cancelled) = tokio::sync::watch::channel(false);
    let model = models
        .build_bound(&Arc::new(model_config()), current, cancelled)
        .unwrap();
    let session_assets = session_assets();
    tokio::task::spawn_blocking(move || {
        run_prompt_session(
            model.as_ref(),
            &NoScripts,
            SessionInputs::new(
                "again",
                PromptLimits {
                    max_steps: 1,
                    max_capability_calls: 0,
                },
            )
            .with_assets(&session_assets)
            .with_native_asset_bytes(next.assets.native_bytes as usize),
            &next.messages,
        )
        .0
        .unwrap()
    })
    .await
    .unwrap();
    let images = models.image_bytes.lock();
    assert_eq!(images.len(), 15);
    assert_eq!(&images[..5], &images[10..]);
    assert_eq!(models.requests(), 3);
}

const ROOT: &str = "1700000000.000001";
const REPLY: &str = "1700000000.000002";

fn threaded(kind: ConversationKind, id: &str, text: &str) -> InboundMessage {
    let mut inbound = message(text);
    inbound.conversation.kind = kind;
    inbound.conversation.thread = Some(ROOT.to_owned());
    inbound.message_id = MessageId::Native(id.to_owned());
    inbound
}

fn native_stop(inbound: &InboundMessage) -> crate::transport::CancelRequest {
    crate::transport::CancelRequest {
        transport: inbound.transport.clone(),
        place: crate::transport::StopPlace::Conversation(inbound.conversation.clone()),
        subject: inbound.subject.name().canonical().to_owned(),
        via: CancelVia::NativeStop,
    }
}

fn assert_recalls_the_stopped_request(prompt: &[(String, String)], request: &str) {
    let opening = &prompt.last().unwrap().1;
    assert_eq!(
        opening
            .matches("the previous turn stopped before answering: the person stopped it")
            .count(),
        1,
        "{opening}"
    );
    assert!(
        !opening.contains("your previous answer was stopped"),
        "{opening}"
    );
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "user" && text.contains(request)),
        "{prompt:?}"
    );
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "assistant" && text == crate::session::STOPPED_REPLY),
        "{prompt:?}"
    );
    assert!(
        !prompt
            .iter()
            .any(|(_, text)| text.contains("none are in your memory")),
        "{prompt:?}"
    );
}

async fn stop_first_turn(
    runner: &Arc<SessionRunner>,
    route: &crate::routes::BoundRoute,
    first: InboundMessage,
    entered: impl std::future::Future<Output = ()>,
) -> tokio::task::JoinHandle<()> {
    let stop = native_stop(&first);
    let turn = tokio::spawn(run_session(
        Arc::clone(runner),
        route.clone(),
        first,
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    ));
    entered.await;
    assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
    turn
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dm_turn_stopped_after_an_exchange_leaves_its_work_but_not_its_draft_to_the_next_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::at_request(
        [
            script_call("printf %s%s kum quat"),
            answer("superseded draft"),
            tool_call("sleep-call", "bash", json!({"command": "sleep 300"})),
            answer("recalled"),
        ],
        2,
    );
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.steering = crate::config::Steering::Boundary;
    let first = threaded(
        ConversationKind::DirectMessage,
        ROOT,
        "summarize the report",
    );
    let turn = stop_first_turn(&runner, &route, first, async {
        model.wait_until_entered().await;
        run_session(
            Arc::clone(&runner),
            route.clone(),
            threaded(
                ConversationKind::DirectMessage,
                "1700000000.000003",
                "and the appendix",
            ),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        model.release();
        until("the steer is taken", || model.requests() == 3).await;
    })
    .await;
    turn.await.unwrap();
    run_session(
        runner,
        route,
        threaded(ConversationKind::DirectMessage, REPLY, "go on"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let prompt = model.prompt(3);
    assert_recalls_the_stopped_request(&prompt, "summarize the report");
    for (role, kept) in [("user", "and the appendix"), ("tool", "kumquat")] {
        assert!(
            prompt
                .iter()
                .any(|(seen, text)| seen == role && text.contains(kept)),
            "{prompt:?}"
        );
    }
    assert!(
        !prompt
            .iter()
            .any(|(_, text)| text.contains("superseded draft")),
        "{prompt:?}"
    );
}

async fn go_on_after_a_stop_mid_script(script: &str) -> (String, Vec<RequestEnvelope>) {
    let directory = temporary();
    let journal = temporary();
    let listing = || {
        ResponseEnvelope::capabilities(
            vec![capability("cli-probe.upper"), capability("fs.read")],
            vec!["probe".to_owned(), "fs".to_owned()],
            BTreeMap::new(),
        )
    };
    let printed = |stdout: &str| rendered(stdout, "", 0);
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![listing(), printed("saved note-1\n"), printed(""), listing()],
    )
    .await;
    let vendor = vendor(vec![
        router_call("cut-off", script),
        router_answer("recalled"),
    ])
    .await;
    let runner = journaled_runner(broker, Arc::new(Router::new(&vendor)), journal.path());
    let route = router_route(window());
    let mut requests = Vec::new();
    stop_first_turn(&runner, &route, message("save two notes"), async {
        tokio::time::timeout(Duration::from_secs(20), async {
            while requests.len() < 3 {
                requests.push(observed.recv().await.unwrap());
            }
        })
        .await
        .expect("the script checks again only after its first note is saved and printed");
    })
    .await
    .await
    .unwrap();
    run_session(
        runner,
        route,
        message("go on"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    while let Ok(request) = observed.try_recv() {
        requests.push(request);
    }
    (replayed_output(&vendor, script), requests)
}

fn replayed_output(vendor: &Vendor, script: &str) -> String {
    let bodies = vendor.bodies.lock();
    let next = bodies.last().unwrap()["messages"].as_array().unwrap();
    let call = next
        .iter()
        .filter_map(|message| message["tool_calls"].as_array())
        .flatten()
        .find(|call| call["id"] == "cut-off")
        .expect("the stopped script is replayed");
    assert_eq!(
        serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap()).unwrap(),
        json!({"command": script})
    );
    cut_off_output(next)
        .expect("the stopped script's output is replayed")
        .to_owned()
}

fn cut_off_output(messages: &[Value]) -> Option<&str> {
    messages
        .iter()
        .find(|message| message["tool_call_id"] == "cut-off")
        .and_then(|message| message["content"].as_str())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_script_keeps_its_shortened_output_without_asking_the_broker_to_save_it() {
    let (output, requests) = go_on_after_a_stop_mid_script(
        r#"awk 'BEGIN { for (i = 0; i < 3000; i++) printf "%033d\n", i }'; probe save note-1; probe check; sleep 300"#,
    )
    .await;
    for kept in [
        "\nsaved note-1\n",
        "\ndekopon-shell: script cancelled\n",
        "\n[incomplete: ",
        "the turn was stopped",
    ] {
        assert!(output.contains(kept), "{output}");
    }
    assert!(
        matches!(
            requests
                .iter()
                .map(|sent| &sent.request)
                .collect::<Vec<_>>()[..],
            [
                BrokerRequest::Capabilities { .. },
                BrokerRequest::Run { .. },
                BrokerRequest::Run { .. },
                BrokerRequest::Capabilities { .. },
            ]
        ),
        "{requests:?}"
    );
}

async fn unanswered_write(directory: &Path) -> (ResolvedBroker, Arc<HeldRun>) {
    let listing = || {
        plain_response(ResponseEnvelope::capabilities(
            vec![capability("cli-probe.upper")],
            vec!["probe".to_owned()],
            BTreeMap::new(),
        ))
    };
    let late = plain_response(rendered("", "", 0));
    let write = Arc::new(HeldRun {
        command: Some((
            "probe",
            ["save", "note-1"]
                .map(|arg| dekopon_broker_protocol::Arg::Text(arg.into()))
                .into(),
        )),
        ..HeldRun::default()
    });
    let (broker, _) = scripted_broker(
        directory,
        vec![listing(), late, listing()],
        &[],
        Some(Arc::clone(&write)),
    )
    .await;
    (broker, write)
}

const READ_39_KB: &str = r#"awk 'BEGIN { for (i = 0; i < 1150; i++) printf "%033d\n", i }'"#;

enum InterruptWrite {
    Stop { reads: usize },
    Deadline,
}

#[derive(Debug)]
struct BeforeWrite {
    output: Option<String>,
    replies: Vec<String>,
}

async fn interrupted_write(
    interrupt: InterruptWrite,
    script: &str,
    strategy: &str,
) -> Result<String, BeforeWrite> {
    let directory = temporary();
    let journal = temporary();
    let (broker, write) = unanswered_write(directory.path()).await;
    let mut route = router_route(window());
    route.tool_output = Arc::new(dekopon_core::tool_output::builtins()[strategy].clone());
    let mut responses = Vec::new();
    match interrupt {
        InterruptWrite::Stop { reads } => {
            responses
                .extend((0..reads).map(|read| router_call(&format!("read-{read}"), READ_39_KB)));
        }
        InterruptWrite::Deadline => route.script_timeout = Duration::from_secs(2),
    }
    responses.extend([router_call("cut-off", script), router_answer("recalled")]);
    let vendor = vendor(responses).await;
    let runner = journaled_runner(broker, Arc::new(Router::new(&vendor)), journal.path());
    let first = message("save a note");
    let stop = native_stop(&first);
    let driver = Arc::new(RecordingDriver::default());
    let turn = run_session(
        Arc::clone(&runner),
        route.clone(),
        first,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(20);
    tokio::pin!(turn);
    tokio::select! {
        biased;
        () = &mut turn => {
            let bodies = vendor.bodies.lock();
            let output = bodies.last()
                .and_then(|body| body["messages"].as_array())
                .and_then(|messages| cut_off_output(messages))
                .map(str::to_owned);
            return Err(BeforeWrite { output, replies: driver.replies() });
        }
        entered = tokio::time::timeout_at(until, write.reached.notified()) => {
            entered.expect("turn still running without reaching the write");
        }
    }
    match interrupt {
        InterruptWrite::Stop { .. } => {
            assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
        }
        InterruptWrite::Deadline => {
            tokio::time::pause();
            tokio::time::advance(route.script_timeout + Duration::from_secs(1)).await;
            tokio::time::resume();
        }
    }
    tokio::time::timeout_at(until, turn)
        .await
        .expect("turn ends while the broker still holds the write");
    write.release.notify_one();
    match interrupt {
        InterruptWrite::Stop { .. } => {
            run_session(runner, route, message("go on"), driver).await;
        }
        InterruptWrite::Deadline => {}
    }
    Ok(replayed_output(&vendor, script))
}

#[tokio::test]
async fn a_turn_ending_before_the_write_reports_the_script_error() {
    for (interrupt, script) in [
        (
            InterruptWrite::Stop { reads: 0 },
            "printf && probe save note-1",
        ),
        (
            InterruptWrite::Deadline,
            "probe check; printf && probe save note-1",
        ),
    ] {
        let early = interrupted_write(interrupt, script, "claude")
            .await
            .unwrap_err();
        assert_eq!(
            early.output.as_deref(),
            Some("printf: a format argument is required\n[exit code: 2]")
        );
        assert_eq!(early.replies, ["recalled"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_script_names_the_command_that_may_have_gone_through() {
    for script in [
        "probe save note-1",
        "probe save note-1 2>/dev/null",
        "probe save note-1 2>&1 | tail -n 1",
        "{ probe save note-1 | cat; } >/dev/null 2>&1",
    ] {
        assert_eq!(
            interrupted_write(InterruptWrite::Stop { reads: 0 }, script, "codex")
                .await
                .expect("turn ended before probe save"),
            "probe: stopped while running; it may have completed\ndekopon-shell: script cancelled\n[exit code: 130]",
            "{script}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_the_gateways_end_cuts_leaves_what_its_script_printed_and_the_command_it_was_in() {
    let directory = temporary();
    let journal = temporary();
    let running = durable_store(directory.path());
    let (broker, write) = unanswered_write(directory.path()).await;
    let models = ModelScript::new([script_call("echo before-it; probe save note-1")]);
    let mut runner = journaled_runner(broker, Arc::new(models), journal.path());
    Arc::get_mut(&mut runner).unwrap().running =
        crate::session::Folder::new(Some(Arc::clone(&running)));
    let turn = tokio::spawn(run_session(
        Arc::clone(&runner),
        persistent_route(model_config(), window()),
        message("save a note"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(20), write.reached.notified())
        .await
        .expect("the write reaches the broker");
    runner.running.leave_files();
    assert!(runner.gate.stop_for_shutdown().is_empty());
    turn.await.unwrap();
    let left = running_rows(&directory.path().join("state"))
        .into_values()
        .next()
        .unwrap();
    for text in [
        "before-it",
        "probe: stopped while running; it may have completed",
    ] {
        assert!(left.contains(text), "{left}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_write_after_long_reads_is_still_named_within_the_history_budget() {
    assert_eq!(window().limits.max_bytes, 64 * 1024);
    for reads in [2, 3] {
        assert_eq!(
            interrupted_write(InterruptWrite::Stop { reads }, "probe save note-1", "codex")
                .await
                .expect("turn ended before probe save"),
            "probe: stopped while running; it may have completed\ndekopon-shell: script cancelled\n[exit code: 130]",
            "{reads} reads"
        );
    }
}

#[tokio::test]
async fn a_script_out_of_time_names_the_command_that_may_have_gone_through() {
    assert_eq!(
        interrupted_write(InterruptWrite::Deadline, "probe save note-1", "codex")
            .await
            .expect("turn ended before probe save"),
        "probe: stopped while running; it may have completed\ndekopon-shell: script exceeded its 2000ms deadline\n[exit code: 124]"
    );
}

#[tokio::test(start_paused = true)]
async fn output_cut_to_its_beginning_still_names_the_command_that_may_have_gone_through() {
    use std::fmt::Write as _;
    let mut block = String::new();
    for row in 0..100 {
        tokio::time::advance(Duration::from_millis(30)).await;
        writeln!(block, "{row:033}").unwrap();
    }
    tokio::time::resume();
    let script = format!(
        "block='{block}'; printf '%s' start-of-prefix {}end-of-prefix && probe save note-1",
        r#""$block" "#.repeat(30)
    );
    let said =
        "\n</persisted-output>\nprobe: stopped while running; it may have completed\n[incomplete: ";
    for (interrupt, exit) in [
        (InterruptWrite::Stop { reads: 0 }, "\n[exit code: 130]"),
        (InterruptWrite::Deadline, "\n[exit code: 124]"),
    ] {
        let output = interrupted_write(interrupt, &script, "claude")
            .await
            .expect("turn ended before probe save");
        assert!(output.starts_with("<persisted-output>"), "{output}");
        assert!(output.contains("start-of-prefix"), "{output}");
        assert!(!output.contains("end-of-prefix"), "{output}");
        assert_eq!(
            output.matches("stopped while running").count(),
            1,
            "{output}"
        );
        assert!(output.contains(said), "{output}");
        assert!(output.ends_with(exit), "{output}");
    }
}

struct StoppedAtBuild {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    then: Arc<ModelScript>,
}

impl ModelFactory for StoppedAtBuild {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        let Some(entered) = self.entered.lock().take() else {
            return self.then.build_bound(model, runtime, cancel);
        };
        entered.send(()).unwrap();
        runtime
            .block_on(tokio::time::timeout(
                Duration::from_secs(10),
                cancel.wait_for(|stopped| *stopped),
            ))
            .expect("the turn was stopped")
            .unwrap();
        Err(SessionError::Prompt(
            dekopon_agent::prompt::PromptError::Cancelled,
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dm_turn_stopped_before_capture_leaves_its_request_and_stop_notice_to_the_next_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let (entered, building) = tokio::sync::oneshot::channel();
    let model = ModelScript::new([answer("recalled")]);
    let factory = StoppedAtBuild {
        entered: Mutex::new(Some(entered)),
        then: Arc::clone(&model),
    };
    let runner = journaled_runner(broker.clone(), Arc::new(factory), journal.path());
    let route = persistent_route(model_config(), window());
    let first = threaded(
        ConversationKind::DirectMessage,
        ROOT,
        "summarize the report",
    );
    stop_first_turn(&runner, &route, first, async {
        building.await.unwrap();
    })
    .await
    .await
    .unwrap();
    drop(runner);
    run_session(
        journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path()),
        route,
        threaded(ConversationKind::DirectMessage, REPLY, "go on"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_recalls_the_stopped_request(&model.prompt(0), "summarize the report");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_reply_recalls_its_stopped_channel_root() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::new([answer("recalled")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.path = "/slack/dev".parse().unwrap();
    let root = threaded(ConversationKind::Channel, ROOT, "summarize the report");
    stop_first_turn(&runner, &route, root, model.wait_until_entered())
        .await
        .await
        .unwrap();
    run_session(
        runner,
        route,
        threaded(ConversationKind::Thread, REPLY, "what did you find?"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_recalls_the_stopped_request(&model.prompt(1), "summarize the report");
}

#[tokio::test(start_paused = true)]
async fn a_thread_reply_recalls_its_channel_root_that_ran_out_of_time() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let mut runner = journaled_runner(broker, Arc::new(ModelScript::forbidden()), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.path = "/slack/dev".parse().unwrap();
    route.max_duration = Some(Duration::from_secs(30));
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        threaded(ConversationKind::Channel, ROOT, "summarize the report"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    let next = ModelScript::new([answer("carried on")]);
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
    run_session(
        runner,
        route,
        threaded(ConversationKind::Thread, REPLY, "carry on"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        [crate::session::WALL_CLOCK_REPLY, "carried on"]
    );
    assert!(
        next.prompt(0)
            .iter()
            .any(|(role, text)| role == "user" && text.contains("summarize the report")),
        "{:?}",
        next.prompt(0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn resident_memory_keeps_a_stopped_request_and_stop_notice() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::new([answer("recalled")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
    let route = persistent_route(model_config(), window());
    stop_first_turn(
        &runner,
        &route,
        message("summarize the report"),
        model.wait_until_entered(),
    )
    .await
    .await
    .unwrap();
    run_session(
        runner,
        route,
        message("go on"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_recalls_the_stopped_request(&model.prompt(1), "summarize the report");
}

pub(super) fn router_call(call: &str, command: &str) -> String {
    router_sse(json!({"model":"vendor/model","choices":[{"delta":{
        "tool_calls":[{"index":0,"id":call,"type":"function","function":{"name":"bash","arguments":json!({"command":command}).to_string()}}]
    },"finish_reason":"tool_calls"}]}))
}

struct StopsAfterRequest {
    router: Router,
    armed: Mutex<Option<(usize, tokio::sync::oneshot::Sender<()>)>>,
}

impl ModelFactory for StopsAfterRequest {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        let inner = self
            .router
            .build_bound(model, runtime.clone(), cancel.clone())?;
        let Some((request, entered)) = self.armed.lock().take() else {
            return Ok(inner);
        };
        Ok(Arc::new(StopsAfter {
            inner,
            request,
            sent: AtomicUsize::new(0),
            entered: Mutex::new(Some(entered)),
            runtime,
            cancel,
        }))
    }
}

struct StopsAfter {
    inner: SharedModel,
    request: usize,
    sent: AtomicUsize,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    runtime: tokio::runtime::Handle,
    cancel: tokio::sync::watch::Receiver<bool>,
}

impl ChatModel for StopsAfter {
    fn model_key(&self) -> dekopon_model::model::ModelKey {
        self.inner.model_key()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let turn = self.inner.complete(messages, tools, options, on_event)?;
        if self.sent.fetch_add(1, Ordering::SeqCst) + 1 < self.request {
            return Ok(turn);
        }
        let entered = self.entered.lock().take().expect("one stop");
        entered.send(()).unwrap();
        let mut cancel = self.cancel.clone();
        self.runtime
            .block_on(tokio::time::timeout(
                Duration::from_secs(10),
                cancel.wait_for(|stopped| *stopped),
            ))
            .expect("the turn was stopped")
            .unwrap();
        Err(InferenceError::Cancelled)
    }
}

async fn stopped_after_three_steps(steps: [String; 3]) -> [Value; 5] {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let mut responses = vec![router_answer("seeded")];
    responses.extend(steps);
    responses.push(router_answer("recalled"));
    let vendor = vendor(responses).await;
    let factory = Arc::new(StopsAfterRequest {
        router: Router::new(&vendor),
        armed: Mutex::new(None),
    });
    let runner = journaled_runner(
        broker,
        Arc::<StopsAfterRequest>::clone(&factory),
        journal.path(),
    );
    let route = router_route(window());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("seed"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let (entered, stopping) = tokio::sync::oneshot::channel();
    *factory.armed.lock() = Some((3, entered));
    stop_first_turn(&runner, &route, message("run three steps"), async {
        stopping.await.unwrap();
    })
    .await
    .await
    .unwrap();
    run_session(
        runner,
        route,
        message("go on"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let bodies = vendor.bodies.lock().clone();
    <[Value; 5]>::try_from(bodies).expect("five requests")
}

fn replayed_calls(body: &Value) -> Vec<Vec<String>> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["tool_calls"].as_array())
        .map(|calls| {
            calls
                .iter()
                .map(|call| call["id"].as_str().unwrap().to_owned())
                .collect()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_turn_replays_its_tool_steps_so_the_next_request_starts_with_its_last() {
    let [.., last, next] = stopped_after_three_steps([
        router_call("call-a", "printf a"),
        router_call("call-b", "printf b"),
        router_call("call-c", "printf c"),
    ])
    .await;
    let (last, next) = (
        last["messages"].as_array().unwrap(),
        next["messages"].as_array().unwrap(),
    );
    assert!(next.len() > last.len());
    assert_eq!(next[..last.len()], last[..]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_turn_keeps_each_tool_step_apart_but_replays_none_of_its_reasoning() {
    let [.., next] = stopped_after_three_steps([
        router_call("call-a", "printf a"),
        router_reasoned_call("call-b", "printf b", "stopped"),
        router_call("call-c", "printf c"),
    ])
    .await;
    assert_eq!(replayed_calls(&next), [["call-a"], ["call-b"]]);
    assert!(reasoning_details(&next).is_empty(), "{next}");
    assert!(!next.to_string().contains("plain-stopped"), "{next}");
}

fn operator_stop(runner: &SessionRunner, inbound: &InboundMessage) {
    assert!(runner.gate.cancel_for_test(
        &(inbound.transport.clone(), inbound.conversation.key()),
        dekopon_agent::progress::CancelSource::Operator,
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_stopped_turn_persists_its_completed_pin() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::at_request(
        [answer("remembered"), script_call("record pin 1 metadata")],
        3,
    );
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = persistent_route(model_config(), window());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("remember this"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let pinning = message("pin it");
    let stopper = tokio::spawn({
        let (runner, model, pinning) = (Arc::clone(&runner), Arc::clone(&model), pinning.clone());
        async move {
            model.wait_until_entered().await;
            operator_stop(&runner, &pinning);
        }
    });
    run_session(
        Arc::clone(&runner),
        route,
        pinning,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    stopper.await.unwrap();
    assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
    let path = journal_path(journal.path(), &dev_stem());
    let records = journal_records(&path);
    assert_eq!(records.len(), 2);
    assert!(records[1].1.to_string().contains("pin it"));
    assert!(
        journal_lines(&path)
            .iter()
            .any(|line| line.get("p").is_some())
    );
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.memory.pin.dropped")]
            )
            .is_empty()
    );
}
