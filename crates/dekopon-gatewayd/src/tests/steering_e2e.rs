use super::*;
use crate::{
    config::Steering,
    session::{MAILBOX_CAPACITY, STOPPED_REPLY},
};
use dekopon_test_support::Record;
use tracing::instrument::WithSubscriber as _;

pub(super) const KEPT: &str = "[gateway: The reply you just finished will be sent, with what you write next below it. Don't repeat it; answer only the new input. If the new input cancels that reply, call drop_unsent_reply and it won't be sent.]";
pub(super) const WITHHELD: &str = "[gateway: The reply or question you just wrote has not been sent, because new input arrived first. Only the one you finish with will be. If what you wrote is still wanted, give it again in full. If the new input cancels it, leave it out.]";

async fn finish_run(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("run finishes")
        .expect("run joins");
}

#[tokio::test(flavor = "multi_thread")]
async fn both_steering_flavors_consume_the_second_message_before_one_final_reply() {
    for (flavor, turns, reply) in [
        (Steering::Abort, vec![answer("final")], "final"),
        (
            Steering::Boundary,
            vec![answer("finished first"), answer("final")],
            "finished first\n\nfinal",
        ),
    ] {
        let (capture, _subscriber) = capture_spans();
        let directory = temporary();
        let (broker, mut observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;

        let models = InterruptibleModel::new(turns);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = route(model_config());
        route.steering = flavor;
        route.limits.max_steps = if flavor == Steering::Abort { 1 } else { 2 };
        let held = tokio::spawn(
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message("msg1"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .with_current_subscriber(),
        );
        models.wait_until_entered().await;
        run_session(
            runner,
            route,
            message("msg2"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            capture
                .events_where(
                    "dekopon_gatewayd::audit",
                    &[("audit.event", "gateway.admission"), ("outcome", "steered")]
                )
                .len(),
            1
        );
        if flavor == Steering::Boundary {
            assert_eq!(models.requests(), 1);
            models.release();
        }
        finish_run(held).await;
        assert_eq!(
            models.interrupted.load(Ordering::SeqCst),
            usize::from(flavor == Steering::Abort)
        );
        assert_eq!(models.requests(), 2);
        assert_eq!(driver.replies(), [reply]);
        let retry = models.prompt(1);
        assert!(
            retry
                .iter()
                .any(|(role, text)| role == "user" && text.contains("msg2"))
        );
        assert_eq!(
            retry
                .iter()
                .any(|(role, text)| role == "assistant" && text == "finished first"),
            flavor == Steering::Boundary
        );
        assert_eq!(capability_listings(&mut observed), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_steered_text_is_journaled_with_marked_prefixes_and_the_exact_answer() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let accepted = "delivered 🦀";
    let models = InterruptibleModel::new([answer("draft"), answer(accepted)]);
    let journal = temporary();
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let driver = Arc::new(RecordingDriver::default());
    let mut route = journal_route();
    route.steering = Steering::Boundary;
    let first = "α".repeat(8 * 1024);
    let steer = "🦀".repeat(4 * 1024);
    let held = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(&first),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    for _ in 0..3 {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(&steer),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    models.release();
    finish_run(held).await;
    assert_eq!(driver.replies(), [format!("draft\n\n{accepted}")]);
    assert_eq!(capability_listings(&mut observed), 1);
    let saved = only_saved_turn(journal.path(), &route);
    assert_eq!(
        saved.matches("[message truncated by the gateway]").count(),
        4
    );
    assert_eq!(saved.matches("{\"steer\":").count(), 3);
    assert!(saved.contains(accepted));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_turn_reads_each_sent_text_once_and_a_dropped_one_as_not_sent() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Memory {
        Journal,
        Resident,
    }
    let drop_reply = || tool_call("drop", "drop_unsent_reply", json!({}));
    for memory in [Memory::Journal, Memory::Resident] {
        for dropped in [false, true] {
            let directory = temporary();
            let (broker, _observed) =
                stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
            let mut turns = vec![answer("the report")];
            turns.extend(dropped.then(drop_reply));
            turns.extend([answer("10,080"), answer("next")]);
            let models = InterruptibleModel::new(turns);
            let journal = temporary();
            let factory = Arc::new(Arc::clone(&models));
            let (runner, mut route) = match memory {
                Memory::Journal => (
                    journaled_runner(broker, factory, journal.path()),
                    journal_route(),
                ),
                Memory::Resident => (
                    runner_with(broker, factory, 1),
                    persistent_route(model_config(), window()),
                ),
            };
            route.steering = Steering::Boundary;
            let driver = Arc::new(RecordingDriver::default());
            let run = |text| {
                run_session(
                    Arc::clone(&runner),
                    route.clone(),
                    message(text),
                    Arc::clone(&driver) as Arc<dyn ChatDriver>,
                )
            };
            let held = tokio::spawn(run("write the report"));
            models.wait_until_entered().await;
            run("minutes in a week?").await;
            models.release();
            finish_run(held).await;
            run("and now?").await;

            let sent = if dropped {
                "10,080"
            } else {
                "the report\n\n10,080"
            };
            assert_eq!(driver.replies(), [sent, "next"], "{memory:?}");
            let prompt = models.prompt(models.requests() - 1);
            let count = |wanted: &str| {
                prompt
                    .iter()
                    .map(|(_, text)| text.matches(wanted).count())
                    .sum::<usize>()
            };
            assert_eq!(count("10,080"), 1, "{prompt:?}");
            let reports = match (memory, dropped) {
                (Memory::Resident, true) => 0,
                (Memory::Journal, true) | (Memory::Journal | Memory::Resident, false) => 1,
            };
            assert_eq!(count("the report"), 1 + reports, "{prompt:?}");
            let told = usize::from(dropped && memory == Memory::Journal);
            assert_eq!(count("Dropped. It won't be sent."), told, "{prompt:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_photo_steer_is_acknowledged_and_offers_fetch_in_the_retried_turn() {
    struct NoFetch;
    impl AssetFetcher for NoFetch {
        fn fetch(
            &self,
            _source: &AssetSourceRef,
            _max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            panic!("offering a photo must not eagerly fetch it");
        }
    }
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("photo received")]);
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 1)).expect("sole owner");
    assert!(
        runner
            .asset_fetchers
            .insert("dev".to_owned(), Arc::new(NoFetch))
            .is_none()
    );
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default().with_steer_ack());
    let mut config = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut config {
        *modalities = vec![crate::config::Modality::Image];
    }
    let route = persistent_route(config, window());
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("inspect the next photo"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    let mut photo = burst_photo(&"🟣".repeat(5000));
    photo.liveness = Some(LivenessTarget::Local { connection: 2 });
    run_session(
        runner,
        route,
        photo,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_run(held).await;
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(models.requests(), 2);
    assert!(models.prompt(1).iter().any(|(role, text)| role == "user"
        && text.contains("chat-asset:1")
        && text.contains("🟣")
        && text.ends_with("[message truncated by the gateway]")
        && text.len() <= MAX_INBOUND_TEXT_BYTES));
    assert!(
        models
            .tool_names(0)
            .contains(&"fetch_chat_asset".to_owned())
    );
    assert_eq!(models.tool_names(0), models.tool_names(1));
    assert_eq!(
        driver
            .calls()
            .into_iter()
            .filter(|call| matches!(call, DriverCall::Seen { .. }))
            .collect::<Vec<_>>(),
        [DriverCall::Seen {
            target: "local:2".to_owned()
        }]
    );
    assert_eq!(driver.replies(), ["photo received"]);
    assert_eq!(capability_listings(&mut observed), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_photo_a_running_turn_takes_is_listed_below_the_one_sent_before_it() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("both received")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default().with_steer_ack());
    let mut config = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut config {
        *modalities = vec![crate::config::Modality::Image];
    }
    let route = persistent_route(config, window());
    let photo = |name: &str| {
        let mut photo = burst_photo("");
        photo.assets = vec![pending(name, "image/png", 12)];
        photo
    };
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        photo("open.png"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    run_session(
        runner,
        route,
        photo("closed.png"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_run(held).await;
    assert_eq!(models.requests(), 2);
    let prompt = models.prompt(1);
    assert!(
        prompt.iter().any(|(role, text)| role == "user"
            && text.contains("[gateway: files in this conversation\n  chat-asset:1 — open.png (image/png, 12 B)\n  chat-asset:2 — closed.png (image/png, 12 B) — attached to this message\n")),
        "{prompt:?}"
    );
}

pub(super) struct HeldReplyDriver {
    pub(super) recording: RecordingDriver,
    pub(super) entered: tokio::sync::Notify,
    pub(super) release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

#[async_trait]
impl ChatDriver for HeldReplyDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let release = self.release.lock().take();
        if let Some(release) = release {
            self.entered.notify_one();
            release.await.expect("first reply released");
        }
        ChatDriver::reply(&self.recording, target, reply).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn input_during_terminal_delivery_queues_a_fresh_turn_without_busy() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("a1"), answer("a2")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let (release, released) = tokio::sync::oneshot::channel();
    let driver = Arc::new(HeldReplyDriver {
        recording: RecordingDriver::default(),
        entered: tokio::sync::Notify::new(),
        release: Mutex::new(Some(released)),
    });
    let route = route(model_config());
    let held = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message("first"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    tokio::time::timeout(Duration::from_secs(10), driver.entered.notified())
        .await
        .expect("reply started");
    run_session(
        runner,
        route,
        message("second"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[("audit.event", "gateway.admission"), ("outcome", "queued")]
            )
            .len(),
        1
    );
    assert_eq!(models.requests(), 1);
    assert!(driver.recording.replies().is_empty());
    release.send(()).expect("reply waiting");
    finish_run(held).await;
    assert_eq!(driver.recording.replies(), ["a1", "a2"]);
    assert_eq!(capability_listings(&mut observed), 2);
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn another_sender_runs_under_its_own_leg_after_the_holders_receipts_finish() {
    const OTHER: &str = "drn:tel:number::16035550100";
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("a1"), answer("a2")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = persistent_route(model_config(), window());
    let mut first = message("A's input");
    first.receive_span = tracing::info_span!(target: "dekopon_gatewayd::tests", "holder_receipt");
    let held = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    let mut next = message_from(OTHER, "B's input");
    next.receive_span = tracing::info_span!(target: "dekopon_gatewayd::tests", "followup_receipt");
    run_session(
        runner,
        route,
        next,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[("audit.event", "gateway.admission"), ("outcome", "queued")]
            )
            .len(),
        1
    );
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_input_disposition")]
            )
            .is_empty()
    );
    assert_eq!(models.requests(), 1);
    models.release();
    finish_run(held).await;
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 0);
    assert_eq!(models.requests(), 2);
    assert!(
        !models
            .prompt(0)
            .iter()
            .any(|(_, text)| text.contains("B's input"))
    );
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(_, text)| text.contains("B's input"))
    );
    let mut subjects = Vec::new();
    while let Ok(request) = observed.try_recv() {
        let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
        } = request.request
        else {
            panic!("a fresh attested listing per sender");
        };
        subjects.push(claim.subjects.name().clone());
    }
    assert_eq!(subjects, [subject(), OTHER.parse().expect("other subject")]);
    assert_eq!(driver.replies(), ["a1", "a2"]);
    let records = capture.records();
    let completed = records
        .iter()
        .position(|record| {
            matches!(
                record,
                Record::Span {
                    name: "gateway.message",
                    ..
                }
            ) && record.field("outcome") == Some("answered")
        })
        .expect("holder outcome");
    let finished_receipts: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, record)| match record {
            Record::Event { parent, .. }
                if record.field("event") == Some("gateway_input_disposition") =>
            {
                assert_eq!(record.field("outcome"), Some("answered"), "{record:?}");
                Some((index, parent.as_deref()))
            }
            _ => None,
        })
        .collect();
    let starts: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, record)| {
            matches!(record, Record::Span { name: "gateway.session", .. }
            if record.field("gen_ai.operation.name") == Some("invoke_agent"))
            .then_some(index)
        })
        .collect();
    assert_eq!(starts.len(), 2);
    assert_eq!(finished_receipts.len(), 2);
    assert_eq!(finished_receipts[0].1, Some("holder_receipt"));
    assert_eq!(finished_receipts[1].1, Some("followup_receipt"));
    assert!(completed < finished_receipts[0].0 && finished_receipts[0].0 < starts[1]);
    assert!(starts[1] < finished_receipts[1].0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pending_message_past_capacity_gets_busy_with_the_mailbox_cause() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = BlockedModel::new("finished");
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = route(model_config());
    route.steering = Steering::Boundary;
    let held = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message("first"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    for index in 0..=MAILBOX_CAPACITY {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(&format!("pending {index}")),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), [CAPACITY_REPLY]);
    let events = capture.events();
    let admission = events
        .iter()
        .find(|(fields, _)| {
            fields.contains("audit.event=\"gateway.admission\"")
                && fields.contains("outcome=\"busy\"")
        })
        .expect("refusal audit");
    assert!(admission.0.contains("busy.cause=\"same-conversation\""));
    assert!(
        admission
            .0
            .contains(&format!("queue.depth={MAILBOX_CAPACITY}"))
    );
    assert!(events.iter().any(
        |(fields, _)| fields.contains("event=\"gateway_steer_refused\"")
            && fields.contains("reason=\"mailbox-full\"")
    ));
    models.release();
    finish_run(held).await;
    assert_eq!(driver.replies(), [CAPACITY_REPLY, "finished\n\nfinished"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_stop_discards_a_boundary_steer_without_starting_a_followup() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("must not be delivered")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = route(model_config());
    route.steering = Steering::Boundary;
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    run_session(
        Arc::clone(&runner),
        route,
        message("discard this steer"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let stopped = runner.gate.cancel(&cancel(SUBJECT, CancelVia::StopReply));
    assert_eq!(stopped.running, CancelOutcome::Cancelled);
    assert!(!stopped.dropped.is_empty());
    finish_run(held).await;
    assert_eq!(driver.replies(), [STOPPED_REPLY]);
    assert_eq!(models.requests(), 1);
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(capability_listings(&mut observed), 1);
}
