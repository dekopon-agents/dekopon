use super::*;
use crate::{ServeOutcome, gateway::Gateway};
use dekopon_broker_protocol::Trigger;
use futures_util::FutureExt as _;
use tokio::{sync::oneshot, task::JoinHandle};

const GRACE: Duration = Duration::from_secs(5);

struct Serving {
    gate: SessionGate,
    sender: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Backpressure>,
    shutdown: oneshot::Sender<oneshot::Sender<()>>,
    task: JoinHandle<ServeOutcome>,
}

impl Serving {
    async fn start(
        directory: &Path,
        models: Arc<dyn ModelFactory>,
        driver: Arc<dyn ChatDriver>,
        store: Arc<WakeStore>,
        replay: Replay,
    ) -> Self {
        let (broker, _requests) = host_action_responses(
            directory,
            listings(4, &["cli-probe.upper"]),
            FIXTURE_WAKE_ACTIONS,
        )
        .await;
        Self::start_on(broker, directory, models, driver, (store, replay)).await
    }

    async fn start_on(
        broker: ResolvedBroker,
        directory: &Path,
        models: Arc<dyn ModelFactory>,
        driver: Arc<dyn ChatDriver>,
        wakes: (Arc<WakeStore>, Replay),
    ) -> Self {
        let asked = std::future::pending();
        Self::start_until(broker, directory, (models, driver), wakes, asked).await
    }

    async fn start_until(
        broker: ResolvedBroker,
        directory: &Path,
        (models, driver): (Arc<dyn ModelFactory>, Arc<dyn ChatDriver>),
        (store, replay): (Arc<WakeStore>, Replay),
        asked: impl Future<Output = ()> + Send + 'static,
    ) -> Self {
        let mut input = document(directory);
        input["routes"][0]["steering"] = json!("queue");
        input["transports"][0]["indicators"] = json!({"templates": {"stopped": HALTED}});
        let config = resolved(directory, &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let mut runner = Arc::into_inner(runner_with(broker, models, 4)).unwrap();
        runner.wakes = Some(store);
        let gate = runner.gate.clone();
        let gateway = Gateway::new(
            Arc::new(runner),
            Arc::new(routes),
            Arc::default(),
            Arc::new(BTreeMap::from([("dev".to_owned(), driver)])),
            Arc::default(),
        )
        .with_durable(None, None, Some(replay));
        let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
        let (shutdown, stopped) = oneshot::channel::<oneshot::Sender<()>>();
        let task = tokio::spawn(gateway.serve(
            receiver,
            async {
                tokio::select! {
                    starting = stopped => starting.unwrap().send(()).unwrap(),
                    () = asked => {}
                }
            },
            GRACE,
        ));
        Self {
            gate,
            sender,
            shutdown,
            task,
        }
    }

    async fn send(&self, inbound: InboundMessage) {
        self.sender
            .send(TransportEvent::Message(Box::new(inbound)))
            .await
            .unwrap();
        wait_until(|| self.sender.capacity() == 1).await;
    }

    async fn drain(self) -> JoinHandle<ServeOutcome> {
        let (starting, started) = oneshot::channel();
        self.shutdown.send(starting).unwrap();
        started.await.unwrap();
        self.task
    }

    async fn stop(self) {
        let outcome = tokio::time::timeout(GRACE, async { self.drain().await.await.unwrap() })
            .await
            .unwrap();
        assert!(matches!(outcome, ServeOutcome::Shutdown));
    }
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "dispatcher made no progress"
        );
        tokio::task::yield_now().await;
    }
}

fn count_queries(store: &WakeStore) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let started = Arc::clone(&count);
    assert!(
        store
            .on_take_due
            .set(Box::new(move || {
                started.fetch_add(1, Ordering::SeqCst);
            }))
            .is_ok()
    );
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_messages_are_admitted_while_a_wake_commit_holds_the_state_lock() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, replay) = restored(&acquired, SystemTime::now());
    once(
        &store,
        anchor(),
        "due",
        SystemTime::now() - Duration::from_secs(2),
    );
    let before = SystemTime::now();
    store
        .register(
            anchor(),
            "probe".to_owned(),
            before - Duration::from_secs(60),
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo waiting"),
                every: Duration::from_secs(30),
                until: Duration::from_secs(600),
            },
        )
        .unwrap();
    let queries = count_queries(&store);
    let query_store = Arc::downgrade(&store);
    let (held, locked) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let durable = Arc::clone(&acquired.store);
    let holder = dekopon_concurrency::offload(move || {
        let _connection = durable.hold_for_test();
        held.send(()).unwrap();
        released.blocking_recv().unwrap();
    });
    locked.await.unwrap();
    let driver = Arc::new(RecordingDriver::default());
    let serving = Serving::start(
        directory.path(),
        Arc::new(ModelScript::new([answer("one"), answer("two")])),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        store,
        replay,
    )
    .await;
    wait_until(|| queries.load(Ordering::SeqCst) == 1).await;
    for (index, room) in ["first", "second"].into_iter().enumerate() {
        let mut inbound = message("hello");
        inbound.conversation.id = room.to_owned();
        serving.send(inbound).await;
        wait_until(|| driver.replies().len() == index + 1).await;
    }
    assert_eq!(queries.load(Ordering::SeqCst), 1);
    serving.stop().await;
    release.send(()).unwrap();
    holder.await.unwrap();
    wait_until(|| query_store.strong_count() == 0).await;
    assert_eq!(driver.replies(), ["one", "two"]);
    let (restored, replay) = restored(&acquired, SystemTime::now());
    assert_eq!(replay.wakes.len(), 1);
    assert!(restored.next_at().unwrap() > before);
}

#[test]
fn a_queued_wake_query_admits_chat_and_collects_both_deadlines_once() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let directory = temporary();
            let acquired = acquire(&directory.path().join("state.sqlite"));
            let (store, replay) = restored(&acquired, SystemTime::now());
            let queries = count_queries(&store);
            let driver = Arc::new(RecordingDriver::default());
            let models = ModelScript::new([answer("ok"), answer("ok"), answer("ok")]);
            let serving = Serving::start(
                directory.path(),
                Arc::new(Arc::clone(&models)),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                Arc::clone(&store),
                replay,
            )
            .await;
            let (release, released) = oneshot::channel();
            let first = dekopon_concurrency::offload(move || released.blocking_recv().unwrap());
            let owners = Arc::strong_count(&store);
            let past = SystemTime::now() - Duration::from_secs(3);
            once(&store, anchor_in("first"), "first wake", past);
            wait_until(|| Arc::strong_count(&store) > owners).await;
            once(
                &store,
                anchor_in("second"),
                "second wake",
                past + Duration::from_secs(1),
            );
            let inbound = message("hello");
            serving.send(inbound.clone()).await;
            assert!(serving.gate.has_session(&inbound));
            assert_eq!(queries.load(Ordering::SeqCst), 0);
            release.send(()).unwrap();
            first.await.unwrap();
            wait_until(|| driver.replies().len() == 3).await;
            serving.stop().await;
            assert_eq!(queries.load(Ordering::SeqCst), 1);
            let prompts: Vec<_> = (0..models.requests())
                .map(|i| models.prompt(i).pop().unwrap().1)
                .collect();
            for note in ["first wake", "second wake", "hello"] {
                assert_eq!(prompts.iter().filter(|text| text.contains(note)).count(), 1);
            }
        });
}

#[tokio::test]
async fn a_panicking_wake_query_ends_serving_with_its_cause() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, replay) = restored(&acquired, SystemTime::now());
    once(
        &store,
        anchor(),
        "due",
        SystemTime::now() - Duration::from_secs(2),
    );
    assert!(
        store
            .on_take_due
            .set(Box::new(|| panic!("wake query")))
            .is_ok()
    );
    let serving = Serving::start(
        directory.path(),
        Arc::new(ModelScript::forbidden()),
        Arc::new(RecordingDriver::default()),
        store,
        replay,
    )
    .await;
    let outcome = tokio::time::timeout(GRACE, serving.task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        outcome,
        ServeOutcome::WakeQueryFailed(dekopon_core::TaskOutcome::Panicked)
    ));
}

async fn held_turn(
    directory: &Path,
    model: &Arc<InterruptibleModel>,
    driver: Arc<dyn ChatDriver>,
) -> Serving {
    let (store, replay) = WakeStore::restored(None, Vec::new(), None, Vec::new(), bounds());
    let serving = Serving::start(
        directory,
        Arc::new(Arc::clone(model)),
        driver,
        store,
        replay,
    )
    .await;
    serving.send(message("first")).await;
    model.wait_until_entered().await;
    serving
}

async fn finished(task: JoinHandle<ServeOutcome>) {
    wait_until(|| task.is_finished()).await;
    assert!(matches!(task.await.unwrap(), ServeOutcome::Shutdown));
}

#[tokio::test]
async fn shutdown_answers_the_active_and_queued_requests_once_without_a_second_turn() {
    let directory = temporary();
    let model = InterruptibleModel::new([answer("unexpected")]);
    let driver = Arc::new(slack_room_journal::RoomDriver::default());
    let serving = held_turn(
        directory.path(),
        &model,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let mut next = message("second");
    next.message_id = MessageId::Native("next".to_owned());
    next.reply = ReplyTarget::Local { connection: 2 };
    serving.send(next).await;
    tokio::time::pause();
    let task = serving.drain().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(driver.0.lock().is_empty());
    tokio::time::advance(Duration::from_millis(1500)).await;
    finished(task).await;
    assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(model.requests(), 1);
    let replies = driver.0.lock();
    assert_eq!(replies.len(), 2);
    for connection in [1, 2] {
        assert!(replies.contains(&(ReplyTarget::Local { connection }, HALTED.to_owned())));
    }
}

#[tokio::test]
async fn a_parked_stop_reply_gets_only_the_rest_of_the_grace_period() {
    let directory = temporary();
    let model = InterruptibleModel::new([answer("unexpected")]);
    let driver = Arc::new(ParkedReplyDriver::default());
    let serving = held_turn(
        directory.path(),
        &model,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    tokio::time::pause();
    let task = serving.drain().await;
    tokio::time::advance(Duration::from_millis(4500)).await;
    wait_until(|| driver.delivering.notified().now_or_never().is_some()).await;
    assert!(!task.is_finished());
    tokio::time::sleep(Duration::from_millis(500)).await;
    finished(task).await;
    assert!(driver.delivered().is_empty());
}

#[tokio::test]
async fn a_turn_finishing_before_the_cutoff_delivers_its_answer() {
    let directory = temporary();
    let model = InterruptibleModel::new([answer("completed")]);
    let driver = Arc::new(RecordingDriver::default());
    let serving = held_turn(
        directory.path(),
        &model,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    tokio::time::pause();
    let task = serving.drain().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    model.release();
    finished(task).await;
    assert_eq!(driver.replies(), ["completed"]);
}

#[tokio::test]
async fn a_durable_wake_and_an_interrupted_job_held_through_shutdown_replay_and_settle() {
    for trigger in [Trigger::Wake, Trigger::Job] {
        let directory = temporary();
        let path = directory.path().join("state.sqlite");
        let now = SystemTime::now();
        {
            let acquired = acquire(&path);
            if trigger == Trigger::Wake {
                let (store, _) = restored(&acquired, now);
                once(&store, anchor(), "reminder", now);
                drop(due(&store, now + Duration::from_secs(2)));
            } else {
                acquired
                    .store
                    .commit(vec![(
                        anchor().key(),
                        Change::JobStarted(job(&anchor(), 2, crate::store::millis(now))),
                    )])
                    .unwrap();
            }
        }
        let driver = Arc::new(RecordingDriver::default());
        {
            let acquired = acquire(&path);
            let (store, replay) = restored(&acquired, now);
            let model = InterruptibleModel::new([answer("unexpected")]);
            let serving = Serving::start(
                directory.path(),
                Arc::new(Arc::clone(&model)),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                store,
                replay,
            )
            .await;
            model.wait_until_entered().await;
            serving.send(message("waiting behind the notice")).await;
            tokio::time::pause();
            let task = serving.drain().await;
            tokio::time::advance(Duration::from_millis(4500)).await;
            wait_until(|| !driver.replies().is_empty()).await;
            assert_eq!(model.interrupted.load(Ordering::SeqCst), 0);
            assert!(!task.is_finished());
            tokio::time::sleep(Duration::from_millis(500)).await;
            finished(task).await;
            tokio::time::resume();
            assert_eq!(driver.replies(), [HALTED]);
        }
        let driver = Arc::new(RecordingDriver::default());
        let acquired = acquire(&path);
        let (store, replay) = restored(&acquired, now);
        assert_eq!(replay.wakes.len() + replay.jobs.len(), 1);
        let second = temporary();
        let models = ModelScript::new([answer("delivered")]);
        let serving = Serving::start(
            second.path(),
            Arc::new(Arc::clone(&models)),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            store,
            replay,
        )
        .await;
        wait_until(|| !driver.replies().is_empty()).await;
        serving.stop().await;
        assert_eq!(driver.replies(), ["delivered"]);
        assert_eq!(models.requests(), 1);
        let (_, replay) = restored(&acquired, now);
        assert!(replay.wakes.is_empty() && replay.jobs.is_empty());
    }
}

#[tokio::test]
async fn an_interrupted_jobs_notice_says_it_may_have_run_and_keeps_its_deadline_and_script() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let row = job(&anchor(), 2, 1_700_000_000_000);
    acquire(&path)
        .store
        .commit(vec![(anchor().key(), Change::JobStarted(row))])
        .unwrap();
    let acquired = acquire(&path);
    let (store, replay) = restored(
        &acquired,
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
    );
    let driver = Arc::new(RecordingDriver::default());
    let models = ModelScript::new([answer("checking first")]);
    let serving = Serving::start(
        directory.path(),
        Arc::new(Arc::clone(&models)),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        store,
        replay,
    )
    .await;
    wait_until(|| !driver.replies().is_empty()).await;
    serving.stop().await;
    let (_, prompt) = models.prompt(0).pop().unwrap();
    assert!(
        prompt.contains(
            "[gateway: job 2 was running when the gateway restarted. Some or all of it may have happened; check before running it again. Its deadline was 2023-11-14T22:13:20Z.]\nsleep 600"
        ),
        "{prompt}"
    );
}

const HELD_CHECK: &str = "probe upper --text ready";

fn due_watch(acquired: &Acquired, script: &str) -> (Arc<WakeStore>, Replay, SystemTime) {
    let (store, replay) = WakeStore::restored(
        Some(&acquired.store),
        Vec::new(),
        None,
        Vec::new(),
        WakeBounds {
            watch_probe_max_runtime: Duration::from_secs(600),
            ..bounds()
        },
    );
    watch_due(&store, script);
    let due = store.next_at().unwrap();
    (store, replay, due)
}

fn watch_due(store: &WakeStore, script: &str) {
    store
        .register(
            anchor(),
            "tell them it is ready".to_owned(),
            SystemTime::now() - Duration::from_secs(60),
            Schedule::Watch {
                probe: Probe::scripted_for_test(script),
                every: Duration::from_secs(30),
                until: Duration::from_secs(600),
            },
        )
        .unwrap();
}

fn check_responses() -> Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)> {
    vec![
        plain_response(probe_listing()),
        plain_response(upper_proposal("ready")),
        plain_response(ResponseEnvelope::invocation(
            record_success(),
            vec![],
            vec![],
            vec![],
        )),
        plain_response(probe_listing()),
    ]
}

async fn restart_delivers_once(path: &Path) {
    let directory = temporary();
    let (broker, _requests) = scripted_broker(
        directory.path(),
        check_responses(),
        FIXTURE_WAKE_ACTIONS,
        None,
    )
    .await;
    let acquired = acquire(path);
    let driver = Arc::new(RecordingDriver::default());
    let models = ModelScript::new([answer("it is ready")]);
    let serving = Serving::start_on(
        broker,
        directory.path(),
        Arc::new(Arc::clone(&models)),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        restored(&acquired, SystemTime::now()),
    )
    .await;
    wait_until(|| !driver.replies().is_empty()).await;
    serving.stop().await;
    assert_eq!(driver.replies(), ["it is ready"]);
    assert_eq!(models.requests(), 1);
    let (_, prompt) = models.prompt(0).pop().unwrap();
    assert!(prompt.contains("wake 1 fired."), "{prompt}");
    let (store, replay) = restored(&acquired, SystemTime::now());
    assert!(replay.wakes.is_empty());
    assert!(store.next_at().is_none());
}

#[tokio::test]
async fn a_check_cut_by_shutdown_keeps_its_watch_due_and_fires_once_after_the_restart() {
    for held_at_connect in [true, false] {
        let directory = temporary();
        let path = directory.path().join("state.sqlite");
        let held = Arc::new(HeldRun::default());
        {
            let acquired = acquire(&path);
            let (store, replay, due) = due_watch(&acquired, HELD_CHECK);
            let (broker, reached) = if held_at_connect {
                let (broker, reached, _release) =
                    parked_broker(directory.path(), vec![], probe_listing()).await;
                (broker, reached)
            } else {
                let (broker, _requests) = scripted_broker(
                    directory.path(),
                    check_responses(),
                    FIXTURE_WAKE_ACTIONS,
                    Some(Arc::clone(&held)),
                )
                .await;
                let reached = Arc::new(tokio::sync::Notify::new());
                let (entered, held) = (Arc::clone(&reached), Arc::clone(&held));
                tokio::spawn(async move {
                    held.reached.notified().await;
                    entered.notify_one();
                });
                (broker, reached)
            };
            let driver = Arc::new(RecordingDriver::default());
            let serving = Serving::start_on(
                broker,
                directory.path(),
                Arc::new(ModelScript::forbidden()),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                (store, replay),
            )
            .await;
            reached.notified().await;
            serving.stop().await;
            assert!(driver.replies().is_empty());
            let (store, replay) = restored(&acquired, SystemTime::now());
            assert!(replay.wakes.is_empty());
            assert_eq!(
                store.next_at().map(crate::store::millis),
                Some(crate::store::millis(due))
            );
        }
        restart_delivers_once(&path).await;
    }
}

#[tokio::test]
async fn a_check_that_fired_as_the_gateway_stopped_is_delivered_once_after_the_restart() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    {
        let acquired = acquire(&path);
        let (store, replay, _) = due_watch(&acquired, "echo ready");
        let driver = Arc::new(RecordingDriver::default());
        let models = ModelScript::new([answer("too early")]);
        let (broker, _requests) = host_action_responses(
            directory.path(),
            listings(1, &["cli-probe.upper"]),
            FIXTURE_WAKE_ACTIONS,
        )
        .await;
        // Serving polls its stop before it joins a check, so the stop always arrives first.
        let watched = Arc::clone(&store);
        let fired = std::future::poll_fn(move |_| {
            if watched
                .list(anchor().subject(), SystemTime::now())
                .is_empty()
            {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        });
        let serving = Serving::start_until(
            broker,
            directory.path(),
            (
                Arc::new(Arc::clone(&models)),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            ),
            (store, replay),
            fired,
        )
        .await;
        finished(serving.task).await;
        assert_eq!(models.requests(), 0);
        assert!(driver.replies().is_empty());
    }
    restart_delivers_once(&path).await;
}

#[tokio::test]
async fn a_fired_watch_queued_behind_a_turn_waits_for_the_restart_when_the_gateway_stops() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    {
        let acquired = acquire(&path);
        let (store, replay) = restored(&acquired, SystemTime::now());
        let model = InterruptibleModel::new([answer("completed"), answer("too early")]);
        let driver = Arc::new(RecordingDriver::default());
        let serving = Serving::start(
            directory.path(),
            Arc::new(Arc::clone(&model)),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            Arc::clone(&store),
            replay,
        )
        .await;
        let first = message("first");
        serving.send(first.clone()).await;
        model.wait_until_entered().await;
        watch_due(&store, "echo ready");
        // Serving reads the next deadline only when an event wakes it.
        let mut nudge = message("hello");
        nudge.transport = "unrouted".to_owned();
        serving.send(nudge).await;
        wait_until(|| serving.gate.has_waiting(&first)).await;
        let task = serving.drain().await;
        model.release();
        finished(task).await;
        assert_eq!(driver.replies(), ["completed"]);
        assert_eq!(model.requests(), 1);
    }
    restart_delivers_once(&path).await;
}

#[tokio::test]
async fn a_check_stuck_past_its_cancel_is_abandoned_after_the_deadline() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, replay, due) = due_watch(&acquired, HELD_CHECK);
    let checked = Arc::downgrade(&store);
    let held = Arc::new(HeldRun::default());
    let (broker, _requests) = scripted_broker(
        directory.path(),
        check_responses(),
        FIXTURE_WAKE_ACTIONS,
        Some(Arc::clone(&held)),
    )
    .await;
    let serving = Serving::start_on(
        broker,
        directory.path(),
        Arc::new(ModelScript::forbidden()),
        Arc::new(RecordingDriver::default()),
        (store, replay),
    )
    .await;
    held.reached.notified().await;
    let (locking, locked) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let durable = Arc::clone(&acquired.store);
    let holder = dekopon_concurrency::offload(move || {
        let _connection = durable.hold_for_test();
        locking.send(()).unwrap();
        released.blocking_recv().unwrap();
    });
    locked.await.unwrap();
    tokio::time::pause();
    let task = serving.drain().await;
    tokio::time::advance(Duration::from_millis(4500)).await;
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_millis(1501)).await;
    finished(task).await;
    release.send(()).unwrap();
    holder.await.unwrap();
    wait_until(|| checked.strong_count() == 0).await;
    let (store, _) = restored(&acquired, SystemTime::now());
    assert_eq!(
        store.next_at().map(crate::store::millis),
        Some(crate::store::millis(due))
    );
}
