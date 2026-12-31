use super::*;
use crate::{ServeOutcome, gateway::Gateway};
use dekopon_broker_protocol::Trigger;
use futures_util::FutureExt as _;
use tokio::{sync::oneshot, task::JoinHandle};

#[path = "wake_agent_change.rs"]
mod agent_change;
#[path = "wake_budget.rs"]
mod budget;
#[path = "wake_cut.rs"]
mod cut;
#[path = "wake_posts.rs"]
mod posts;
#[path = "wake_traces.rs"]
mod traces;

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
        input["routes"]["/fauxlack/dev/dm"]["steering"] = json!("queue");
        let mut runner = Arc::into_inner(runner_with(broker, models, 4)).unwrap();
        runner.wakes = Some(store);
        let gateway = Self::gateway(directory, &input, Arc::new(runner), driver, replay).await;
        Self::serve(gateway, asked)
    }

    async fn gateway(
        directory: &Path,
        input: &Value,
        runner: Arc<SessionRunner>,
        driver: Arc<dyn ChatDriver>,
        replay: Replay,
    ) -> Gateway {
        let config = resolved(directory, input).await;
        let routes = RoutingTable::bind(&config, &reviewer_and_planner()).unwrap();
        let cut = Self::recover(&runner, &routes);
        Gateway::new(
            runner,
            Arc::new(routes),
            Arc::default(),
            Arc::new(BTreeMap::from([("dev".to_owned(), driver)])),
            Arc::default(),
        )
        .with_durable(None, None, Some(replay))
        .with_cut_turns(cut)
    }

    fn recover(runner: &SessionRunner, routes: &RoutingTable) -> crate::session::CutTurns {
        crate::session::Start {
            assets: &runner.assets,
            histories: &crate::children::Histories::default(),
            folder: &runner.running,
            journal: runner.journal.as_deref(),
            follow: runner.follow.as_ref(),
            routes,
            now: SystemTime::now(),
        }
        .recover(&BTreeMap::new())
        .unwrap()
    }

    fn serve(gateway: Gateway, asked: impl Future<Output = ()> + Send + 'static) -> Self {
        let gate = gateway.runner_for_test().gate.clone();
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
        self.enqueue(inbound).await;
        wait_until(|| self.sender.capacity() == 1).await;
    }

    async fn enqueue(&self, inbound: InboundMessage) {
        self.sender
            .send(TransportEvent::Message(Box::new(inbound)))
            .await
            .unwrap();
    }

    async fn notice_new_wakes(&self) {
        self.stop_work_of(&message_in("nobody", "stop")).await;
    }

    async fn stop_work_of(&self, inbound: &InboundMessage) {
        let stop = crate::transport::CancelRequest::of(inbound);
        self.sender
            .send(TransportEvent::CancelRequested(stop))
            .await
            .unwrap();
    }

    async fn drain(self) -> JoinHandle<ServeOutcome> {
        let (starting, started) = oneshot::channel();
        self.shutdown.send(starting).unwrap();
        started.await.unwrap();
        self.task
    }

    async fn stop_past_its_grace(self) {
        tokio::time::pause();
        let task = self.drain().await;
        tokio::time::advance(Duration::from_millis(4500)).await;
        finished(task).await;
        tokio::time::resume();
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
    next.reply = pretend_reply(2);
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
    for (post, told) in [(1, crate::session::PickUp::NothingKept.line()), (2, HALTED)] {
        assert!(replies.contains(&(pretend_reply(post), told.to_owned())));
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
            finished(task).await;
            assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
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
            crate::store::CameDue::at(SystemTime::now()).time() - Duration::from_secs(60),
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
        let watched = Arc::clone(&store);
        let fired = std::future::poll_fn(move |_| {
            if let [ListedWake::WaitingItsTurn { .. }] =
                watched.list(anchor().subject(), SystemTime::now())[..]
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
const DAY: Duration = Duration::from_secs(86_400);
const SOON: Duration = Duration::from_millis(50);

fn room_document(directory: &Path) -> Value {
    let mut input = document(directory);
    input["transports"][0] = json!({
        "name": "dev",
        "kind": "slackSocketMode",
        "appTokenEnv": "APP",
        "botTokenEnv": "BOT",
    });
    input["routes"] = json!({"/slack/dev": input["routes"]["/fauxlack/dev/dm"]});
    input["routes"]["/slack/dev"]["memory"] = json!({"mode": "persistent", "summaries": "off"});
    input["sessions"] = json!({
        "memory": {"path": directory.join("journal")},
        "assets": {"path": directory.join("assets")},
        "durable": {"path": directory.join("state").join("state.sqlite")},
    });
    input
}

fn channel_anchor() -> Anchor {
    let mut inbound = owned_slack_message("channel", false);
    inbound.transport = "dev".to_owned();
    Anchor::from_inbound(&inbound, &journal_route())
        .unwrap()
        .as_space()
        .unwrap()
}

fn socket(directory: &Path) -> ResolvedBroker {
    ResolvedBroker {
        socket_path: directory.join("broker.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: SOON,
    }
}

fn broker_back(
    directory: &Path,
    mut scripted: Vec<(&'static str, ResponseEnvelope)>,
) -> ResolvedBroker {
    use dekopon_broker_protocol::ERROR_STORAGE_ABSENT;
    let broker = ResolvedBroker {
        connect_window: Duration::from_secs(5),
        ..socket(directory)
    };
    let listener = UnixListener::bind(&broker.socket_path).unwrap();
    fs::set_permissions(&broker.socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut stream = DescriptorStream::new(stream);
            let Ok((request, _inputs)) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            else {
                continue;
            };
            let response = match request.request {
                BrokerRequest::ObserveGeneration => ResponseEnvelope {
                    api_version: dekopon_broker_protocol::ProtocolVersion::V1Alpha2,
                    response: dekopon_broker_protocol::BrokerResponse::Generation(
                        broker_generation(dekopon_broker_protocol::GenerationOutcome::Active),
                    ),
                },
                BrokerRequest::Capabilities { .. } => ResponseEnvelope::chat_capabilities(
                    FIXTURE_WAKE_ACTIONS
                        .iter()
                        .map(|action| capability(action))
                        .collect(),
                    Vec::new(),
                    BTreeMap::new(),
                    Some("channel-space".parse().unwrap()),
                ),
                BrokerRequest::SpoolOutput { .. } => {
                    ResponseEnvelope::error(ERROR_STORAGE_ABSENT, "no workspace")
                }
                BrokerRequest::Invoke { invocation, .. }
                    if let Some(index) = scripted
                        .iter()
                        .position(|(id, _)| *id == invocation.capability.as_str()) =>
                {
                    scripted.remove(index).1
                }
                BrokerRequest::Run { .. }
                | BrokerRequest::Invoke { .. }
                | BrokerRequest::CarryWorkspace { .. }
                | BrokerRequest::UpcallResult { .. }
                | BrokerRequest::ResolveWriter { .. }
                | BrokerRequest::SignAwsPost { .. }
                | BrokerRequest::WouldPass { .. }
                | BrokerRequest::ManageSpools { .. } => {
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![])
                }
            };
            drop(
                stream
                    .write_frame(&response, &[], FrameLimits::default())
                    .await,
            );
        }
    });
    broker
}

#[derive(Default)]
struct Chat {
    refusals: AtomicUsize,
    losses: AtomicUsize,
    posted: Mutex<Vec<(ReplyTarget, String)>>,
}

impl Chat {
    fn posted(&self) -> Vec<String> {
        self.posted
            .lock()
            .iter()
            .map(|(_, text)| text.clone())
            .collect()
    }
}

#[async_trait]
impl ChatDriver for Chat {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        RecordingDriver::default().attachments_per_reply()
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let left = |left: usize| left.checked_sub(1);
        if self
            .refusals
            .try_update(Ordering::SeqCst, Ordering::SeqCst, left)
            .is_ok()
        {
            return Err(TransportError::Closed);
        }
        if self
            .losses
            .try_update(Ordering::SeqCst, Ordering::SeqCst, left)
            .is_ok()
        {
            return Err(TransportError::Response);
        }
        self.posted.lock().push((target.clone(), reply.text));
        Ok(())
    }
}

struct Room {
    directory: tempfile::TempDir,
    document: Value,
    durable: Arc<DurableStore>,
    store: Arc<WakeStore>,
    offers: Arc<AtomicUsize>,
    replay: Option<Replay>,
    chat: Arc<Chat>,
    runner: Arc<SessionRunner>,
}

impl Room {
    fn new(
        directory: tempfile::TempDir,
        broker: ResolvedBroker,
        models: Arc<dyn ModelFactory>,
        (places, threads): (usize, u32),
    ) -> Self {
        let acquired = acquire(&directory.path().join("state.sqlite"));
        let wakes = restored(&acquired, SystemTime::now());
        let document = room_document(directory.path());
        let runner = runner_with(broker, models, places);
        Self::holding(
            (directory, document),
            acquired.store,
            wakes,
            runner,
            threads,
        )
    }

    fn holding(
        (directory, document): (tempfile::TempDir, Value),
        durable: Arc<DurableStore>,
        (store, replay): (Arc<WakeStore>, Replay),
        runner: Arc<SessionRunner>,
        threads: u32,
    ) -> Self {
        store.reoffer_after.set(SOON).unwrap();
        let mut runner = Arc::into_inner(runner).unwrap();
        runner.shell_threads =
            dekopon_process::ShellThreads::new(threads, tokio::runtime::Handle::current());
        runner.thread_owner = crate::threads::Owner::new(threads);
        runner.wakes = Some(Arc::clone(&store));
        runner.jobs = Arc::new(
            crate::jobs::Jobs::new(4, Arc::clone(&runner.thread_owner))
                .with_folder(
                    crate::session::Folder::new(Some(Arc::clone(&durable))),
                    store.reserved_job_ids(),
                )
                .with_ended_jobs(Arc::clone(&store)),
        );
        Self {
            directory,
            document,
            durable,
            offers: count_queries(&store),
            store,
            replay: Some(replay),
            chat: Arc::default(),
            runner: Arc::new(runner),
        }
    }

    async fn serve(&mut self) -> Serving {
        let chat = Arc::clone(&self.chat);
        self.serve_with(chat).await
    }

    async fn serve_with(&mut self, driver: Arc<dyn ChatDriver>) -> Serving {
        Serving::serve(self.gateway(driver).await, std::future::pending())
    }

    async fn gateway(&mut self, driver: Arc<dyn ChatDriver>) -> Gateway {
        Serving::gateway(
            self.directory.path(),
            &self.document,
            Arc::clone(&self.runner),
            driver,
            self.replay.take().unwrap(),
        )
        .await
    }

    async fn offered(&self, more: usize) {
        let target = self.offers.load(Ordering::SeqCst) + more;
        self.until(|| self.offers.load(Ordering::SeqCst) >= target)
            .await;
    }

    async fn until(&self, mut ready: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the gateway made no progress");
    }

    async fn posted_once_and_settled(&self, expected: &[&str]) {
        self.until(|| self.chat.posted().len() >= expected.len())
            .await;
        self.until(|| {
            self.store
                .next_at()
                .is_none_or(|at| at > SystemTime::now() + GRACE)
        })
        .await;
        tokio::time::sleep(SOON * 3).await;
        assert_eq!(self.chat.posted(), expected);
    }

    fn remembers(&mut self) {
        let runner = Arc::get_mut(&mut self.runner).unwrap();
        runner.journal = Some(Arc::new(
            crate::journal::Journal::open(&self.directory.path().join("journal"), DAY).unwrap(),
        ));
    }

    fn follows(&mut self, kind: ConversationKind, text: &str) -> InboundMessage {
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        Arc::get_mut(&mut self.runner).unwrap().follow = Some(Arc::clone(&table));
        let mut inbound =
            slack_room_journal::room_message("u1", "1700000000.000001", "1700000000.000001", text);
        inbound.slack_private_follow = kind == ConversationKind::Thread;
        inbound.conversation.kind = kind;
        inbound.liveness = Some(LivenessTarget::Slack {
            channel_id: "GROOM".into(),
            thread_ts: "1700000000.000001".into(),
            message_ts: "1700000000.000001".into(),
            initiator_user_id: "U1".into(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: inbound.conversation.key(),
        });
        inbound.assets.clear();
        inbound.addressed = Some(false);
        let key = journal_route().follow_key(&inbound.conversation);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        inbound.slack_private_follow = false;
        inbound.received_at = tokio::time::Instant::now();
        inbound
    }

    fn into_directory(self) -> tempfile::TempDir {
        self.directory
    }

    fn past() -> SystemTime {
        SystemTime::now() - Duration::from_secs(2)
    }

    fn ends(&self, text: &str) -> InboundMessage {
        let inbound = wakes::slack_message("start it");
        self.ends_for(&inbound, text);
        inbound
    }

    fn ends_for(&self, inbound: &InboundMessage, text: &str) {
        drop(self.starts_for(inbound, text));
    }

    fn starts_for(&self, inbound: &InboundMessage, text: &str) -> crate::jobs::Admitted {
        let anchor = Anchor::for_job(inbound, &journal_route()).unwrap();
        self.runner
            .jobs
            .admit(
                (
                    crate::jobs::JobOwner::of(inbound),
                    inbound.received_at.into_std(),
                ),
                anchor,
                None,
                Arc::from(text),
                &self.runner.shell_threads,
            )
            .unwrap()
    }

    async fn recover_jobs(&self) -> Vec<crate::wake::JobNotice> {
        let config = resolved(self.directory.path(), &self.document).await;
        let routes = RoutingTable::bind(&config, &reviewer_and_planner()).unwrap();
        self.runner
            .jobs
            .recover(Default::default(), Arc::new(routes), BTreeMap::new())
            .await
    }

    fn admit_build(
        &self,
        inbound: &InboundMessage,
        invitation: Option<&crate::follow::RunningInvitation>,
        history: crate::jobs::History,
    ) -> crate::jobs::Admitted {
        self.runner
            .jobs
            .admit_from(
                crate::jobs::Starter {
                    trace: None,
                    tree: &dekopon_process::TreeContext::new(
                        dekopon_process::Limits::default(),
                        dekopon_process::CallBudget::new(1),
                        self.runner.shell_threads.clone(),
                    ),
                    job: None,
                    invitation,
                    history: Some(history),
                },
                (
                    crate::jobs::JobOwner::of(inbound),
                    inbound.received_at.into_std(),
                ),
                Anchor::for_job(inbound, &journal_route()).unwrap(),
                (Arc::from("make build"), Default::default()),
            )
            .unwrap()
    }

    fn owed_jobs(&self) -> usize {
        assert!(
            self.durable
                .restore(SystemTime::now())
                .unwrap()
                .interrupted_jobs
                .is_empty()
        );
        self.durable.names("job-*.jsonl").len()
    }
}

fn elsewhere(text: &str) -> InboundMessage {
    let mut inbound = wakes::slack_message(text);
    inbound.conversation.id = "d0elsewhere".to_owned();
    inbound
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_due_while_every_place_is_taken_is_posted_once_a_place_frees() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let model = InterruptibleModel::new([answer("held"), answer("today's list")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (1, 16));
    let serving = room.serve().await;
    serving.send(elsewhere("hold the only place")).await;
    model.wait_until_entered().await;
    room.store
        .register(
            channel_anchor(),
            "daily".to_owned(),
            Room::past() - DAY,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo changed").into_digest(),
                every: DAY,
                until: DAY * 3,
            },
        )
        .unwrap();
    serving.notice_new_wakes().await;
    room.offered(2).await;
    assert!(room.chat.posted().is_empty());
    model.release();
    room.posted_once_and_settled(&["held", "today's list"])
        .await;
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_waits_for_the_broker_and_is_posted_once() {
    let personal = |kind| {
        let mut inbound = owned_slack_message("remind me", false);
        inbound.transport = "dev".to_owned();
        inbound.conversation.kind = kind;
        Anchor::from_inbound(&inbound, &journal_route()).unwrap()
    };
    for anchor in [
        channel_anchor(),
        personal(ConversationKind::Channel),
        personal(ConversationKind::GroupDirectMessage),
        anchor(),
    ] {
        let directory = temporary();
        let broker = socket(directory.path());
        let models = ModelScript::new([answer("standup now"), answer("twice")]);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        once(&room.store, anchor, "standup", Room::past());
        let serving = room.serve().await;
        room.offered(3).await;
        assert!(room.chat.posted().is_empty());
        assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
        broker_back(room.directory.path(), Vec::new());
        room.posted_once_and_settled(&["standup now"]).await;
        assert_eq!(models.requests(), 1);
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_due_while_every_shell_thread_is_taken_is_posted_once_one_frees() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([answer("call now"), answer("twice")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 1));
    let held = room.runner.shell_threads.reserve::<1>().unwrap();
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.offered(3).await;
    assert!(room.chat.posted().is_empty());
    drop(held);
    room.posted_once_and_settled(&["call now"]).await;
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unanswered_check_offers_the_reminder_again_and_keeps_the_watch() {
    let directory = temporary();
    let full = || {
        ResponseEnvelope::error(
            dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
            "too many connections",
        )
    };
    let broker = broker_back(
        directory.path(),
        vec![
            ("gateway-actions.deliver-wake", full()),
            ("gateway-actions.check-watch", full()),
        ],
    );
    let models = ModelScript::new([answer("one"), answer("two")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&["one"]).await;
    let offers = room.offers.load(Ordering::SeqCst);
    assert!(offers >= 2, "the unanswered check delivered nothing");
    watch(&room.store, "echo green");
    serving.notice_new_wakes().await;
    room.posted_once_and_settled(&["one", "two"]).await;
    assert!(
        room.offers.load(Ordering::SeqCst) >= offers + 2,
        "the unanswered check ran no probe"
    );
    let (_, fired) = models.prompt(1).pop().unwrap();
    assert!(fired.contains("green"), "{fired}");
    assert!(!fired.contains("no longer authorized"), "{fired}");
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_denied_check_ends_the_watch_and_says_it_is_no_longer_authorized() {
    let directory = temporary();
    let denied = ResponseEnvelope::invocation(
        record_result(InvocationOutcome::Denied, Some("not granted")),
        vec![],
        vec![],
        vec![],
    );
    let broker = broker_back(
        directory.path(),
        vec![("gateway-actions.check-watch", denied)],
    );
    let models = ModelScript::new([answer("it ended")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    watch(&room.store, "echo green");
    let serving = room.serve().await;
    room.posted_once_and_settled(&["it ended"]).await;
    let (_, fired) = models.prompt(0).pop().unwrap();
    assert!(
        fired.contains("this watch is no longer authorized"),
        "{fired}"
    );
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

fn watch(store: &WakeStore, probe: &str) -> WakeId {
    store
        .register(
            anchor(),
            "tell me".to_owned(),
            SystemTime::now() - Duration::from_secs(61),
            Schedule::Watch {
                probe: Probe::scripted_for_test(probe),
                every: Duration::from_secs(60),
                until: Duration::from_secs(600),
            },
        )
        .unwrap()
        .id
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_waits_out_a_broker_that_is_away_and_a_failing_script_still_ends_it() {
    let directory = temporary();
    let broker = socket(directory.path());
    let models = ModelScript::new([answer("it broke")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    let id = watch(&room.store, "exit 3");
    let serving = room.serve().await;
    room.offered(3).await;
    let waiting = wakes::stored_wakes(&room.store);
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0]["id"], id.0);
    assert!(waiting[0].get("pending").is_none(), "{waiting:?}");
    broker_back(room.directory.path(), Vec::new());
    room.posted_once_and_settled(&["it broke"]).await;
    let (_, fired) = models.prompt(0).pop().unwrap();
    assert!(fired.contains("exited 3"), "{fired}");
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_whose_model_fails_posts_its_note_and_waits_for_a_chat_that_is_down() {
    for down in [false, true] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let mut room = Room::new(directory, broker, Arc::new(ModelScript::new([])), (4, 16));
        let refusals = if down { usize::MAX } else { 0 };
        room.chat.refusals.store(refusals, Ordering::SeqCst);
        once(&room.store, anchor(), "call mom", Room::past());
        let serving = room.serve().await;
        if down {
            room.offered(3).await;
            assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
            room.chat.refusals.store(0, Ordering::SeqCst);
        }
        room.until(|| !room.chat.posted().is_empty()).await;
        let posted = room.chat.posted().remove(0);
        assert!(
            posted.starts_with("Reminder: call mom\n\nStopped:"),
            "{posted}"
        );
        room.posted_once_and_settled(&[&posted]).await;
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_the_model_answered_owes_a_chat_that_is_down_only_its_note() {
    use dekopon_model::error::{InferenceError, ProviderFailure};
    let undelivered = "Reminder: send the report\n\nI couldn't deliver my answer.";
    let ran = || Ok(script_call("echo sent"));
    let down = || Err(InferenceError::Provider(ProviderFailure::new(503, "down")));
    for (turns, told) in [
        (vec![Ok(answer("done"))], undelivered),
        (vec![ran(), Ok(answer("done"))], undelivered),
        (vec![ran(), down()], "Reminder: send the report\n\nStopped:"),
    ] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let asked = turns.len();
        let again = || std::iter::repeat_with(ran).take(20);
        let models = ModelScript::results(turns.into_iter().chain(again()));
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
        let anchor = channel_anchor();
        once(&room.store, anchor, "send the report", Room::past());
        let serving = room.serve().await;
        room.offered(5).await;
        assert_eq!(models.requests(), asked);
        assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
        serving.stop().await;

        let directory = room.into_directory();
        let broker = socket(directory.path());
        let models = ModelScript::results(again());
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
        let serving = room.serve().await;
        room.until(|| room.chat.refusals.load(Ordering::SeqCst) < usize::MAX - 2)
            .await;
        room.chat.refusals.store(0, Ordering::SeqCst);
        room.until(|| !room.chat.posted().is_empty()).await;
        let posted = room.chat.posted().remove(0);
        assert!(posted.starts_with(told), "{posted}");
        room.posted_once_and_settled(&[&posted]).await;
        assert_eq!(models.requests(), 0);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_that_reached_neither_model_nor_chat_is_answered_once_both_are_back() {
    use dekopon_model::error::{InferenceError, ProviderFailure};
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::results([
        Err(InferenceError::Provider(ProviderFailure::new(503, "down"))),
        Ok(answer("call mom now")),
        Ok(answer("twice")),
    ]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.chat.refusals.store(1, Ordering::SeqCst);
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&["call mom now"]).await;
    assert_eq!(models.requests(), 2);
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_reminder_whose_work_went_unreported_says_so_under_its_note() {
    let directory = temporary();
    let responses = vec![probe_listing(), ResponseEnvelope::error("internal", "lost")];
    let (broker, _requests) =
        host_action_responses(directory.path(), responses, FIXTURE_WAKE_ACTIONS).await;
    let models = ModelScript::new([script_call("probe upper --text maybe"), decline_reply()]);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = persistent_route(model_config(), window());
    route.limits.max_steps = 2;
    route.follow = true;
    let reminder = channel_anchor().inbound(
        (WakeId(1), SystemTime::now()),
        "standup".to_owned(),
        ("standup".to_owned(), crate::wake::Owed::Turn),
        crate::wake::WakeOrigin::Scheduled,
        crate::wake::WakeTurn::default(),
    );
    run_session(
        runner(broker, models, 4),
        route,
        reminder,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        [format!("Reminder: standup\n\n{UNREPORTED_WORK_REPLY}")]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_whose_answer_may_have_arrived_is_not_offered_again() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([answer("call mom now"), answer("twice")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.chat.losses.store(1, Ordering::SeqCst);
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&["I may not have delivered my answer."])
        .await;
    assert_eq!(models.requests(), 1);
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_note_still_owed_is_not_posted_once_the_broker_denies_the_reminder() {
    let directory = temporary();
    let scripted = [
        record_success(),
        record_result(InvocationOutcome::Denied, Some("not granted")),
    ]
    .map(|result| {
        let response = ResponseEnvelope::invocation(result, vec![], vec![], vec![]);
        ("gateway-actions.deliver-wake", response)
    });
    let broker = broker_back(directory.path(), scripted.into());
    let models = ModelScript::new([answer("done"), answer("twice")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.chat.refusals.store(2, Ordering::SeqCst);
    once(&room.store, channel_anchor(), "standup", Room::past());
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    room.posted_once_and_settled(&[]).await;
    assert_eq!(models.requests(), 1);
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_message_gets_no_saved_text_from_a_broker_that_was_away_and_then_denies() {
    let reminder = |store: &WakeStore| {
        once(store, anchor(), "call mom", Room::past());
    };
    let finished_watch = |store: &WakeStore| {
        watch(store, "echo ready");
        let tick = store.take_due(SystemTime::now()).unwrap().ticks.remove(0);
        let verdict = crate::wake::Verdict::Fire {
            output: "probe output".to_owned(),
        };
        drop(tick.resolve(store, verdict, SystemTime::now()).unwrap());
    };
    let owed_note = |store: &WakeStore| {
        once(store, anchor(), "call mom", Room::past());
        let delivery = store.take_due(SystemTime::now()).unwrap().fired.remove(0);
        let text = "Reminder: call mom".to_owned();
        let owed = crate::wake::DeliveryDisposition::Unposted(text);
        delivery.ticket.settle(owed).unwrap();
    };
    let cases: [&dyn Fn(&WakeStore); 3] = [&reminder, &finished_watch, &owed_note];
    for pending in cases {
        let directory = temporary();
        let broker = socket(directory.path());
        let models = ModelScript::new([answer("told")]);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        pending(&room.store);
        let serving = room.serve().await;
        room.offered(3).await;
        assert!(room.chat.posted().is_empty(), "{:?}", room.chat.posted());
        assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
        let denied = ResponseEnvelope::invocation(
            record_result(InvocationOutcome::Denied, Some("not granted")),
            vec![],
            vec![],
            vec![],
        );
        broker_back(
            room.directory.path(),
            vec![("gateway-actions.deliver-wake", denied)],
        );
        room.until(|| wakes::stored_wakes(&room.store).is_empty())
            .await;
        room.posted_once_and_settled(&[]).await;
        assert_eq!(models.requests(), 0);
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ends_while_the_gateway_is_full_is_announced_once_a_place_frees() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let model = InterruptibleModel::new([answer("held"), answer("the build ended")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (1, 16));
    room.remembers();
    let serving = room.serve().await;
    serving.send(elsewhere("hold the only place")).await;
    model.wait_until_entered().await;
    room.ends("make build");
    room.offered(2).await;
    assert!(room.chat.posted().is_empty());
    assert_eq!(room.owed_jobs(), 1);
    model.release();
    room.posted_once_and_settled(&["held", "the build ended"])
        .await;
    let (_, notice) = model.prompt(1).pop().unwrap();
    assert!(notice.contains("make build"), "{notice}");
    room.until(|| room.owed_jobs() == 0).await;
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_notice_still_waiting_at_shutdown_is_announced_after_the_restart() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let model = InterruptibleModel::new([answer("held")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (1, 16));
    let serving = room.serve().await;
    serving.send(elsewhere("hold the only place")).await;
    model.wait_until_entered().await;
    room.ends("make build");
    room.offered(2).await;
    let task = serving.drain().await;
    model.release();
    assert!(matches!(task.await.unwrap(), ServeOutcome::Shutdown));
    let directory = room.into_directory();

    let models = ModelScript::new([answer("the build ended"), answer("twice")]);
    let broker = socket(directory.path());
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.remembers();
    let serving = room.serve().await;
    room.posted_once_and_settled(&["the build ended"]).await;
    let (_, notice) = models.prompt(0).pop().unwrap();
    assert!(
        notice.contains("job 1, ended before that: `jobs --result 1`"),
        "{notice}"
    );
    room.until(|| room.owed_jobs() == 0).await;
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_job_notice_goes_once_a_wait_collects_the_job_or_its_person_stops() {
    let directory = temporary();
    let broker = socket(directory.path());
    let mut room = Room::new(
        directory,
        broker,
        Arc::new(ModelScript::forbidden()),
        (4, 16),
    );
    for stopped in [false, true] {
        let inbound = room.ends("make build");
        assert_eq!(room.owed_jobs(), 1);
        let id = room.store.reserved_job_ids().expect("a pending job notice");
        if stopped {
            let (stopped, _) = room.runner.jobs.cancel_owner_work(
                &crate::transport::CancelRequest::of(&inbound),
                crate::transport::OwnerStop::All,
            );
            assert!(
                matches!(stopped.as_slice(), [job] if job.id == id && !job.was_ending),
                "a stop in the main box counts only job {id}"
            );
        } else {
            let owner = crate::jobs::JobOwner::of(&inbound);
            let jobs = Arc::clone(&room.runner.jobs);
            let waited = tokio::task::spawn_blocking(move || jobs.wait(&owner, &[id], &|| false))
                .await
                .unwrap();
            assert!(
                matches!(waited.as_slice(), [Ok(dekopon_shell::JobWait::Exited(_))]),
                "{waited:?}"
            );
            assert_eq!(room.owed_jobs(), 0);
        }
    }
    let serving = room.serve().await;
    room.until(|| room.store.reserved_job_ids().is_none()).await;
    serving.stop().await;
    assert_eq!(room.owed_jobs(), 0);
    assert!(room.store.next_at().is_none());
    assert!(room.chat.posted().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_between_two_offers_withdraws_a_job_notice_even_after_a_restart() {
    for restarted in [false, true] {
        let directory = temporary();
        let broker = socket(directory.path());
        let models = ModelScript::new([answer("the build ended")]);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (1, 16));
        let inbound = room.ends("make build");
        if restarted {
            let directory = room.into_directory();
            let broker = socket(directory.path());
            room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (1, 16));
        }
        broker_back(room.directory.path(), Vec::new());
        let crate::session::Admit::Admitted(held, _, _) = room.runner.gate.admit(
            &journal_route(),
            elsewhere("hold the only place"),
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("the place was free");
        };
        let serving = room.serve().await;
        room.offered(2).await;
        assert_eq!(room.owed_jobs(), 1);
        serving.stop_work_of(&inbound).await;
        room.until(|| room.owed_jobs() == 0).await;
        drop(held);
        room.posted_once_and_settled(&[HALTED]).await;
        assert_eq!(models.requests(), 0);
        serving.stop().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum StopOf {
    Person,
    Chat,
}

struct StopsAtTheEnd {
    jobs: Arc<crate::jobs::Jobs>,
    stop: StopOf,
    invitation: crate::follow::RunningInvitation,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StopsAtTheEnd {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().name() == "job.finished" {
            let Self {
                jobs,
                stop,
                invitation,
            } = self;
            let mut inbound = wakes::slack_message("stop");
            inbound.conversation.kind = ConversationKind::Channel;
            let untold = match stop {
                StopOf::Person => {
                    let request = crate::transport::CancelRequest::of(&inbound);
                    let (stopped, untold) =
                        jobs.cancel_owner_work(&request, crate::transport::OwnerStop::All);
                    assert!(stopped.is_empty(), "no notice is held yet");
                    untold
                }
                StopOf::Chat => {
                    inbound.subject = dekopon_core::AttestedSubject::one(
                        dekopon_core::Subject::slack_user("T0123ABC", "U0OTHER").unwrap(),
                    )
                    .unwrap();
                    let request = crate::transport::CancelRequest::of(&inbound);
                    jobs.cancel_invitation(&invitation.key, invitation.id, &request)
                }
            };
            jobs.keep_untold_stops(untold);
        }
    }
}

const DROPPED: &str = "had already ended when the person said stop";

fn ended(jobs: &[dekopon_process::JobSummary], id: u64) -> bool {
    jobs.iter().any(|job| {
        job.id == dekopon_process::JobId::new(id)
            && matches!(job.state, dekopon_process::JobState::Finished { .. })
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_between_a_jobs_end_and_its_notice_withdraws_the_notice_and_is_told() {
    use dekopon_agent::arrival::companion;
    use tracing_subscriber::prelude::*;
    for stop in [StopOf::Person, StopOf::Chat] {
        let directory = temporary();
        let broker = socket(directory.path());
        let models = Arc::new(ModelScript::forbidden());
        let room = Room::new(directory, broker, models, (4, 16));
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let mut inbound = wakes::slack_message("start it");
        inbound.conversation.kind = ConversationKind::Channel;
        let chat = journal_route().follow_key(&inbound.conversation);
        table
            .stay_and_write(&chat, FollowHome::Memory, SystemTime::now())
            .unwrap();
        let id = table.ticket(&chat, SystemTime::now()).invitation().unwrap();
        let invitation = table.running_invitation(chat.clone(), id).unwrap();
        let key = crate::conversation::ConversationKey::private(
            &"reviewer".parse().unwrap(),
            "dev",
            &inbound.conversation.id,
            inbound.subject.name(),
        );
        let access = crate::asset::AssetAccess::one_shot(key.clone(), String::new());
        let owner = crate::jobs::JobOwner::of(&inbound);
        let admitted = room.admit_build(
            &inbound,
            Some(&invitation),
            crate::jobs::History {
                key: key.clone(),
                access: access.clone(),
            },
        );
        let stops = StopsAtTheEnd {
            jobs: Arc::clone(&room.runner.jobs),
            stop,
            invitation,
        };
        tracing::subscriber::with_default(tracing_subscriber::registry().with(stops), || {
            drop(admitted);
        });
        assert_eq!(room.owed_jobs(), 0, "{stop:?}");
        let untold = room.runner.jobs.take_untold_stops(&key, &chat).unwrap();
        let told: Vec<_> = untold
            .told_to(&access, &owner)
            .filter_map(companion)
            .collect();
        assert_eq!(
            told,
            [format!(
                "[gateway: job 1 {DROPPED}, and the stop dropped its report. `jobs --result 1` shows the result.]"
            )],
            "{stop:?}"
        );
    }
}

async fn release_after_pending(
    release: oneshot::Sender<()>,
    observation: impl Future<Output = ()>,
) {
    let mut observation = std::pin::pin!(observation);
    assert!(futures_util::poll!(observation.as_mut()).is_pending());
    release.send(()).unwrap();
    observation.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_turn_hears_once_of_the_reports_a_stop_dropped() {
    use dekopon_process::{JobOutcome, JobState};

    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([
        script_call("true & false & sleep 600 & sleep 600"),
        answer("on it"),
        answer("still on it"),
    ]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    let mut gateway = room
        .gateway(Arc::clone(&room.chat) as Arc<dyn ChatDriver>)
        .await;
    let (deliver, delivery) = oneshot::channel();
    let (retire, retirement) = oneshot::channel();
    gateway.after_input.extend([delivery, retirement]);
    let serving = Serving::serve(gateway, std::future::pending());
    let inbound = wakes::slack_message("start");
    let owner = crate::jobs::JobOwner::of(&inbound);
    let jobs = || room.runner.jobs.list(&owner);
    let waiting = || serving.gate.waiting_reports(&inbound);
    let deadline = || Instant::now() + Duration::from_secs(10);
    let until = async |by: Instant, stage: &str, ready: &dyn Fn() -> bool| {
        while !ready() {
            assert!(
                Instant::now() < by,
                "waiting for {stage}, jobs: {:?}, queued reports: {:?}, pending in store: {:?}, replies: {:?}",
                jobs(),
                waiting().keys(),
                room.store.pending_job_ids(),
                room.chat.posted(),
            );
            tokio::task::yield_now().await;
        }
    };

    let start = deadline();
    serving.enqueue(inbound.clone()).await;
    until(start, "jobs 1, 2 and 3 to start", &|| jobs().len() == 3).await;
    until(start, "jobs 1 and 2 to finish", &|| {
        let listed = jobs();
        ended(&listed, 1) && ended(&listed, 2)
    })
    .await;
    let report_ids = [JobId::new(1), JobId::new(2)];
    until(start, "reports 1 and 2 to enter the store", &|| {
        room.store.pending_job_ids() == report_ids
    })
    .await;
    assert!(waiting().is_empty());
    release_after_pending(
        deliver,
        until(start, "reports 1 and 2 to reach the mailbox", &|| {
            waiting().keys().copied().eq(report_ids)
        }),
    )
    .await;

    let reports = waiting();
    assert!(reports.keys().copied().eq(report_ids), "{reports:?}");
    let listed = jobs();
    assert!(
        matches!(listed.as_slice(), [_, _, third] if third.id == JobId::new(3)
        && matches!(third.state, JobState::Running { .. })),
        "{listed:?}"
    );
    assert!(reports.values().all(|signal| !signal.is_cancelled()));
    let stop = deadline();
    serving.stop_work_of(&inbound).await;
    until(stop, "Stop to cancel job 3", &|| ended(&jobs(), 3)).await;
    assert_eq!(jobs_e2e::finished(&jobs()[2]).0, JobOutcome::Cancelled);
    for (id, signal) in reports {
        until(stop, &format!("Stop to withdraw report {id}"), &|| {
            signal.is_cancelled()
        })
        .await;
    }
    assert_eq!(room.owed_jobs(), 0);
    assert_eq!(room.store.pending_job_ids(), report_ids);
    release_after_pending(
        retire,
        until(stop, "the store to retire the reports", &|| {
            room.store.reserved_job_ids().is_none()
        }),
    )
    .await;

    let expected = [HALTED, "on it", "still on it"];
    for (index, turn) in [None, Some("go on"), Some("and then")]
        .into_iter()
        .enumerate()
    {
        if let Some(text) = turn {
            serving.enqueue(wakes::slack_message(text)).await;
        }
        let by = deadline();
        until(by, &format!("delivery of {:?}", expected[index]), &|| {
            room.chat.posted.lock().len() > index
        })
        .await;
        until(by, "the replying session to finish", &|| {
            !serving.gate.has_session(&inbound)
        })
        .await;
        assert_eq!(room.chat.posted(), expected[..=index]);
    }
    serving.stop().await;
    assert_eq!(room.chat.posted(), expected);
    assert!(room.store.next_at().is_none());
    assert_stop_prompts(&models);
}

fn assert_stop_prompts(models: &ModelScript) {
    assert_eq!(models.requests(), 3);
    let heard = models.prompt(1).pop().unwrap().1;
    for sentence in [
        "[gateway: the person stopped job 3 (\"sleep 600\"). A stopped job doesn't report back, and what it already did was not undone.]",
        "[gateway: job 1 (\"true\"), job 2 (\"false\") had already ended when the person said stop, and the stop dropped their reports. `jobs --result N` shows each result.]",
    ] {
        assert_eq!(heard.matches(sentence).count(), 1, "{heard}");
    }
    let heard = models.prompt(2).pop().unwrap().1;
    assert!(!heard.contains(DROPPED), "{heard}");
    assert!(!heard.contains("the person stopped job"), "{heard}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_wait_leaves_one_report_even_if_stop_cuts_the_script() {
    #[derive(Debug, PartialEq, Eq)]
    enum History {
        Memory,
        OneShot,
        Journal,
    }
    for (history, waited) in [
        (History::Memory, false),
        (History::OneShot, false),
        (History::Journal, true),
        (History::Memory, true),
        (History::OneShot, true),
    ] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let script = if waited {
            r"printf '%s%s\n' job report & wait; sleep 600 & sleep 600"
        } else {
            r"printf '%s%s\n' job report & sleep 600 & sleep 600"
        };
        let models =
            ModelScript::new([script_call(script), answer("on it"), answer("still on it")]);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        match history {
            History::Memory => {}
            History::OneShot => {
                room.document["routes"]["/slack/dev"]["memory"] = json!({"mode": "oneShot"})
            }
            History::Journal => room.remembers(),
        }
        let serving = room.serve().await;
        let inbound = wakes::slack_message("start");
        let owner = crate::jobs::JobOwner::of(&inbound);
        serving.send(inbound.clone()).await;
        room.until(|| {
            let listed = room.runner.jobs.list(&owner);
            listed.len() == 2 && ended(&listed, 1) && (waited || serving.gate.has_waiting(&inbound))
        })
        .await;
        serving.stop_work_of(&inbound).await;
        room.posted_once_and_settled(&[HALTED]).await;
        assert_eq!(models.requests(), 1);
        serving.send(wakes::slack_message("go on")).await;
        room.posted_once_and_settled(&[HALTED, "on it"]).await;
        let prompt = models.prompt(1);
        let outputs: String = prompt
            .iter()
            .filter(|(role, _)| role == "tool")
            .map(|(_, text)| text.as_str())
            .collect();
        let journal = history == History::Journal;
        assert_eq!(
            outputs.matches("jobreport").count(),
            usize::from(journal),
            "{prompt:?}"
        );
        let heard = &prompt.last().unwrap().1;
        for part in [DROPPED, "jobs --result 1"] {
            assert_eq!(
                heard.matches(part).count(),
                usize::from(!journal),
                "{history:?} {waited}: {heard}"
            );
        }
        match history {
            History::OneShot => {
                assert!(heard.contains(&format!("job 1 {DROPPED}")), "{heard}");
                assert!(!heard.contains("printf"), "{heard}");
            }
            History::Memory => assert!(heard.contains("job 1 (\"printf"), "{heard}"),
            History::Journal => {}
        }
        serving.send(wakes::slack_message("and then")).await;
        room.posted_once_and_settled(&[HALTED, "on it", "still on it"])
            .await;
        assert!(!models.prompt(2).pop().unwrap().1.contains(DROPPED));
        assert_eq!(models.requests(), 3);
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_reports_a_waited_foreground_job_when_both_slots_are_full() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([
        script_call("sleep 600 & sleep 600 & echo done & wait $!; echo after & sleep 600"),
        answer("on it"),
        answer("still on it"),
    ]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.document["routes"]["/slack/dev"]["memory"] = json!({"mode": "oneShot"});
    let runner = Arc::get_mut(&mut room.runner).unwrap();
    runner.jobs = Arc::new(
        crate::jobs::Jobs::new(2, Arc::clone(&runner.thread_owner))
            .with_ended_jobs(Arc::clone(&room.store)),
    );
    let serving = room.serve().await;
    let inbound = wakes::slack_message("start");
    let owner = crate::jobs::JobOwner::of(&inbound);
    serving.send(inbound.clone()).await;
    room.until(|| ended(&room.runner.jobs.list(&owner), 4))
        .await;
    assert_eq!(room.runner.jobs.free_permits(), 0);
    assert!(room.store.reserved_job_ids().is_none());
    serving.stop_work_of(&inbound).await;
    room.posted_once_and_settled(&[HALTED]).await;
    assert_eq!(models.requests(), 1);
    serving.send(wakes::slack_message("go on")).await;
    room.posted_once_and_settled(&[HALTED, "on it"]).await;
    let heard = models.prompt(1).pop().unwrap().1;
    for part in [&format!("job 3 {DROPPED}"), "jobs --result 3"] {
        assert_eq!(heard.matches(part).count(), 1, "{heard}");
    }
    assert!(!heard.contains("echo"), "{heard}");
    assert!(!heard.contains("jobs --result 4"), "{heard}");
    serving.send(wakes::slack_message("and then")).await;
    room.posted_once_and_settled(&[HALTED, "on it", "still on it"])
        .await;
    assert!(!models.prompt(2).pop().unwrap().1.contains(DROPPED));
    serving.stop().await;
}

#[tokio::test]
async fn stop_during_rate_limit_backoff_reports_the_waited_job_once() {
    let (capture, _guard) = capture_spans();
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = Arc::clone(&requests);
    let base = serve_http(move |_, _, body| {
        let mut requests = observed.lock();
        requests.push(serde_json::from_str(body).unwrap());
        match requests.len() {
            1 => failover::response(200, json!({"choices":[{
                "message":script_call(r"printf '%s%s\n' job report & wait"),
                "finish_reason":"tool_calls"
            }]})),
            2 => b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 5\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
            _ => failover::response(200, json!({"choices":[{
                "message":answer("on it"),"finish_reason":"stop"
            }]})),
        }
    });
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let mut room = Room::new(
        directory,
        broker,
        Arc::new(crate::session::ConfiguredModels::default()),
        (4, 16),
    );
    room.document["models"]["local-qwen"]["endpoint"] = json!(format!("{base}/v1"));
    room.document["models"]["local-qwen"]["stream"] = json!(false);
    let serving = room.serve().await;
    let inbound = wakes::slack_message("start");
    serving.send(inbound.clone()).await;
    room.until(|| {
        !capture
            .events_where("dekopon_model", &[("message", "model.retry.wait")])
            .is_empty()
    })
    .await;
    serving.stop_work_of(&inbound).await;
    room.posted_once_and_settled(&[HALTED]).await;
    assert_eq!(requests.lock().len(), 2);
    for (count, text) in [(2, "go on"), (3, "and then")] {
        serving.send(wakes::slack_message(text)).await;
        room.until(|| room.chat.posted().len() == count).await;
    }
    room.posted_once_and_settled(&[HALTED, "on it", "on it"])
        .await;
    serving.stop().await;
    let requests = requests.lock();
    assert_eq!(requests.len(), 4);
    let last = |index: usize| {
        requests[index]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"]
            .as_str()
            .unwrap()
    };
    assert!(last(1).contains("jobreport"));
    for part in [DROPPED, "jobs --result 1"] {
        assert_eq!(last(2).matches(part).count(), 1, "{}", last(2));
        assert!(!last(3).contains(part));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_between_finish_and_the_waits_final_scan_reports_the_result_once() {
    for already_finished in [false, true] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::new([answer("on it"), answer("still on it")]);
        let room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        let inbound = wakes::slack_message("start");
        let route = route(model_config());
        let key = crate::conversation::ConversationKey::of(
            &route.agent,
            &route.transport,
            &inbound.conversation,
            Some(inbound.state_owner()),
        );
        let jobs = &room.runner.jobs;
        let history = crate::jobs::History {
            key: key.clone(),
            access: crate::asset::AssetAccess::one_shot(key, String::new()),
        };
        let running = std::cell::Cell::new(Some(room.admit_build(&inbound, None, history.clone())));
        let turn = Arc::new(crate::session::TurnFile::default());
        turn.track_waits();
        let context = crate::jobs::JobContext::for_turn(
            Arc::clone(jobs),
            &inbound,
            Anchor::for_job(&inbound, &route).unwrap(),
            room.runner.broker.clone(),
            route.job_limits(),
        )
        .with_history(history, turn);
        let stop = || {
            let (stopped, untold) = jobs.cancel_owner_work(
                &crate::transport::CancelRequest::of(&inbound),
                crate::transport::OwnerStop::All,
            );
            assert!(stopped.is_empty());
            jobs.keep_untold_stops(untold);
        };
        let id = dekopon_process::JobId::new(1);
        if already_finished {
            drop(running.take().unwrap());
            assert_eq!(room.store.reserved_job_ids(), Some(id));
        }
        let waited = dekopon_shell::JobControl::wait(&context, &[id], &|| {
            drop(running.take().unwrap());
            stop();
            false
        });
        if already_finished {
            stop();
        }
        assert!(matches!(
            waited.as_slice(),
            [Ok(dekopon_shell::JobWait::Exited(_))]
        ));
        assert!(room.store.reserved_job_ids().is_none());
        for text in ["go on", "and then"] {
            run_session(
                Arc::clone(&room.runner),
                route.clone(),
                wakes::slack_message(text),
                Arc::clone(&room.chat) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let heard = models.prompt(0).pop().unwrap().1;
        for part in [&format!("job 1 {DROPPED}"), "jobs --result 1"] {
            assert_eq!(heard.matches(part).count(), 1, "{heard}");
        }
        assert!(!heard.contains("make build"), "{heard}");
        assert!(!models.prompt(1).pop().unwrap().1.contains(DROPPED));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_does_not_name_a_job_whose_result_a_turn_had_taken() {
    let notice = "[gateway: job 1 finished";
    for (taken, turns, expected) in [
        (
            "waited",
            vec![script_call(r"printf '%s%s\n' job report & wait")],
            "jobreport",
        ),
        (
            "joined the running turn",
            vec![script_call("true & sleep 1")],
            notice,
        ),
        (
            "opened its own turn",
            vec![script_call("sleep 1 &"), answer("started")],
            notice,
        ),
    ] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let before = turns.len() + 1;
        let models =
            InterruptibleModel::at_request(turns.into_iter().chain([answer("on it")]), before);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        let serving = room.serve().await;
        let inbound = wakes::slack_message("start");
        serving.send(inbound.clone()).await;
        models.wait_until_entered().await;
        let heard = models.prompt(before - 1).pop().unwrap().1;
        assert!(heard.contains(expected), "{taken}: {heard}");
        serving.stop_work_of(&inbound).await;
        room.until(|| room.chat.posted().last().is_some_and(|text| text == HALTED))
            .await;
        serving.send(wakes::slack_message("go on")).await;
        room.until(|| models.requests() == before + 1).await;
        let heard = models.prompt(before).pop().unwrap().1;
        assert!(!heard.contains(DROPPED), "{taken}: {heard}");
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_names_a_job_whose_own_turn_was_refused_and_is_owed_again() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([script_call("true &"), answer("started"), answer("on it")]);
    let room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 4));
    let mut arrivals = room.runner.jobs.take_arrivals();
    let route = persistent_route(model_config(), window());
    let driver = || Arc::clone(&room.chat) as Arc<dyn ChatDriver>;
    let inbound = wakes::slack_message("start");
    run_session(
        Arc::clone(&room.runner),
        route.clone(),
        inbound.clone(),
        driver(),
    )
    .await;
    let Some(crate::jobs::Arrived::Finished(notice, ticket)) = arrivals.recv().await else {
        panic!("the job announces its end");
    };
    let mut held = None;
    room.until(|| {
        held = room.runner.shell_threads.reserve::<4>().ok();
        held.is_some()
    })
    .await;
    crate::session::run_session_resolving(
        Arc::clone(&room.runner),
        route.clone(),
        notice,
        driver(),
        (String::new(), None, ticket),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    assert_eq!(models.requests(), 2, "the job's own turn never ran");
    assert!(
        room.store.next_at().is_some(),
        "the notice is offered again"
    );
    let (stopped, untold) = room.runner.jobs.cancel_owner_work(
        &crate::transport::CancelRequest::of(&inbound),
        crate::transport::OwnerStop::All,
    );
    assert_eq!(stopped.len(), 1);
    room.runner.jobs.keep_untold_stops(untold);
    drop(held);
    run_session(
        Arc::clone(&room.runner),
        route,
        wakes::slack_message("go on"),
        driver(),
    )
    .await;
    let heard = models.prompt(2).pop().unwrap().1;
    assert!(
        heard.contains(&format!(r#"[gateway: job 1 ("true") {DROPPED}"#)),
        "{heard}"
    );
}

struct RefusesOneBuild {
    script: Arc<ModelScript>,
    refuse: AtomicBool,
}

impl ModelFactory for Arc<RefusesOneBuild> {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if self.refuse.swap(false, Ordering::SeqCst) {
            return Err(SessionError::Model(InferenceError::DeadlineExceeded));
        }
        self.script.build_bound(model, runtime, cancel)
    }
}

const STOPPED_AND_DROPPED: [&str; 2] = [
    "[gateway: the person stopped job 2 (\"sleep 600\"). A stopped job doesn't report back, and what it already did was not undone.]",
    "[gateway: job 1 (\"true\") had already ended when the person said stop, and the stop dropped its report. `jobs --result 1` shows the result.]",
];

struct AfterAStop {
    room: Room,
    models: Arc<RefusesOneBuild>,
}

impl AfterAStop {
    async fn of_a_running_and_a_finished_job() -> Self {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let models = Arc::new(RefusesOneBuild {
            script: ModelScript::new([
                script_call("true & sleep 600 &"),
                answer("started"),
                answer("on it"),
                answer("still on it"),
            ]),
            refuse: AtomicBool::new(false),
        });
        let room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 4));
        let after = Self { room, models };
        after.say("start").await;
        let inbound = wakes::slack_message("start");
        let owner = crate::jobs::JobOwner::of(&inbound);
        let jobs = &after.room.runner.jobs;
        after.room.until(|| ended(&jobs.list(&owner), 1)).await;
        let (stopped, untold) = jobs.cancel_owner_work(
            &crate::transport::CancelRequest::of(&inbound),
            crate::transport::OwnerStop::All,
        );
        assert!(!stopped.is_empty());
        jobs.keep_untold_stops(untold);
        after
    }

    async fn say(&self, text: &str) {
        run_session(
            Arc::clone(&self.room.runner),
            persistent_route(model_config(), window()),
            wakes::slack_message(text),
            Arc::clone(&self.room.chat) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    fn heard(&self, request: usize) -> String {
        self.models.script.prompt(request).pop().unwrap().1
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_notices_of_a_stop_leave_a_long_message_its_last_words() {
    const LAST_WORDS: &str = "Do not deploy.";
    let after = AfterAStop::of_a_running_and_a_finished_job().await;
    let room_for_a_speaker = 100;
    let logs = crate::transport::MAX_INBOUND_TEXT_BYTES - LAST_WORDS.len() - room_for_a_speaker;
    after
        .say(&format!("{}{LAST_WORDS}", "x".repeat(logs)))
        .await;
    let heard = after.heard(2);
    for part in [LAST_WORDS].into_iter().chain(STOPPED_AND_DROPPED) {
        let end = &heard[heard.floor_char_boundary(heard.len().saturating_sub(600))..];
        assert_eq!(heard.matches(part).count(), 1, "{part}: {end}");
    }
}

#[derive(Clone, Copy, Debug)]
enum NeverReached {
    NoFreeThread,
    NoModelClient,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_reached_no_model_leaves_the_notices_of_a_stop_to_the_next_turn() {
    for refusal in [NeverReached::NoFreeThread, NeverReached::NoModelClient] {
        let after = AfterAStop::of_a_running_and_a_finished_job().await;
        let mut held = None;
        match refusal {
            NeverReached::NoFreeThread => {
                after
                    .room
                    .until(|| {
                        held = after.room.runner.shell_threads.reserve::<4>().ok();
                        held.is_some()
                    })
                    .await;
            }
            NeverReached::NoModelClient => after.models.refuse.store(true, Ordering::SeqCst),
        }
        after.say("what happened?").await;
        assert_eq!(after.models.script.requests(), 2, "{refusal:?}");
        drop(held);
        after.say("go on").await;
        let heard = after.heard(2);
        for sentence in STOPPED_AND_DROPPED {
            assert_eq!(heard.matches(sentence).count(), 1, "{refusal:?}: {heard}");
        }
        after.say("and then").await;
        let heard = after.heard(3);
        for sentence in STOPPED_AND_DROPPED {
            assert!(!heard.contains(sentence), "{refusal:?}: {heard}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_script_that_waits_for_both_jobs_shows_each_result_once() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([
        script_call("{ sleep 0.3; echo first-out; } & echo second-out & wait 1; wait 2"),
        answer("both done"),
    ]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    room.remembers();
    let serving = room.serve().await;
    serving.send(wakes::slack_message("run both")).await;
    room.posted_once_and_settled(&["both done"]).await;
    assert_eq!(models.requests(), 2);
    let step = models.prompt(1);
    let outputs: String = step
        .iter()
        .filter(|(role, _)| role != "assistant")
        .map(|(_, text)| text.as_str())
        .collect();
    assert_eq!(outputs.matches("second-out").count(), 1, "{step:?}");
    assert!(!outputs.contains("[gateway: job"), "{step:?}");
    serving.stop().await;
}

#[tokio::test]
async fn a_followed_turn_at_work_when_the_gateway_stops_posts_nothing() {
    for kind in [
        ConversationKind::GroupDirectMessage,
        ConversationKind::Thread,
    ] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let model = InterruptibleModel::at_request([script_call("echo halfway")], 2);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (4, 16));
        room.remembers();
        let ambient = room.follows(kind, "is the build green?");
        let driver = Arc::new(RecordingDriver::default().with_status());
        let serving = room
            .serve_with(Arc::clone(&driver) as Arc<dyn ChatDriver>)
            .await;
        serving.send(ambient).await;
        model.wait_until_entered().await;
        tokio::time::pause();
        if kind == ConversationKind::GroupDirectMessage {
            let shown = || driver.status_object().unwrap().calls() > 0;
            for _ in 0..50 {
                if !shown() {
                    tokio::time::advance(Duration::from_millis(100)).await;
                }
            }
            assert!(shown(), "the turn shows that it is working");
        }
        let task = serving.drain().await;
        tokio::time::advance(Duration::from_millis(4500)).await;
        finished(task).await;
        tokio::time::resume();
        assert!(driver.replies().is_empty(), "{kind}");
    }
}

#[tokio::test]
async fn a_job_report_waits_for_attestation_but_a_terminal_denial_retires_it() {
    use dekopon_broker_protocol::{ERROR_UNAUTHENTICATED, SessionRefusal};
    for (response, retry) in [
        (
            ResponseEnvelope::session_refused(&SessionRefusal::AgentDenied {
                principal: "alice".parse().unwrap(),
            }),
            false,
        ),
        (
            ResponseEnvelope::session_refused(&SessionRefusal::Other),
            true,
        ),
        (
            ResponseEnvelope::error(ERROR_UNAUTHENTICATED, "refused"),
            true,
        ),
    ] {
        let directory = temporary();
        let broker = socket(directory.path());
        let room = Room::new(
            directory,
            broker,
            Arc::new(ModelScript::forbidden()),
            (4, 16),
        );
        room.ends("make build");
        let directory = room.into_directory();
        let mut replies = vec![response];
        replies.extend(listings(1, &["cli-probe.upper"]));
        let (broker, _requests) = stub_broker(directory.path(), replies).await;
        let models = ModelScript::new([answer("build read")]);
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
        room.remembers();
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        room.until(|| room.owed_jobs() == 0).await;
        assert_eq!(room.chat.posted().len(), 1);
        assert_eq!(models.requests(), usize::from(retry));
        if retry {
            assert!(
                models
                    .prompt(0)
                    .last()
                    .unwrap()
                    .1
                    .contains("job 1, ended before that")
            );
            assert_eq!(room.chat.posted().last().unwrap(), "build read");
        }
        serving.stop().await;
        assert_eq!(room.owed_jobs(), 0);
    }
}

#[tokio::test]
async fn waiting_for_one_recovered_job_withdraws_only_its_part_of_the_report() {
    let directory = temporary();
    let broker = socket(directory.path());
    let room = Room::new(
        directory,
        broker,
        Arc::new(ModelScript::forbidden()),
        (4, 16),
    );
    let inbound = room.ends("make one");
    room.ends("make two");
    let directory = room.into_directory();
    let broker = socket(directory.path());
    let room = Room::new(
        directory,
        broker,
        Arc::new(ModelScript::forbidden()),
        (4, 16),
    );
    let reports = room.recover_jobs().await;
    assert_eq!(reports.len(), 1);
    drop(reports);
    let owner = crate::jobs::JobOwner::of(&inbound);
    for id in [1, 2] {
        let waited = room
            .runner
            .jobs
            .wait(&owner, &[dekopon_process::JobId::new(id)], &|| true);
        assert!(waited[0].is_ok());
        let mut due = room.store.take_due(SystemTime::now() + GRACE).unwrap().jobs;
        if id == 1 {
            assert_eq!(due.len(), 1);
            let crate::wake::JobReport::Finished(job) = due.remove(0).report else {
                panic!("expected a file-backed report");
            };
            let text = job.message("").text;
            assert!(!text.contains("job 1,"), "{text}");
            assert!(text.contains("job 2, ended before that"), "{text}");
            assert!(text.contains("1 had ended"), "{text}");
        } else {
            assert!(due.is_empty());
            assert!(room.store.next_at().is_none());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scheduled_wake_and_new_turn_use_the_destination_mounts_after_reload() {
    let directory = catalog_root();
    let broker = broker_back(directory.path(), Vec::new());
    let old = ModelScript::forbidden();
    let new = ModelScript::new([answer("reminder"), answer("reply")]);
    let models = crate::tests::agent_spawn::Models {
        writer: Arc::new(Arc::clone(&new)),
        reviewer: Arc::new(Arc::clone(&old)),
    };
    let mut room = Room::new(directory, broker, Arc::new(models), (4, 16));
    let doc = &mut room.document;
    doc["broker"]["serverUid"] = json!(crate::current_uid());
    doc["models"]["local-qwen"]["mount"] = json!(false);
    doc["models"]["second-model"] = doc["models"]["local-qwen"].clone();
    doc["routes"]["/slack/dev"]["models"] = json!(["second-model"]);
    doc["routes"]["/slack/dev/channel"] = json!({"models":["local-qwen"],"model":"local-qwen"});
    doc["routes"]["/slack/dev/dm"] = json!({"models":["local-qwen"],"model":"local-qwen"});
    let path = write_config(room.directory.path(), doc);
    let (candidate, report) =
        crate::load_candidate(&path, None, config::LoadMode::Check, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let mut gateway = room
        .gateway(Arc::<Chat>::clone(&room.chat))
        .await
        .with_reload(path, candidate.unwrap(), "b".repeat(64))
        .unwrap();
    let mut channel = owned_slack_message("hello", false);
    channel.transport = "dev".into();
    let snapshot = gateway.route_for_test(&channel).unwrap();
    assert_eq!(snapshot.model.name(), "local-qwen");
    once(&room.store, channel_anchor(), "standup", Room::past());
    room.document["routes"]["/slack/dev/channel"] = json!({});
    write_config(room.directory.path(), &room.document);
    gateway.reconcile().await;
    assert!(
        !gateway
            .route_for_test(&channel)
            .unwrap()
            .binds("local-qwen")
    );
    assert!(snapshot.binds("local-qwen"));
    assert!(
        gateway
            .route_for_test(&wakes::slack_message("dm"))
            .unwrap()
            .binds("local-qwen")
    );
    let serving = Serving::serve(gateway, std::future::pending());
    room.posted_once_and_settled(&["reminder"]).await;
    serving.send(channel).await;
    room.posted_once_and_settled(&["reminder", "reply"]).await;
    serving.stop().await;
    assert_eq!((old.requests(), new.requests()), (0, 2));
}
