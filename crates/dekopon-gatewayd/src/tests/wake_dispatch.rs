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
        let mut input = document(directory);
        input["routes"][0]["steering"] = json!("queue");
        input["transports"][0]["indicators"] = json!({"templates": {"stopped": HALTED}});
        let config = resolved(directory, &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let (broker, _requests) = host_action_responses(
            directory,
            listings(4, &["cli-probe.upper"]),
            FIXTURE_WAKE_ACTIONS,
        )
        .await;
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
            async { stopped.await.unwrap().send(()).unwrap() },
            GRACE,
            crate::collection::Collector::new(&[], 4),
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
    next.reply = ReplyTarget::Local {
        connection: 2,
        place: Default::default(),
    };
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
        assert!(replies.contains(&(
            ReplyTarget::Local {
                connection,
                place: Default::default()
            },
            HALTED.to_owned()
        )));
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
