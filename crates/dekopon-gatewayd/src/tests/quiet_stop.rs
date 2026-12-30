use super::{
    durable_store::{anchor, job},
    follow_dispatch::{ALICE, DiscordFollow, denied, discord_post, unmapped},
    slack_question_restart::{Chat, any_chat, inbound, question_posts},
    slack_room_journal::{RoomDriver, mapped, room_message, room_route},
    transport_supervision::{FakeTransport, ServiceInput},
    *,
};
use crate::{ServeOutcome, gateway::Gateway, transport::OwnerStop, wake::store::Schedule};
use futures_util::FutureExt as _;
use std::sync::mpsc as threads;
use tokio::{
    sync::oneshot,
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use tracing::instrument::WithSubscriber as _;

const LONGEST: Duration = Duration::from_secs(600);
const QUIET: Duration = Duration::from_secs(30);
const GRACE: Duration = Duration::from_secs(5);

// One entry a request: it answers at once, or when the test lets it go.
#[derive(Default)]
struct Turns(Mutex<VecDeque<Option<threads::Receiver<()>>>>);

impl Turns {
    fn holding(turns: impl IntoIterator<Item = Option<threads::Receiver<()>>>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(turns.into_iter().collect())))
    }

    // A turn has its place before its own thread asks the model and takes an entry.
    async fn taken_down_to(&self, left: usize) {
        yield_until("the turn asks the model", || self.0.lock().len() == left).await;
    }
}

struct HeldTurn(Arc<Turns>);

impl ModelFactory for Arc<Turns> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(HeldTurn(Arc::clone(self))))
    }
}

impl ChatModel for HeldTurn {
    fn complete(
        &self,
        messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let held = self.0.0.lock().pop_front().flatten();
        if let Some(held) = held {
            held.recv().ok();
        }
        let asked = messages.last().map(message_text).unwrap_or_default().1;
        Ok(answer(&format!("done: {asked}")))
    }
}

struct Stopped {
    connections_closed: Instant,
    outcome: ServeOutcome,
    terminal: Result<(), crate::GatewaydError>,
}

struct Room {
    _directory: tempfile::TempDir,
    runner: Arc<SessionRunner>,
    driver: Arc<RecordingDriver>,
    people: mpsc::Sender<ServiceInput>,
    signals: mpsc::UnboundedSender<()>,
    lose_transport: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Stopped>,
}

impl Room {
    async fn open(models: Arc<Turns>) -> Self {
        let directory = temporary();
        let (broker, _asked) = stub_broker(directory.path(), listings(8, &["probe.upper"])).await;
        Self::open_on(directory, broker, models, None).await
    }

    async fn open_on(
        directory: tempfile::TempDir,
        broker: ResolvedBroker,
        models: Arc<Turns>,
        fatal: Option<crate::store::FatalWatch>,
    ) -> Self {
        let config = resolved(directory.path(), &document(directory.path())).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let runner = runner_with(broker, Arc::new(models), 4);
        Self::serve(directory, runner, Arc::new(routes), "dev", (None, fatal))
    }

    fn serve(
        directory: tempfile::TempDir,
        runner: Arc<SessionRunner>,
        routes: Arc<RoutingTable>,
        service: &str,
        (driving, fatal): (
            Option<Arc<dyn ChatDriver>>,
            Option<crate::store::FatalWatch>,
        ),
    ) -> Self {
        let (people, transport) = FakeTransport::new(service);
        let driver = Arc::clone(&transport.driver);
        let driving = driving.unwrap_or_else(|| Arc::clone(&driver) as Arc<dyn ChatDriver>);
        let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
        let mut readers = JoinSet::new();
        readers.spawn(crate::read_transport(
            Box::new(transport),
            sender,
            crate::StartRefusal::StopsGateway,
        ));
        let (lose_transport, lost) = oneshot::channel::<()>();
        readers.spawn(async {
            if lost.await.is_err() {
                std::future::pending::<()>().await;
            }
            Err(crate::TransportConnectProblem {
                transport: "lost".to_owned(),
                source: TransportError::Closed,
            })
        });
        let (signals, mut sent) = mpsc::unbounded_channel();
        let (shutdown, quiet) = crate::gateway::quiet::when_to_stop(
            futures_util::stream::poll_fn(move |context| sent.poll_recv(context)),
            LONGEST,
            Arc::clone(&runner),
        );
        let gateway = Gateway::new(
            Arc::clone(&runner),
            routes,
            Arc::default(),
            Arc::new(BTreeMap::from([(service.to_owned(), driving)])),
            Arc::new(vec!["stop".to_owned()]),
        )
        .with_durable(None, fatal, None)
        .with_quiet_watch(quiet);
        let task = tokio::spawn(
            async move {
                let mut terminal = Ok(());
                let mut connections_closed = None;
                let stopped = async {
                    terminal = crate::supervise_transports(&mut readers, shutdown).await;
                    readers.abort_all();
                    connections_closed = Some(Instant::now());
                };
                let outcome = gateway.serve(receiver, stopped, GRACE).await;
                Stopped {
                    connections_closed: connections_closed.unwrap_or_else(Instant::now),
                    outcome,
                    terminal,
                }
            }
            .with_current_subscriber(),
        );
        Self {
            _directory: directory,
            runner,
            driver,
            people,
            signals,
            lose_transport,
            task,
        }
    }

    async fn signal(&self) -> Instant {
        self.signals.send(()).expect("the gateway still serves");
        settle().await;
        Instant::now()
    }

    fn say(&self, inbound: InboundMessage) {
        self.people
            .try_send(Ok(TransportEvent::Message(Box::new(inbound))))
            .expect("the connection is open");
    }

    async fn running(&self, turns: usize) {
        yield_until("the turns run", || {
            self.runner.gate.activity().running == turns
        })
        .await;
    }

    async fn answered(&self, replies: usize) -> Instant {
        yield_until("the turn is answered", || {
            self.driver.replies().len() == replies
        })
        .await;
        Instant::now()
    }

    async fn stopped(self) -> Stopped {
        timeout(LONGEST * 2, self.task)
            .await
            .expect("the gateway stops")
            .expect("the gateway does not panic")
    }

    async fn stopped_with_a_thread_held(self) -> Stopped {
        for _ in 0..LONGEST.as_secs() * 2 {
            if self.task.is_finished() {
                break;
            }
            pass(1).await;
        }
        self.stopped().await
    }

    async fn stops_quietly_after(self, last_work: Instant) {
        let stopped = self.stopped().await;
        assert_about(stopped.connections_closed - last_work, QUIET);
        assert!(matches!(stopped.outcome, ServeOutcome::Shutdown));
        stopped.terminal.expect("a quiet stop is a clean one");
    }
}

// The paused clock does not move by itself while a turn or a check holds a thread.
async fn pass(seconds: u64) {
    for _ in 0..seconds {
        tokio::time::advance(Duration::from_secs(1)).await;
        settle().await;
    }
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

fn assert_about(actual: Duration, expected: Duration) {
    assert!(
        actual >= expected && actual < expected + Duration::from_millis(100),
        "{actual:?} is not {expected:?}"
    );
}

fn stop_lines(capture: &dekopon_test_support::CaptureLayer) -> Vec<(String, String, String)> {
    capture
        .records()
        .iter()
        .filter(|record| {
            matches!(
                record.field("message"),
                Some("gateway.stop.requested" | "gateway.stop.begun")
            )
        })
        .map(|record| {
            let field = |name| record.field(name).unwrap_or_default().to_owned();
            (
                field("detail"),
                field("turns.running"),
                field("jobs.running"),
            )
        })
        .collect()
}

fn line(text: &str, turns: &str, jobs: &str) -> (String, String, String) {
    (text.to_owned(), turns.to_owned(), jobs.to_owned())
}

const ASKED: &str = "asked to stop, waiting for 30 s of quiet";

#[tokio::test(start_paused = true)]
async fn people_are_answered_until_thirty_seconds_after_the_last_turn_ends() {
    let (capture, _guard) = capture_spans();
    let (finish, held) = threads::channel();
    let turns = Turns::holding([Some(held), None]);
    let room = Room::open(Arc::clone(&turns)).await;
    room.say(message("a long one"));
    room.running(1).await;
    turns.taken_down_to(1).await;
    room.signal().await;
    pass(20).await;
    room.say(InboundMessage {
        subject: dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u8other").unwrap())
            .unwrap(),
        message_id: MessageId::Native("second-1".to_owned()),
        ..message_in("second", "still there?")
    });
    room.answered(1).await;
    assert!(room.driver.replies()[0].contains("still there?"));
    pass(45).await;
    finish.send(()).unwrap();
    let ended = room.answered(2).await;
    assert!(room.driver.replies()[1].contains("a long one"));
    room.stops_quietly_after(ended).await;
    assert_eq!(
        stop_lines(&capture),
        [line(ASKED, "1", "0"), line("quiet after 95 s", "0", "0")]
    );
}

#[tokio::test(start_paused = true)]
async fn an_idle_gateway_stops_after_thirty_seconds() {
    let room = Room::open(Arc::default()).await;
    sleep(Duration::from_secs(300)).await;
    let asked = room.signal().await;
    room.stops_quietly_after(asked).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_in_the_last_second_is_answered_and_the_quiet_begins_again() {
    let room = Room::open(Arc::default()).await;
    room.signal().await;
    sleep(Duration::from_secs(29)).await;
    room.say(message("one more thing"));
    let ended = room.answered(1).await;
    room.stops_quietly_after(ended).await;
}

#[tokio::test(start_paused = true)]
async fn what_starts_no_turn_does_not_put_the_stop_off() {
    let no_grant = ResponseEnvelope::chat_capabilities(
        Vec::new(),
        Vec::new(),
        BTreeMap::new(),
        Some("bob".parse().unwrap()),
    );
    let unauthenticated = ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
        "attestation refused",
    );
    let full = ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
        "too many connections",
    );
    for (refusal, told) in [
        (None, 0),
        (Some(unmapped()), 2),
        (Some(denied()), 2),
        (Some(no_grant), 2),
        (Some(unauthenticated), 2),
        (Some(full), 2),
    ] {
        let directory = temporary();
        let ignored = refusal.is_none();
        let answers = refusal.map_or_else(Vec::new, |refusal| vec![refusal; 2]);
        let (broker, _asked) = stub_broker(directory.path(), answers).await;
        let room = Room::open_on(directory, broker, Arc::default(), None).await;
        let asked = room.signal().await;
        for replies in 1..=2 {
            sleep(Duration::from_secs(10)).await;
            let mut inbound = message("hello?");
            if ignored {
                inbound.conversation.kind = ConversationKind::Channel;
                inbound.addressed = Some(false);
            }
            room.say(inbound);
            if !ignored {
                room.answered(replies).await;
            }
        }
        let driver = Arc::clone(&room.driver);
        room.stops_quietly_after(asked).await;
        assert_eq!(driver.replies().len(), told);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_copy_of_a_message_and_a_cancelled_reminder_are_no_turns() {
    let directory = temporary();
    let journal = temporary();
    let grants = (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect();
    let (broker, _asked) = stub_broker(directory.path(), grants).await;
    let models = ModelScript::new([answer("ok")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let id = wakes::once(&store, "call mom", now - Duration::from_secs(2));
    let reminder = store.take_due(now).unwrap().fired.pop().expect("due");
    store
        .cancel_for(&wakes::anchor(), None, id)
        .expect("still waits for its turn");
    let said = room_message("u1", "1.000001", "1.000001", "question");
    let ended = || runner.gate.activity().last_ended;
    let run = |inbound| {
        run_session(
            Arc::clone(&runner),
            room_route(),
            inbound,
            Arc::new(RoomDriver::default()),
        )
    };
    run(reminder.fired.into_inbound()).await;
    assert_eq!(ended(), None);
    run(said.clone()).await;
    let answered = ended();
    assert!(answered.is_some());
    run(said).await;
    assert_eq!(ended(), answered);
    assert_eq!(models.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_running_job_holds_the_stop_until_thirty_seconds_after_it_ends() {
    let (capture, _guard) = capture_spans();
    let room = Room::open(Arc::default()).await;
    let inbound = message("build it");
    let job = room
        .runner
        .jobs
        .admit(
            (
                crate::jobs::JobOwner::of(&inbound),
                inbound.received_at.into_std(),
            ),
            crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap(),
            None,
            Arc::from("build"),
            &room.runner.shell_threads,
        )
        .unwrap();
    room.signal().await;
    sleep(Duration::from_secs(200)).await;
    assert!(!room.task.is_finished());
    // A job its owner stops sends no notice, so no turn follows it.
    let stop = crate::transport::CancelRequest::of(&inbound);
    room.runner.jobs.cancel_owner_work(&stop, OwnerStop::All);
    drop(job);
    let ended = Instant::now();
    room.stops_quietly_after(ended).await;
    assert_eq!(
        stop_lines(&capture),
        [line(ASKED, "0", "1"), line("quiet after 230 s", "0", "0")]
    );
}

#[tokio::test(start_paused = true)]
async fn a_line_a_followed_thread_holds_back_is_answered_before_the_stop() {
    let follow = DiscordFollow::new().await;
    let (broker, _asked) =
        stub_broker(follow.directory.path(), listings(1, &["probe.upper"])).await;
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::<Turns>::default()), 4)).unwrap();
    runner.follow = Some(Arc::clone(&follow.table));
    let room = Room::serve(
        follow.directory,
        Arc::new(runner),
        follow.routes,
        "discord",
        (None, None),
    );
    room.signal().await;
    sleep(Duration::from_secs(20)).await;
    room.say(discord_post(ALICE, "1", "the deploy failed", false));
    sleep(Duration::from_secs(29)).await;
    assert!(!room.task.is_finished());
    assert!(room.driver.replies().is_empty());
    sleep(Duration::from_secs(1)).await;
    let ended = room.answered(1).await;
    room.stops_quietly_after(ended).await;
}

#[tokio::test(start_paused = true)]
async fn a_watchs_check_and_the_job_it_started_do_not_hold_the_stop() {
    let directory = temporary();
    let hold = Arc::new(HeldRun::default());
    let (broker, _asked) = scripted_broker(
        directory.path(),
        [probe_listing(), probe_listing(), probe_listing()]
            .map(|listing| (listing, Vec::new()))
            .into(),
        FIXTURE_WAKE_ACTIONS,
        Some(Arc::clone(&hold)),
    )
    .await;
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let store = wakes::restored_wakes(
        directory.path(),
        crate::config::WakeBounds {
            min_interval: Duration::from_secs(1),
            watch_probe_max_runtime: Duration::from_secs(60),
            ..crate::config::WakeBounds::default()
        },
    );
    let anchor =
        crate::wake::Anchor::from_inbound(&message("watch it"), routes.first_route()).unwrap();
    store
        .register(
            anchor,
            "watch it".to_owned(),
            SystemTime::now() - Duration::from_secs(61),
            Schedule::Watch {
                probe: crate::wake::Probe::scripted_for_test("probe upper --text x & wait"),
                every: Duration::from_secs(60),
                until: Duration::from_secs(600),
            },
        )
        .unwrap();
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::<Turns>::default()), 4)).unwrap();
    runner.wakes = Some(store);
    let room = Room::serve(
        directory,
        Arc::new(runner),
        Arc::new(routes),
        "dev",
        (None, None),
    );
    yield_until("the check's job reaches the broker", || {
        hold.reached.notified().now_or_never().is_some()
    })
    .await;
    let asked = room.signal().await;
    let stopped = room.stopped_with_a_thread_held().await;
    assert_about(stopped.connections_closed - asked, QUIET);
    hold.release.notify_one();
}

#[tokio::test(start_paused = true)]
async fn a_question_nobody_has_answered_does_not_hold_the_stop() {
    let directory = temporary();
    let (broker, _asked) = host_action_responses(
        directory.path(),
        listings(1, &["probe.upper"]),
        &["gateway-actions.ask"],
    )
    .await;
    let models = ModelScript::new([script_call("ask 'Which format?' Text JSON")]);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let room = Room::serve(
        directory,
        runner(broker, models, 4),
        Arc::new(any_chat("reviewer").await),
        "scientist-slack",
        (Some(slack(&http.base).driver()), None),
    );
    room.signal().await;
    room.say(inbound(Chat::Direct, "Format the result"));
    yield_until("the turn that asks ends", || {
        room.runner.gate.activity().last_ended.is_some()
    })
    .await;
    let ended = Instant::now();
    assert_eq!(question_posts(&http).len(), 1);
    room.stops_quietly_after(ended).await;
}

#[tokio::test(start_paused = true)]
async fn a_reminder_due_during_the_wait_is_posted_and_the_quiet_begins_again() {
    let directory = temporary();
    let (broker, _asked) = host_action_responses(
        directory.path(),
        listings(4, &["probe.upper"]),
        FIXTURE_WAKE_ACTIONS,
    )
    .await;
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let store = wakes::wake_store(directory.path());
    let anchor =
        crate::wake::Anchor::from_inbound(&message("remind me"), routes.first_route()).unwrap();
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::<Turns>::default()), 4)).unwrap();
    runner.wakes = Some(Arc::clone(&store));
    let room = Room::serve(
        directory,
        Arc::new(runner),
        Arc::new(routes),
        "dev",
        (None, None),
    );
    room.signal().await;
    sleep(Duration::from_secs(29)).await;
    let once = Schedule::Once {
        after: Duration::from_secs(1),
    };
    let long_due = SystemTime::now() - Duration::from_secs(60);
    store
        .register(anchor, "standup".to_owned(), long_due, once)
        .unwrap();
    // The loop reads the next due time again only after an event.
    let mut ignored = message("nobody is asked");
    ignored.conversation.kind = ConversationKind::Channel;
    ignored.addressed = Some(false);
    room.say(ignored);
    let ended = room.answered(1).await;
    room.stops_quietly_after(ended).await;
}

async fn held_turn() -> (Room, oneshot::Sender<()>) {
    let directory = temporary();
    let (broker, _asked) = stub_broker(directory.path(), listings(2, &["probe.upper"])).await;
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let (finish, held) = oneshot::channel();
    let driver = Arc::new(steering_e2e::HeldReplyDriver {
        recording: RecordingDriver::default(),
        entered: tokio::sync::Notify::new(),
        release: Mutex::new(Some(held)),
    });
    let room = Room::serve(
        directory,
        runner(broker, ModelScript::new([answer("done")]), 4),
        Arc::new(routes),
        "dev",
        (Some(Arc::clone(&driver) as Arc<dyn ChatDriver>), None),
    );
    room.say(message("forever"));
    yield_until("the turn reaches delivery", || {
        driver.entered.notified().now_or_never().is_some()
    })
    .await;
    room.running(1).await;
    (room, finish)
}

#[tokio::test(start_paused = true)]
async fn a_missing_broker_ends_the_stop_wait_after_a_minute() {
    let (capture, _guard) = capture_spans();
    let (room, _never) = held_turn().await;
    room.signal().await;
    sleep(Duration::from_secs(10)).await;
    fs::remove_file(&room.runner.broker.socket_path).unwrap();
    let gone = Instant::now();
    let stopped = room.stopped().await;
    let waited = stopped.connections_closed - gone;
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.stop.begun")]);
    let [begun] = events.as_slice() else {
        panic!("expected one stop, got {events:?}");
    };
    assert_eq!(
        begun.field("reason"),
        Some("broker-gone"),
        "waited {:?} ms, {waited:?} without the broker",
        begun.field("waited_ms")
    );
    assert!((60..=65).contains(&waited.as_secs()), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_broker_returning_after_forty_seconds_restarts_the_absence_wait() {
    let (room, _never) = held_turn().await;
    let socket = &room.runner.broker.socket_path;
    let away = socket.with_extension("away");
    fs::rename(socket, &away).unwrap();
    room.signal().await;
    sleep(Duration::from_secs(40)).await;
    fs::rename(&away, socket).unwrap();
    sleep(Duration::from_secs(30)).await;
    assert!(!room.task.is_finished());
    fs::remove_file(socket).unwrap();
    let slow = UnixListener::bind(socket).unwrap();
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600)).unwrap();
    sleep(Duration::from_secs(70)).await;
    assert!(!room.task.is_finished());
    drop(slow);
    let refusing = Instant::now();
    let stopped = room.stopped().await;
    let waited = stopped.connections_closed - refusing;
    assert!((60..=65).contains(&waited.as_secs()), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_missing_broker_does_not_request_a_stop() {
    let (room, _never) = held_turn().await;
    fs::remove_file(&room.runner.broker.socket_path).unwrap();
    sleep(Duration::from_secs(90)).await;
    assert!(!room.task.is_finished());
    let asked = room.signal().await;
    let stopped = room.stopped().await;
    let waited = stopped.connections_closed - asked;
    assert!((60..=65).contains(&waited.as_secs()), "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_turn_that_never_ends_is_stopped_at_the_longest_wait() {
    let (capture, _guard) = capture_spans();
    let (_never, held) = threads::channel();
    let turns = Turns::holding([Some(held)]);
    let room = Room::open(Arc::clone(&turns)).await;
    room.say(message("forever"));
    room.running(1).await;
    turns.taken_down_to(0).await;
    let asked = room.signal().await;
    let people = room.people.clone();
    let stopped = room.stopped_with_a_thread_held().await;
    assert_about(stopped.connections_closed - asked, LONGEST);
    assert!(matches!(stopped.outcome, ServeOutcome::Shutdown));
    assert!(people.is_closed());
    assert_eq!(
        stop_lines(&capture),
        [
            line(ASKED, "1", "0"),
            line("longest wait reached", "1", "0")
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_second_signal_begins_the_stop_at_once() {
    let (capture, _guard) = capture_spans();
    let (_never, held) = threads::channel();
    let turns = Turns::holding([Some(held)]);
    let room = Room::open(Arc::clone(&turns)).await;
    room.say(message("forever"));
    room.running(1).await;
    turns.taken_down_to(0).await;
    room.signal().await;
    pass(60).await;
    let again = room.signal().await;
    let stopped = room.stopped_with_a_thread_held().await;
    assert_about(stopped.connections_closed - again, Duration::ZERO);
    assert_eq!(
        stop_lines(&capture),
        [line(ASKED, "1", "0"), line("second signal", "1", "0")]
    );
}

#[tokio::test(start_paused = true)]
async fn a_transport_lost_for_good_ends_the_wait_at_once() {
    let mut room = Room::open(Arc::default()).await;
    room.signal().await;
    sleep(Duration::from_secs(10)).await;
    let (unused, _) = oneshot::channel();
    std::mem::replace(&mut room.lose_transport, unused)
        .send(())
        .unwrap();
    let lost = Instant::now();
    let stopped = room.stopped().await;
    assert_about(stopped.connections_closed - lost, Duration::ZERO);
    assert!(matches!(
        stopped.terminal,
        Err(crate::GatewaydError::TransportConnect { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_ends_the_wait_at_once() {
    let directory = temporary();
    let acquired = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.path().join("state.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
    .unwrap();
    let (broker, _asked) = stub_broker(directory.path(), Vec::new()).await;
    let room = Room::open_on(directory, broker, Arc::default(), Some(acquired.fatal)).await;
    room.signal().await;
    sleep(Duration::from_secs(10)).await;
    acquired.store.deny_writes_for_test(true);
    let anchor = anchor();
    acquired
        .store
        .commit(vec![(
            anchor.key(),
            crate::store::Change::JobStarted(job(&anchor, 9, 1)),
        )])
        .unwrap_err();
    let failed = Instant::now();
    let stopped = room.stopped().await;
    assert_about(stopped.connections_closed - failed, Duration::ZERO);
    assert!(matches!(stopped.outcome, ServeOutcome::StoreFailed(_)));
}
