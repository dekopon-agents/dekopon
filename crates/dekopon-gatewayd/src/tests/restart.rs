use super::*;
use crate::{
    follow::{FollowHome, FollowTable},
    gateway::CurrentGeneration,
    restart::{Intake, OnStop, Phase, Resume},
    store::{ConversationKey, DurableStore},
    transport::recovery::RecoveringTransport,
};
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(10);
const GRACE: Duration = Duration::from_secs(20);
const ALICE: &str = "u9xyz";

struct LiveSocket {
    url: String,
    frames: mpsc::UnboundedSender<Value>,
    received: mpsc::UnboundedReceiver<Value>,
}

impl LiveSocket {
    fn open(greeting: Vec<Value>) -> Self {
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("live socket binds");
        let address = listener.local_addr().expect("live socket address");
        listener.set_nonblocking(true).expect("pollable");
        let listener = tokio::net::TcpListener::from_std(listener).expect("adopts");
        let (frames, mut outgoing) = mpsc::unbounded_channel::<Value>();
        let (incoming, received) = mpsc::unbounded_channel();
        for frame in greeting {
            frames.send(frame).expect("greeting queues");
        }
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("one client");
            let mut socket = tokio_tungstenite::accept_async(stream)
                .await
                .expect("a WebSocket client");
            loop {
                tokio::select! {
                    frame = outgoing.recv() => {
                        let Some(frame) = frame else { return };
                        if socket.send(Message::text(frame.to_string())).await.is_err() {
                            return;
                        }
                    }
                    message = socket.next() => {
                        let Some(Ok(message)) = message else { return };
                        if let Message::Text(text) = message
                            && incoming.send(serde_json::from_str(&text).expect("JSON")).is_err()
                        {
                            return;
                        }
                    }
                }
            }
        });
        Self {
            url: format!("ws://{address}"),
            frames,
            received,
        }
    }

    fn slack() -> Self {
        Self::open(vec![json!({"type": "hello", "num_connections": 1})])
    }

    fn send(&self, frame: Value) {
        self.frames.send(frame).expect("the socket is open");
    }

    async fn acknowledged(&mut self, envelope: &str) {
        let frame = tokio::time::timeout(WAIT, self.received.recv())
            .await
            .expect("an acknowledgment arrives")
            .expect("the socket is open");
        assert_eq!(frame["envelope_id"], envelope);
    }

    async fn closed_without_acknowledging(&mut self) {
        assert_eq!(
            tokio::time::timeout(WAIT, self.received.recv())
                .await
                .expect("the gateway closes the socket"),
            None
        );
    }
}

struct Life {
    directory: tempfile::TempDir,
    follows: Arc<FollowTable>,
    model: Arc<InterruptibleModel>,
    driver: Arc<RecordingDriver>,
    gate: SessionGate,
    intake: Intake,
    stop: Option<oneshot::Sender<()>>,
    serving: tokio::task::JoinHandle<crate::ServeOutcome>,
    _readers: tokio::task::JoinSet<Result<(), crate::TransportConnectProblem>>,
}

struct Boot {
    store: Option<Arc<DurableStore>>,
    transport: Value,
    route: Value,
    answers: Vec<&'static str>,
    held: usize,
    max_concurrent: usize,
    grace: Duration,
}

impl Boot {
    fn slack(store: &Arc<DurableStore>) -> Self {
        Self {
            store: Some(Arc::clone(store)),
            transport: json!({"name": "scientist-slack", "kind": "slackSocketMode",
                "appTokenEnv": "APP", "botTokenEnv": "BOT"}),
            route: json!({"transport": "scientist-slack", "agent": "reviewer",
                "conversation": {"kind": ["directMessage", "channel"]},
                "memory": {"mode": "oneShot"}}),
            answers: vec!["answered"],
            held: usize::MAX,
            max_concurrent: 4,
            grace: GRACE,
        }
    }

    fn on(mut self, transport: Value, route: Value) -> Self {
        self.transport = transport;
        self.route = route;
        self
    }

    fn holding_the_first_turn(mut self) -> Self {
        self.held = 1;
        self
    }

    async fn start(self, build: impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport>) -> Life {
        let directory = temporary();
        let mut doc = document(directory.path());
        doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
            "assets": {"path": directory.path().join("assets")}});
        doc["transports"][0] = self.transport;
        doc["routes"][0] = self.route;
        let config = resolved(directory.path(), &doc).await;
        let routes = Arc::new(
            RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
        );
        let (follows, owned, messages) = match &self.store {
            Some(store) => {
                let rows = store.restore(SystemTime::now()).expect("restores");
                (rows.follows, rows.ownership, rows.messages)
            }
            None => (Vec::new(), Vec::new(), Vec::new()),
        };
        let table = Arc::new(FollowTable::restored(
            self.store.clone(),
            follows
                .into_iter()
                .map(|(key, row)| {
                    (
                        key.map_or(FollowHome::Retained, FollowHome::Conversation),
                        row,
                    )
                })
                .collect(),
            SystemTime::now(),
        ));
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        generation.set_follow(Some(Arc::clone(&table)));

        let model = InterruptibleModel::at_request(self.answers.into_iter().map(answer), self.held);
        let (broker, _observed) =
            stub_broker(directory.path(), listings(16, &["cli-probe.upper"])).await;
        let mut runner = Arc::into_inner(runner_with(
            broker,
            Arc::new(Arc::clone(&model)),
            self.max_concurrent,
        ))
        .expect("one owner");
        runner.follow = Some(Arc::clone(&table));
        runner.durable = self.store.clone();

        let gate = runner.gate.clone();
        let intake = Intake::default();
        let (mut resume, mut restart) = Resume::new(intake.clone(), messages);
        let mut transport = RecoveringTransport::new(build(generation));
        let name = transport.name().to_owned();
        if let Some(ownership) = transport.thread_ownership() {
            for (_, claim) in owned {
                ownership.claim(claim);
            }
            runner.thread_ownership.insert(name.clone(), ownership);
        }
        let on_stop = transport.resume(&mut resume);
        let (sender, receiver) =
            dekopon_concurrency::Queue::backpressure("gateway.inbound", crate::INBOUND_BUFFER);
        let mut readers = tokio::task::JoinSet::new();
        restart.listeners.add(
            on_stop,
            readers.spawn(crate::read_transport(
                Box::new(transport),
                sender,
                crate::StartRefusal::StopsGateway,
            )),
        );
        let driver = Arc::new(RecordingDriver::default().with_status());
        let drivers = BTreeMap::from([(name, Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
        let gateway = crate::gateway::Gateway::new(
            Arc::new(runner),
            routes,
            Arc::default(),
            Arc::new(drivers),
            Arc::new(vec!["stop".to_owned()]),
        )
        .with_durable(self.store, None, None)
        .with_restart(restart);
        let (stop, stopped) = oneshot::channel::<()>();
        let grace = self.grace;
        let serving = tokio::spawn(async move {
            gateway
                .serve(
                    receiver,
                    async move { stopped.await.expect("the test stops the gateway") },
                    grace,
                )
                .await
        });
        Life {
            directory,
            follows: table,
            model,
            driver,
            gate,
            intake,
            stop: Some(stop),
            serving,
            _readers: readers,
        }
    }
}

impl Life {
    async fn stopping(&mut self) {
        self.stop
            .take()
            .expect("one stop")
            .send(())
            .expect("the gateway serves");
        until("the gateway is stopping", || {
            self.intake.phase() == Phase::Stopping
        })
        .await;
    }

    async fn ended(self) {
        let outcome = tokio::time::timeout(WAIT, self.serving)
            .await
            .expect("the gateway ends")
            .expect("the gateway joins");
        assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
        drop(self.directory);
    }

    async fn answered_once_beside(mut self, saved: &str, control: &str) {
        self.replied(2).await;
        self.stopping().await;
        let model = Arc::clone(&self.model);
        self.ended().await;
        assert_eq!(model.requests(), 2);
        for text in [saved, control] {
            assert_eq!(asked_about(&model, text), 1, "{text}");
        }
    }

    async fn replied(&self, count: usize) -> Vec<String> {
        until("the replies arrive", || {
            self.driver.replies().len() >= count
        })
        .await;
        self.driver.replies()
    }
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn asked_about(model: &InterruptibleModel, text: &str) -> usize {
    (0..model.requests())
        .filter(|request| {
            model
                .prompt(*request)
                .iter()
                .any(|(role, said)| role == "user" && said.contains(text))
        })
        .count()
}

fn saved(store: &DurableStore) -> usize {
    store
        .restore(SystemTime::now())
        .expect("restores")
        .messages
        .len()
}

fn slack_life(socket: &LiveSocket) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    move |generation| Box::new(slack(&http.base).with_generation(generation))
}

async fn held_slack(store: &Arc<DurableStore>) -> (LiveSocket, Life) {
    let mut socket = LiveSocket::slack();
    let life = Boot::slack(store)
        .holding_the_first_turn()
        .start(slack_life(&socket))
        .await;
    socket.send(events_envelope(
        "first",
        direct_message(ALICE, "1700000000.000001", "a long question"),
    ));
    socket.acknowledged("first").await;
    life.model.wait_until_entered().await;
    (socket, life)
}

fn second_question() -> Value {
    direct_message(ALICE, "1700000000.000002", "sent while stopping")
}

async fn slack_message_saved_by_a_stopping_gateway(store: &Arc<DurableStore>) {
    let (mut socket, mut life) = held_slack(store).await;
    life.stopping().await;
    socket.send(events_envelope("second", second_question()));
    socket.acknowledged("second").await;
    assert_eq!(saved(store), 1, "an acknowledged message is in the store");
    life.model.release();
    assert_eq!(life.replied(1).await, ["answered"]);
    assert_eq!(
        life.model.requests(),
        1,
        "a stopping gateway starts no turn"
    );
    life.ended().await;
}

#[tokio::test]
async fn a_slack_message_sent_to_a_stopping_gateway_is_saved_then_answered_by_the_next() {
    let directory = temporary();
    let store = durable_store(directory.path());
    slack_message_saved_by_a_stopping_gateway(&store).await;

    let socket = LiveSocket::slack();
    let mut next = Boot::slack(&store).start(slack_life(&socket)).await;
    assert_eq!(next.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&next.model, "sent while stopping"), 1);
    until("the answered row is deleted", || saved(&store) == 0).await;
    next.stopping().await;
    assert_eq!(next.model.requests(), 1);
    next.ended().await;
}

#[tokio::test]
async fn a_saved_slack_message_slack_sends_again_is_answered_once() {
    let directory = temporary();
    let store = durable_store(directory.path());
    slack_message_saved_by_a_stopping_gateway(&store).await;

    let mut socket = LiveSocket::slack();
    let mut next = Boot::slack(&store);
    next.answers = vec!["answered", "the control"];
    let next = next.start(slack_life(&socket)).await;
    socket.send(events_envelope("second-retry", second_question()));
    socket.send(events_envelope(
        "control",
        app_mention(
            ALICE,
            "1700000000.000003",
            None,
            "<@u0botbot> a new question",
        ),
    ));
    socket.acknowledged("second-retry").await;
    socket.acknowledged("control").await;
    next.answered_once_beside("sent while stopping", "a new question")
        .await;
}

#[tokio::test]
async fn a_message_that_cannot_be_saved_is_not_acknowledged() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    store.deny_writes_for_test(true);
    socket.send(events_envelope("second", second_question()));
    socket.closed_without_acknowledging().await;
    life.model.release();
    assert_eq!(life.replied(1).await, ["answered"]);
    life.ended().await;
}

#[tokio::test]
async fn a_stopping_gateway_with_no_store_closes_its_connections_at_once() {
    let mut socket = LiveSocket::slack();
    let directory = temporary();
    let mut boot = Boot::slack(&durable_store(directory.path())).holding_the_first_turn();
    boot.store = None;
    let mut life = boot.start(slack_life(&socket)).await;
    socket.send(events_envelope(
        "first",
        direct_message(ALICE, "1700000000.000001", "a long question"),
    ));
    socket.acknowledged("first").await;
    life.model.wait_until_entered().await;
    life.stop
        .take()
        .expect("one stop")
        .send(())
        .expect("the gateway serves");
    socket.closed_without_acknowledging().await;
    life.model.release();
    life.replied(1).await;
    life.ended().await;
}

#[tokio::test]
async fn stop_ends_the_running_turn_and_drops_the_saved_message() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    let in_thread = |ts: &str, text: &str| {
        let mut event = direct_message(ALICE, ts, text);
        event["thread_ts"] = json!("1700000000.000001");
        event
    };
    socket.send(events_envelope(
        "second",
        in_thread("1700000000.000002", "and another thing"),
    ));
    socket.acknowledged("second").await;
    assert_eq!(saved(&store), 1);
    socket.send(events_envelope(
        "stop",
        in_thread("1700000000.000003", "stop"),
    ));
    until("the running turn is interrupted", || {
        life.model.interrupted.load(Ordering::SeqCst) == 1
    })
    .await;
    socket.acknowledged("stop").await;
    life.ended().await;
    assert_eq!(saved(&store), 0);
}

#[tokio::test]
async fn a_saved_message_older_than_an_hour_is_dropped_and_logged() {
    let directory = temporary();
    let store = durable_store(directory.path());
    slack_message_saved_by_a_stopping_gateway(&store).await;
    let (capture, _guard) = capture_spans();
    let rows = store
        .restore(SystemTime::now() + Duration::from_secs(61 * 60))
        .expect("restores");
    assert!(rows.messages.is_empty());
    assert_eq!(saved(&store), 0, "the expired row leaves the store");
    let dropped = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("event", "gateway_messages_dropped"),
            ("message.count", "1"),
        ],
    );
    assert_eq!(dropped.len(), 1);
}

#[tokio::test]
async fn a_saved_slack_message_holds_no_token() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    let mention = app_mention(ALICE, "1700000000.000003", None, "<@u0botbot> a mention");
    for (envelope, mut event) in [("direct", second_question()), ("mention", mention)] {
        event["action_token"] = json!("held-by-the-event");
        event["assistant_thread"] = json!({"action_token": "held-by-the-thread", "title": "kept"});
        let mut frame = events_envelope(envelope, event);
        frame["payload"]["token"] = json!("held-by-the-payload");
        socket.send(frame);
        socket.acknowledged(envelope).await;
    }
    let rows = store.restore(SystemTime::now()).expect("restores").messages;
    assert_eq!(rows.len(), 2);
    for (_, row) in rows {
        let frame: Value = serde_json::from_str(&row.frame).expect("a saved frame is JSON");
        let payload = &frame["payload"];
        assert_eq!(payload.get("token"), None);
        assert_eq!(payload["event"].get("action_token"), None);
        assert_eq!(
            payload["event"]["assistant_thread"],
            json!({"title": "kept"})
        );
    }
    life.model.release();
    life.ended().await;
}

fn several() -> [(&'static str, &'static str); 2] {
    [
        ("1700000000.000002", "the second question"),
        ("1700000000.000003", "the third question"),
    ]
}

async fn mentions_saved_by_a_stopping_gateway(
    store: &Arc<DurableStore>,
    mentions: &[(&str, &str)],
) {
    let (mut socket, mut life) = held_slack(store).await;
    life.stopping().await;
    for (ts, text) in mentions {
        let text = format!("<@u0botbot> {text}");
        socket.send(events_envelope(ts, app_mention(ALICE, ts, None, &text)));
        socket.acknowledged(ts).await;
    }
    life.model.release();
    life.ended().await;
    assert_eq!(saved(store), mentions.len());
}

fn slack_life_refusing_the_channel_lookup(
    socket: &LiveSocket,
) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    let handler = slack_handler(vec![socket.url.clone()]);
    let http = spawn_raw_http_mock(move |path| {
        let (status, body) = if path.starts_with("/api/conversations.info") {
            (429, json!({"ok": false, "error": "ratelimited"}))
        } else {
            (200, handler(path, ""))
        };
        (status, "application/json", body.to_string().into_bytes())
    });
    move |generation| Box::new(slack(&http.base).with_generation(generation))
}

#[tokio::test]
async fn a_saved_mention_is_answered_while_slack_refuses_the_channel_lookup() {
    let directory = temporary();
    let store = durable_store(directory.path());
    mentions_saved_by_a_stopping_gateway(&store, &several()[..1]).await;

    let socket = LiveSocket::slack();
    let next = Boot::slack(&store)
        .start(slack_life_refusing_the_channel_lookup(&socket))
        .await;
    assert_eq!(next.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&next.model, "the second question"), 1);
}

#[tokio::test]
async fn a_message_a_stopping_gateway_cannot_place_is_left_for_the_next() {
    let mention = || app_mention(ALICE, "1700000000.000002", None, "<@u0botbot> a mention");
    let untyped = || {
        let mut line = channel_message(ALICE, "1700000000.000002", None, "<@u0botbot> a mention");
        line.as_object_mut()
            .expect("an event")
            .remove("channel_type");
        line
    };
    for event in [mention(), untyped()] {
        let directory = temporary();
        let store = durable_store(directory.path());
        let mut socket = LiveSocket::slack();
        let mut life = Boot::slack(&store)
            .holding_the_first_turn()
            .start(slack_life_refusing_the_channel_lookup(&socket))
            .await;
        socket.send(events_envelope(
            "first",
            direct_message(ALICE, "1700000000.000001", "a long question"),
        ));
        socket.acknowledged("first").await;
        life.model.wait_until_entered().await;
        life.stopping().await;
        socket.send(events_envelope("unplaced", event.clone()));
        // The next acknowledgment being this one's shows the one before it was withheld.
        socket.send(events_envelope("second", second_question()));
        socket.acknowledged("second").await;
        assert_eq!(saved(&store), 1);
        life.model.release();
        life.ended().await;

        let mut socket = LiveSocket::slack();
        let mut boot = Boot::slack(&store);
        boot.answers = vec!["answered"; 2];
        let next = boot.start(slack_life(&socket)).await;
        socket.send(events_envelope("unplaced", event));
        socket.acknowledged("unplaced").await;
        next.answered_once_beside("sent while stopping", "a mention")
            .await;
    }
}

#[tokio::test]
async fn a_thumbs_down_a_stopping_gateway_cannot_look_up_is_not_acknowledged() {
    let directory = temporary();
    let store = durable_store(directory.path());
    // This Slack answers `reactions.get` with an error.
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    socket.send(events_envelope(
        "thumbs-down",
        json!({"type": "reaction_added", "reaction": "-1", "user": ALICE, "item_user": BOT_USER,
            "item": {"type": "message", "channel": "c0123abc", "ts": "1700000000.000005"},
            "event_ts": "1700000000.000006"}),
    ));
    socket.send(events_envelope("second", second_question()));
    socket.acknowledged("second").await;
    life.model.release();
    life.ended().await;
}

#[tokio::test]
async fn a_saved_message_waiting_for_a_place_outlasts_a_second_stop() {
    let directory = temporary();
    let store = durable_store(directory.path());
    mentions_saved_by_a_stopping_gateway(&store, &several()).await;

    let socket = LiveSocket::slack();
    let mut boot = Boot::slack(&store).holding_the_first_turn();
    boot.max_concurrent = 1;
    let mut next = boot.start(slack_life(&socket)).await;
    next.model.wait_until_entered().await;
    until("the row of the message in a turn is deleted", || {
        saved(&store) == 1
    })
    .await;
    next.stopping().await;
    next.model.release();
    next.replied(1).await;
    let (model, driver) = (Arc::clone(&next.model), Arc::clone(&next.driver));
    next.ended().await;
    assert_eq!(model.requests(), 1, "a freed place starts nothing");
    assert_eq!(
        driver.replies(),
        ["answered"],
        "nobody is told to send a saved message again"
    );
    assert_eq!(saved(&store), 1);

    let socket = LiveSocket::slack();
    let last = Boot::slack(&store).start(slack_life(&socket)).await;
    assert_eq!(last.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&last.model, "the third question"), 1);
}

#[tokio::test]
async fn a_github_event_waiting_for_a_place_at_the_stop_is_saved() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let client = reqwest::Client::new();
    let address = free_address();
    let mut boot = github_boot(&store, address).holding_the_first_turn();
    boot.max_concurrent = 1;
    let mut life = boot.start(github_life(address)).await;
    listening(address).await;
    for repository in ["repo", "other"] {
        assert_eq!(
            signed_reload_delivery(&client, address, repository, "pull_request", repository).await,
            reqwest::StatusCode::OK
        );
        if repository == "repo" {
            life.model.wait_until_entered().await;
        }
    }
    life.stopping().await;
    until("the waiting event is saved", || saved(&store) == 1).await;
    life.model.release();
    let model = Arc::clone(&life.model);
    life.ended().await;
    assert_eq!(model.requests(), 1);
    assert_eq!(saved(&store), 1);
}

#[tokio::test]
async fn more_saved_messages_than_places_are_all_answered() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    for index in 2..7 {
        let envelope = format!("envelope-{index}");
        socket.send(events_envelope(
            &envelope,
            app_mention(
                ALICE,
                &format!("1700000000.00000{index}"),
                None,
                "<@u0botbot> one of several",
            ),
        ));
        socket.acknowledged(&envelope).await;
    }
    life.model.release();
    life.ended().await;
    assert_eq!(saved(&store), 5);

    let socket = LiveSocket::slack();
    let mut boot = Boot::slack(&store);
    boot.answers = vec!["answered"; 5];
    boot.max_concurrent = 1;
    let mut next = boot.start(slack_life(&socket)).await;
    assert_eq!(next.replied(5).await, ["answered"; 5]);
    next.stopping().await;
    next.ended().await;
}

fn followed_conversation() -> Conversation {
    Conversation {
        kind: ConversationKind::Thread,
        container: Some(TEAM.to_owned()),
        id: "c0123abc".to_owned(),
        thread: Some("1700000000.000001".to_owned()),
    }
}

fn thread_follow_key() -> String {
    crate::follow::follow_key(
        "scientist-slack",
        "reviewer",
        Some(TEAM),
        "c0123abc:1700000000.000001",
    )
}

fn thread_home() -> ConversationKey {
    ConversationKey::of(
        &"scientist-slack".parse().expect("transport"),
        &followed_conversation(),
    )
}

#[derive(Clone, Copy, Debug)]
enum RouteMemory {
    Persistent,
    OneShot,
}

impl RouteMemory {
    const ALL: [Self; 2] = [Self::Persistent, Self::OneShot];

    const fn mode(self) -> &'static str {
        match self {
            Self::Persistent => "persistent",
            Self::OneShot => "oneShot",
        }
    }

    fn home(self) -> FollowHome {
        match self {
            Self::Persistent => FollowHome::Conversation(thread_home()),
            Self::OneShot => FollowHome::Memory,
        }
    }

    fn follow(self, life: &Life) {
        life.follows
            .stay_and_write(&thread_follow_key(), self.home(), SystemTime::now())
            .expect("the thread is followed");
    }
}

fn followed_boot(store: &Arc<DurableStore>, memory: RouteMemory) -> Boot {
    let mut boot = Boot::slack(store);
    boot.route["conversation"] = json!({"kind": ["channel"]});
    boot.route["memory"] = json!({"mode": memory.mode()});
    boot
}

fn followed_line() -> Value {
    channel_message(
        ALICE,
        "1700000000.000002",
        Some("1700000000.000001"),
        "a line nobody addressed",
    )
}

async fn answers_to_the_saved_line(boot: Boot) -> usize {
    let socket = LiveSocket::slack();
    let store = Arc::clone(boot.store.as_ref().expect("a store"));
    let next = boot.start(slack_life(&socket)).await;
    for _ in 0..30 {
        // The restored line waits for more lines, as a new one does.
        tokio::time::sleep(Duration::from_millis(300)).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        if !next.driver.replies().is_empty() || saved(&store) == 0 {
            break;
        }
    }
    until("the line is answered or dropped", || saved(&store) == 0).await;
    let asked = asked_about(&next.model, "a line nobody addressed");
    next.replied(asked).await;
    asked
}

#[tokio::test]
async fn a_line_waiting_in_a_followed_thread_is_answered_after_the_restart() {
    for memory in RouteMemory::ALL {
        let directory = temporary();
        let store = durable_store(directory.path());
        let mut socket = LiveSocket::slack();
        let mut life = followed_boot(&store, memory)
            .start(slack_life(&socket))
            .await;
        memory.follow(&life);
        socket.send(events_envelope("line", followed_line()));
        socket.acknowledged("line").await;
        life.stopping().await;
        let model = Arc::clone(&life.model);
        life.ended().await;
        assert_eq!(model.requests(), 0);
        assert_eq!(saved(&store), 1);
        assert_eq!(
            answers_to_the_saved_line(followed_boot(&store, memory)).await,
            1,
            "{memory:?}"
        );
    }
}

#[tokio::test]
async fn a_line_sent_to_a_stopping_gateway_is_dropped_once_its_thread_is_left() {
    for memory in RouteMemory::ALL {
        let directory = temporary();
        let store = durable_store(directory.path());
        let mut socket = LiveSocket::slack();
        let mut life = followed_boot(&store, memory)
            .holding_the_first_turn()
            .start(slack_life(&socket))
            .await;
        socket.send(events_envelope(
            "first",
            app_mention(ALICE, "1700000000.000009", None, "<@u0botbot> elsewhere"),
        ));
        socket.acknowledged("first").await;
        life.model.wait_until_entered().await;
        memory.follow(&life);
        life.stopping().await;
        socket.send(events_envelope("line", followed_line()));
        socket.acknowledged("line").await;
        let follows = || {
            store
                .restore(SystemTime::now())
                .expect("restores")
                .follows
                .len()
        };
        assert_eq!((saved(&store), follows()), (1, 1), "{memory:?}");
        life.follows
            .leave(&thread_follow_key())
            .expect("the thread is left");
        assert_eq!(follows(), 0, "{memory:?}");
        life.model.release();
        life.ended().await;
        assert_eq!(
            answers_to_the_saved_line(followed_boot(&store, memory)).await,
            0,
            "{memory:?}"
        );
    }
}

#[tokio::test]
async fn a_followed_line_behind_a_running_turn_is_answered_after_the_restart() {
    for memory in RouteMemory::ALL {
        let directory = temporary();
        let store = durable_store(directory.path());
        let mut socket = LiveSocket::slack();
        let mut life = followed_boot(&store, memory)
            .holding_the_first_turn()
            .start(slack_life(&socket))
            .await;
        memory.follow(&life);
        socket.send(events_envelope(
            "mention",
            app_mention(
                "u7other",
                "1700000000.000001",
                None,
                "<@u0botbot> a long question",
            ),
        ));
        socket.acknowledged("mention").await;
        life.model.wait_until_entered().await;
        socket.send(events_envelope("line", followed_line()));
        socket.acknowledged("line").await;
        let mut line = message("");
        line.transport = "scientist-slack".to_owned();
        line.conversation = followed_conversation();
        until("the line waits behind the turn", || {
            life.gate.has_waiting(&line)
        })
        .await;
        life.stopping().await;
        until("the line is saved", || saved(&store) == 1).await;
        life.model.release();
        let model = Arc::clone(&life.model);
        life.ended().await;
        assert_eq!(model.requests(), 1);
        assert_eq!(
            answers_to_the_saved_line(followed_boot(&store, memory)).await,
            1,
            "{memory:?}"
        );
    }
}

fn agent_life(socket: &LiveSocket) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    move |generation| {
        Box::new(
            slack_with(
                &http.base,
                SlackExperience::Agent,
                LivenessConfig::default(),
            )
            .with_generation(generation),
        )
    }
}

fn agent_boot(store: &Arc<DurableStore>) -> Boot {
    let mut boot = Boot::slack(store);
    boot.transport["experience"] = json!("agent");
    boot
}

#[tokio::test]
async fn an_unmentioned_line_in_its_askers_own_thread_is_answered_after_the_restart() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut socket = LiveSocket::slack();
    let mut life = agent_boot(&store)
        .holding_the_first_turn()
        .start(agent_life(&socket))
        .await;
    socket.send(events_envelope(
        "mention",
        app_mention(
            ALICE,
            "1700000000.000001",
            None,
            "<@u0botbot> a long question",
        ),
    ));
    socket.acknowledged("mention").await;
    life.model.wait_until_entered().await;
    life.stopping().await;
    socket.send(events_envelope("line", followed_line()));
    socket.acknowledged("line").await;
    life.model.release();
    life.ended().await;
    assert_eq!(saved(&store), 1);

    let socket = LiveSocket::slack();
    let next = agent_boot(&store).start(agent_life(&socket)).await;
    assert_eq!(next.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&next.model, "a line nobody addressed"), 1);
}

#[tokio::test]
async fn a_stop_in_the_main_box_drops_a_message_saved_from_another_thread() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut socket = LiveSocket::slack();
    let mut life = agent_boot(&store)
        .holding_the_first_turn()
        .start(agent_life(&socket))
        .await;
    socket.send(events_envelope(
        "first",
        direct_message(ALICE, "1700000000.000001", "a long question"),
    ));
    socket.acknowledged("first").await;
    life.model.wait_until_entered().await;
    life.stopping().await;
    socket.send(events_envelope("second", second_question()));
    socket.acknowledged("second").await;
    assert_eq!(saved(&store), 1);
    socket.send(events_envelope(
        "stop",
        direct_message(ALICE, "1700000000.000003", "stop"),
    ));
    socket.acknowledged("stop").await;
    assert_eq!(saved(&store), 0);
    until("the running turn is interrupted", || {
        life.model.interrupted.load(Ordering::SeqCst) == 1
    })
    .await;
    life.ended().await;
}

fn discord_life(socket: &LiveSocket) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    move |_| Box::new(discord(&http.base))
}

fn discord_socket() -> LiveSocket {
    let socket = LiveSocket::open(vec![json!({"op": 10, "d": {"heartbeat_interval": 60_000}})]);
    socket.send(discord_dispatch(
        1,
        "READY",
        json!({
            "session_id": "discord-session-1",
            "resume_gateway_url": socket.url,
            "user": {"id": DISCORD_BOT, "username": "dekopon"}
        }),
    ));
    socket
}

fn discord_boot(store: &Arc<DurableStore>) -> Boot {
    Boot::slack(store).on(
        json!({"name": "community-discord", "kind": "discordGateway", "botTokenEnv": "BOT"}),
        json!({"transport": "community-discord", "agent": "reviewer",
            "conversation": {"kind": ["directMessage", "channel"]},
            "memory": {"mode": "oneShot"}}),
    )
}

#[tokio::test]
async fn a_discord_message_sent_to_a_stopping_gateway_is_answered_by_the_next() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let socket = discord_socket();
    let mut life = discord_boot(&store)
        .holding_the_first_turn()
        .start(discord_life(&socket))
        .await;
    let sent = |id: &str, channel: &str, guild: Option<&str>, text: &str| {
        let mut message = discord_message(id, channel, guild, DISCORD_USER, false, text);
        message["mentions"] = json!([{"id": DISCORD_BOT}]);
        discord_dispatch(2, "MESSAGE_CREATE", message)
    };
    socket.send(sent(
        DISCORD_MESSAGE,
        DISCORD_CHANNEL,
        None,
        "a long question",
    ));
    life.model.wait_until_entered().await;
    life.stopping().await;
    socket.send(sent(
        "333333333333333334",
        "222222222222222223",
        Some(DISCORD_GUILD),
        "sent while stopping",
    ));
    until("the message is saved", || saved(&store) == 1).await;
    life.model.release();
    assert_eq!(life.replied(1).await, ["answered"]);
    assert_eq!(life.model.requests(), 1);
    life.ended().await;

    let socket = discord_socket();
    let mut next = discord_boot(&store).start(discord_life(&socket)).await;
    assert_eq!(next.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&next.model, "sent while stopping"), 1);
    until("the answered row is deleted", || saved(&store) == 0).await;
    next.stopping().await;
    assert_eq!(next.model.requests(), 1);
    next.ended().await;
}

fn free_address() -> std::net::SocketAddr {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe binds");
    probe.local_addr().expect("address")
}

async fn listening(address: std::net::SocketAddr) {
    tokio::time::timeout(WAIT, async {
        while tokio::net::TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the webhook listens");
}

fn github_boot(store: &Arc<DurableStore>, address: std::net::SocketAddr) -> Boot {
    Boot::slack(store).on(
        json!({"kind": "githubWebhook", "name": "github", "bind": address.to_string(),
            "secretEnv": "PATH"}),
        json!({"transport": "github", "agent": "reviewer", "memory": {"mode": "oneShot"},
            "conversation": {"kind": ["channel"], "container": "owner",
                "ids": ["owner.repo", "owner.other"]},
            "githubEvents": ["pull_request"]}),
    )
}

fn github_life(
    address: std::net::SocketAddr,
) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    move |generation| {
        Box::new(crate::transport::github::GithubTransport::new(
            "github".to_owned(),
            address,
            "secret".to_owned(),
            generation,
            None,
        ))
    }
}

#[tokio::test]
async fn a_github_event_sent_to_a_stopping_gateway_wakes_its_agent_once_after_the_restart() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let client = reqwest::Client::new();
    let address = free_address();
    let mut life = github_boot(&store, address)
        .holding_the_first_turn()
        .start(github_life(address))
        .await;
    listening(address).await;
    let deliver = |guid: &'static str, repo: &'static str| {
        signed_reload_delivery(&client, address, guid, "pull_request", repo)
    };
    assert_eq!(deliver("first", "repo").await, reqwest::StatusCode::OK);
    life.model.wait_until_entered().await;
    life.stopping().await;
    assert_eq!(deliver("second", "other").await, reqwest::StatusCode::OK);
    assert_eq!(saved(&store), 1, "an accepted event is in the store");
    assert_eq!(
        deliver("ignored", "unlisted").await,
        reqwest::StatusCode::OK
    );
    assert_eq!(saved(&store), 1, "an event no route lists is not stored");
    life.model.release();
    until("the first turn ends", || !life.driver.replies().is_empty()).await;
    assert_eq!(life.model.requests(), 1);
    life.ended().await;

    let mut boot = github_boot(&store, address);
    boot.answers = vec!["answered", "the control"];
    let next = boot.start(github_life(address)).await;
    listening(address).await;
    assert_eq!(deliver("second", "other").await, reqwest::StatusCode::OK);
    assert_eq!(deliver("control", "repo").await, reqwest::StatusCode::OK);
    next.answered_once_beside("second", "control").await;
    assert_eq!(saved(&store), 0);
}

#[tokio::test]
async fn a_github_event_that_cannot_be_saved_is_refused() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let client = reqwest::Client::new();
    let address = free_address();
    let mut life = github_boot(&store, address)
        .holding_the_first_turn()
        .start(github_life(address))
        .await;
    listening(address).await;
    assert_eq!(
        signed_reload_delivery(&client, address, "first", "pull_request", "repo").await,
        reqwest::StatusCode::OK
    );
    life.model.wait_until_entered().await;
    life.stopping().await;
    store.deny_writes_for_test(true);
    let mut claim = crate::transport::github::tests::sample("pull_request");
    claim["repository"]["name"] = json!("other");
    let body = serde_json::to_vec(&claim).expect("body");
    let refused = client
        .post(format!("http://{address}/webhooks/github"))
        .header(
            "x-hub-signature-256",
            format!("sha256={}", signature_hex(b"secret", &body)),
        )
        .header("x-github-delivery", "second")
        .header("x-github-event", "pull_request")
        .body(body)
        .send()
        .await;
    // Closing the listener can cut the refusal off; either way the event was not accepted.
    assert!(refused.is_err() || refused.is_ok_and(|response| !response.status().is_success()));
    life.model.release();
    life.ended().await;
}

fn whatsapp_boot(store: &Arc<DurableStore>, address: std::net::SocketAddr) -> Boot {
    Boot::slack(store).on(
        json!({"kind": "whatsappCloudApi", "name": "wa", "appSecretEnv": "APP_SECRET",
            "verifyTokenEnv": "VERIFY_TOKEN", "accessTokenEnv": "ACCESS_TOKEN",
            "bind": address.to_string(), "callbackPath": "/wa", "wabaId": "123",
            "phoneNumberId": "456", "graphApiVersion": "v23.0"}),
        json!({"transport": "wa", "agent": "reviewer",
            "conversation": {"kind": ["directMessage"]}, "memory": {"mode": "oneShot"}}),
    )
}

fn whatsapp_life(
    address: std::net::SocketAddr,
) -> impl FnOnce(CurrentGeneration) -> Box<dyn ChatTransport> {
    move |_| {
        Box::new(whatsapp_transport(
            "wa",
            address,
            "http://127.0.0.1:9",
            "secret",
            LivenessSettings::default(),
        ))
    }
}

async fn send_whatsapp(address: std::net::SocketAddr, id: &str, from: &str) -> reqwest::Response {
    let body = serde_json::to_vec(&json!({
        "object": "whatsapp_business_account",
        "entry": [{"id": "123", "changes": [{"field": "messages", "value": {
            "messaging_product": "whatsapp", "metadata": {"phone_number_id": "456"},
            "contacts": [{"wa_id": from}],
            "messages": [{"id": id, "from": from, "timestamp": "1700000000",
                "type": "text", "text": {"body": format!("text of {id}")}}]
        }}]}]
    }))
    .expect("body");
    post_signed(
        &reqwest::Client::new(),
        format!("http://{address}/wa"),
        b"secret",
        body,
        &[],
    )
    .await
}

#[tokio::test]
async fn a_whatsapp_message_sent_to_a_stopping_gateway_is_answered_once_by_the_next() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let address = free_address();
    let mut life = whatsapp_boot(&store, address)
        .holding_the_first_turn()
        .start(whatsapp_life(address))
        .await;
    listening(address).await;
    assert!(
        send_whatsapp(address, "wamid.1", "16035550100")
            .await
            .status()
            .is_success()
    );
    life.model.wait_until_entered().await;
    life.stopping().await;
    assert!(
        send_whatsapp(address, "wamid.2", "16035550101")
            .await
            .status()
            .is_success()
    );
    assert_eq!(saved(&store), 1);
    life.model.release();
    life.replied(1).await;
    assert_eq!(life.model.requests(), 1);
    life.ended().await;

    let mut boot = whatsapp_boot(&store, address);
    boot.answers = vec!["answered", "the control"];
    let next = boot.start(whatsapp_life(address)).await;
    listening(address).await;
    assert!(
        send_whatsapp(address, "wamid.2", "16035550101")
            .await
            .status()
            .is_success()
    );
    assert!(
        send_whatsapp(address, "wamid.3", "16035550102")
            .await
            .status()
            .is_success()
    );
    next.answered_once_beside("text of wamid.2", "text of wamid.3")
        .await;
}

#[tokio::test]
async fn telegram_is_not_polled_past_a_message_that_was_not_saved() {
    for denied in [false, true] {
        let directory = temporary();
        let store = durable_store(directory.path());
        let updates = Arc::new(Mutex::new(vec![
            json!({"update_id": 1, "message": telegram_message(7, false, 1, "a long question")}),
        ]));
        let served = Arc::clone(&updates);
        let http = spawn_http_mock(move |path: &str, _: &str| {
            if path.contains("getMe") {
                return json!({"ok": true,
                    "result": {"id": 1, "is_bot": true, "username": "dekopon_bot"}});
            }
            let offset = path
                .split_once("offset=")
                .and_then(|(_, rest)| rest.split('&').next())
                .and_then(|offset| offset.parse::<i64>().ok())
                .unwrap_or_default();
            // The mock answers at once, so an idle poll waits here as Telegram's long poll does.
            std::thread::sleep(Duration::from_millis(5));
            let waiting = served
                .lock()
                .iter()
                .filter(|update| update["update_id"].as_i64() >= Some(offset))
                .cloned()
                .collect::<Vec<_>>();
            json!({"ok": true, "result": waiting})
        });
        let boot = Boot::slack(&store).on(
            json!({"name": "tg", "kind": "telegramLongPoll", "botTokenEnv": "BOT"}),
            json!({"transport": "tg", "agent": "reviewer",
                "conversation": {"kind": ["directMessage"]}, "memory": {"mode": "oneShot"}}),
        );
        let base = http.base.clone();
        let mut life = boot
            .holding_the_first_turn()
            .start(move |_| Box::new(telegram(&base)))
            .await;
        life.model.wait_until_entered().await;
        life.stopping().await;
        store.deny_writes_for_test(denied);
        updates
            .lock()
            .push(json!({"update_id": 2, "message": telegram_message(7, false, 2, "again")}));
        let confirmed = || {
            http.calls()
                .iter()
                .any(|(path, _)| path.contains("offset=3"))
        };
        if denied {
            until("the message is offered", || {
                http.calls()
                    .iter()
                    .filter(|(path, _)| path.contains("offset=2"))
                    .count()
                    > 1
            })
            .await;
        } else {
            until("the saved message is confirmed", confirmed).await;
            assert_eq!(saved(&store), 1);
        }
        life.model.release();
        life.ended().await;
        assert_eq!(confirmed(), !denied);
    }
}

#[derive(Default)]
struct ScriptedTransport {
    events: VecDeque<TransportEvent>,
    inbox: crate::restart::Inbox,
}

impl ScriptedTransport {
    fn new(events: impl IntoIterator<Item = TransportEvent>) -> Self {
        Self {
            events: events.into_iter().collect(),
            ..Self::default()
        }
    }
}

impl ChatTransport for ScriptedTransport {
    fn name(&self) -> &str {
        "dev"
    }

    fn connect(
        &mut self,
    ) -> futures_util::future::BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async { Ok(TransportIdentity::default()) })
    }

    fn next(
        &mut self,
    ) -> futures_util::future::BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async {
            match self.events.pop_front() {
                Some(event) => Ok(event),
                None => {
                    self.inbox.finish();
                    std::future::pending().await
                }
            }
        })
    }

    fn resume(&mut self, resume: &mut Resume) -> OnStop {
        self.inbox = resume.inbox("dev");
        assert_eq!(self.inbox.begin(), Phase::Serving);
        OnStop::KeepListening
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::new(RecordingDriver::default())
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_with_no_turn_running_takes_no_time() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut life = Boot::slack(&store)
        .on(
            document(directory.path())["transports"][0].clone(),
            document(directory.path())["routes"][0].clone(),
        )
        .start(|_| Box::new(ScriptedTransport::default()))
        .await;
    let asked = tokio::time::Instant::now();
    life.stop
        .take()
        .expect("one stop")
        .send(())
        .expect("the gateway serves");
    life.ended().await;
    assert_eq!(asked.elapsed(), Duration::ZERO);
}

fn acknowledged_before_the_stop() -> TransportEvent {
    let mut acknowledged = message("acknowledged, not yet read");
    acknowledged.originals = Vec::from_iter(crate::restart::Original::of(
        &json!({"text": "acknowledged"}),
        &tracing::Span::none(),
    ));
    TransportEvent::Message(Box::new(acknowledged))
}

fn scripted_boot(store: &Arc<DurableStore>, directory: &Path) -> Boot {
    let document = document(directory);
    Boot::slack(store).on(
        document["transports"][0].clone(),
        document["routes"][0].clone(),
    )
}

#[tokio::test]
async fn every_message_acknowledged_before_the_stop_is_saved() {
    const ACKNOWLEDGED: usize = 128;
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut life = scripted_boot(&store, directory.path())
        .start(|_| {
            Box::new(ScriptedTransport::new(
                std::iter::repeat_with(acknowledged_before_the_stop).take(ACKNOWLEDGED),
            ))
        })
        .await;
    // The gateway's task has not run yet, so the stop comes before it reads its queue.
    life.stop
        .take()
        .expect("one stop")
        .send(())
        .expect("the gateway serves");
    let model = Arc::clone(&life.model);
    life.ended().await;
    assert_eq!(model.requests(), 0);
    assert_eq!(saved(&store), ACKNOWLEDGED);
}

#[tokio::test]
async fn a_store_that_does_not_answer_ends_neither_the_grace_nor_a_delivery() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut socket = LiveSocket::slack();
    let mut boot = Boot::slack(&store).holding_the_first_turn();
    boot.grace = Duration::from_secs(2);
    let mut life = boot.start(slack_life(&socket)).await;
    socket.send(events_envelope(
        "first",
        direct_message(ALICE, "1700000000.000001", "a long question"),
    ));
    socket.acknowledged("first").await;
    life.model.wait_until_entered().await;
    life.stopping().await;
    let (free, freed) = std::sync::mpsc::channel::<()>();
    let (taken, held) = oneshot::channel();
    let stuck = Arc::clone(&store);
    let holder = std::thread::spawn(move || {
        let _held = stuck.hold_for_test();
        taken.send(()).expect("the test waits for the lock");
        freed.recv().expect("the test frees the store");
    });
    held.await.expect("the store is held");
    socket.send(events_envelope("second", second_question()));
    socket.closed_without_acknowledging().await;
    life.ended().await;
    free.send(()).expect("the holder waits");
    holder.join().expect("the holder ends");
}

#[tokio::test]
async fn a_stop_whose_saved_message_cannot_be_deleted_is_not_acknowledged() {
    let in_thread = |ts: &str, text: &str| {
        let mut event = direct_message(ALICE, ts, text);
        event["thread_ts"] = json!("1700000000.000001");
        event
    };
    let pressed = json!({
        "type": "interactive",
        "envelope_id": "stop",
        "payload": {
            "type": "block_actions",
            "team": {"id": TEAM},
            "user": {"id": ALICE},
            "channel": {"id": "d0123abc"},
            "message": {"ts": "1700000000.000009", "thread_ts": "1700000000.000001"},
            "actions": [{"action_id": "dekopon-cancel", "value": "d0123abc"}],
        },
    });
    let said = events_envelope("stop", in_thread("1700000000.000003", "stop"));
    for stop in [said, pressed] {
        let directory = temporary();
        let store = durable_store(directory.path());
        let (mut socket, mut life) = held_slack(&store).await;
        life.stopping().await;
        socket.send(events_envelope(
            "second",
            in_thread("1700000000.000002", "and another thing"),
        ));
        socket.acknowledged("second").await;
        store.deny_writes_for_test(true);
        socket.send(stop);
        socket.closed_without_acknowledging().await;
        life.ended().await;
    }
}

#[tokio::test]
async fn a_saved_message_still_waiting_behind_a_turn_outlasts_a_second_stop() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let (mut socket, mut life) = held_slack(&store).await;
    life.stopping().await;
    for (envelope, ts, text) in [
        ("second", "1700000000.000002", "the second question"),
        ("third", "1700000000.000003", "the third question"),
    ] {
        let mut event = direct_message(ALICE, ts, text);
        event["thread_ts"] = json!("1700000000.000001");
        socket.send(events_envelope(envelope, event));
        socket.acknowledged(envelope).await;
    }
    life.model.release();
    life.ended().await;
    assert_eq!(saved(&store), 2);

    let socket = LiveSocket::slack();
    let mut boot = Boot::slack(&store).holding_the_first_turn();
    boot.route["steering"] = json!("queue");
    let mut next = boot.start(slack_life(&socket)).await;
    next.model.wait_until_entered().await;
    until("the row of the message in a turn is deleted", || {
        saved(&store) == 1
    })
    .await;
    next.stopping().await;
    next.model.release();
    assert_eq!(next.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&next.model, "the third question"), 0);
    next.ended().await;
    assert_eq!(saved(&store), 1);

    let socket = LiveSocket::slack();
    let last = Boot::slack(&store).start(slack_life(&socket)).await;
    assert_eq!(last.replied(1).await, ["answered"]);
    assert_eq!(asked_about(&last.model, "the third question"), 1);
}

#[tokio::test]
async fn a_github_event_waiting_behind_a_turn_at_the_stop_is_saved() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let client = reqwest::Client::new();
    let address = free_address();
    let mut life = github_boot(&store, address)
        .holding_the_first_turn()
        .start(github_life(address))
        .await;
    listening(address).await;
    for guid in ["first", "second", "third"] {
        assert_eq!(
            signed_reload_delivery(&client, address, guid, "pull_request", "repo").await,
            reqwest::StatusCode::OK
        );
        if guid == "first" {
            life.model.wait_until_entered().await;
        }
    }
    life.stopping().await;
    until("both waiting events are saved", || saved(&store) == 2).await;
    life.model.release();
    until("the first turn ends", || !life.driver.replies().is_empty()).await;
    let model = Arc::clone(&life.model);
    life.ended().await;
    assert_eq!(model.requests(), 1);
    assert_eq!(saved(&store), 2);
}

#[tokio::test]
async fn a_saved_message_is_answered_under_the_trace_it_was_received_in() {
    use dekopon_broker_protocol::ChatTransportKind;
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;
    let (provider, _sink) = exporting_provider();
    let _guard = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")))
        .set_default();
    let directory = temporary();
    let store = durable_store(directory.path());
    let received = crate::transport::receive_span(ChatTransportKind::Slack);
    let mut question = message("saved");
    question.originals = Vec::from_iter(crate::restart::Original::of(&json!({}), &received));
    let (_, restart) = Resume::new(Intake::default(), Vec::new());
    let saving = crate::restart::Saving {
        store: Arc::clone(&store),
        until: tokio::time::Instant::now() + WAIT,
    };
    restart
        .save(&saving, question, crate::restart::Listening::default())
        .await
        .expect("saves");
    let rows = store.restore(SystemTime::now()).expect("restores").messages;
    let (mut resume, _restart) = Resume::new(Intake::default(), rows);
    let mut saved = resume.saved("dev");
    let (_original, again) = saved
        .pop_front()
        .expect("one saved message")
        .open(ChatTransportKind::Slack);
    let trace = |span: &tracing::Span| {
        dekopon_telemetry::span_trace_context(span)
            .expect("a sampled receipt")
            .trace_id
    };
    assert_eq!(trace(&again), trace(&received));
}

#[tokio::test]
async fn a_discord_channel_with_more_saved_messages_than_lookups_can_hold_answers_them_all() {
    const SENT: usize = 33;
    let directory = temporary();
    let store = durable_store(directory.path());
    let socket = discord_socket();
    let mut life = discord_boot(&store)
        .holding_the_first_turn()
        .start(discord_life(&socket))
        .await;
    let sent = |index: usize, channel: &str, guild: Option<&str>, text: &str| {
        let id = (333_333_333_333_333_000 + index).to_string();
        let mut message = discord_message(&id, channel, guild, DISCORD_USER, false, text);
        message["mentions"] = json!([{"id": DISCORD_BOT}]);
        discord_dispatch(2, "MESSAGE_CREATE", message)
    };
    socket.send(sent(0, DISCORD_CHANNEL, None, "a long question"));
    life.model.wait_until_entered().await;
    life.stopping().await;
    let text = |index: usize| format!("mention number {index}.");
    for index in 1..=SENT {
        let guild = Some(DISCORD_GUILD);
        socket.send(sent(index, "222222222222222223", guild, &text(index)));
        // One at a time, so the channel's own lookup is never full here.
        until("the mention is saved", || saved(&store) == index).await;
    }
    life.model.release();
    life.ended().await;

    let socket = discord_socket();
    let mut boot = discord_boot(&store);
    boot.answers = vec!["answered"; SENT];
    let next = boot.start(discord_life(&socket)).await;
    until("every saved mention reaches a turn", || {
        (1..=SENT).all(|index| asked_about(&next.model, &text(index)) > 0)
    })
    .await;
}

#[tokio::test]
async fn a_message_still_being_read_at_the_stop_may_use_the_rest_of_the_grace() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let socket = discord_socket();
    let looked_up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = Arc::clone(&looked_up);
    let answered = discord_handler(socket.url.clone());
    let http = spawn_http_mock(move |path: &str, body: &str| {
        if path.starts_with("/api/v10/channels/") {
            seen.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(2_500));
        }
        answered(path, body)
    });
    let mut life = discord_boot(&store)
        .start(move |_| Box::new(discord(&http.base)))
        .await;
    let mut mention = discord_message(
        DISCORD_MESSAGE,
        "222222222222222223",
        Some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        "just before the stop",
    );
    mention["mentions"] = json!([{"id": DISCORD_BOT}]);
    socket.send(discord_dispatch(2, "MESSAGE_CREATE", mention));
    until("the channel is looked up", || {
        looked_up.load(Ordering::SeqCst)
    })
    .await;
    life.stopping().await;
    life.ended().await;
    assert_eq!(saved(&store), 1);
}

#[tokio::test]
async fn a_saved_message_shows_the_working_sign_until_it_is_stopped() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut socket = LiveSocket::slack();
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut boot = Boot::slack(&store).holding_the_first_turn();
    boot.transport["experience"] = json!("agent");
    boot.transport["indicators"] = json!({"mode": "native"});
    let mut life = boot
        .start(move |generation| {
            Box::new(
                slack_with(
                    &http.base,
                    SlackExperience::Agent,
                    LivenessConfig::default(),
                )
                .with_generation(generation),
            )
        })
        .await;
    socket.send(events_envelope(
        "first",
        direct_message(ALICE, "1700000000.000001", "a long question"),
    ));
    socket.acknowledged("first").await;
    life.model.wait_until_entered().await;
    life.stopping().await;
    let signs = |life: &Life| {
        life.driver
            .calls()
            .into_iter()
            .filter_map(|call| {
                if let dekopon_test_support::DriverCall::Status { target, status } = call
                    && target.contains("1700000000.000002")
                {
                    return Some(status);
                }
                None
            })
            .collect::<Vec<_>>()
    };
    let in_thread = |ts: &str, text: &str| {
        let mut event = direct_message(ALICE, ts, text);
        event["thread_ts"] = json!("1700000000.000002");
        event
    };
    socket.send(events_envelope("second", second_question()));
    socket.acknowledged("second").await;
    until("the working sign shows", || signs(&life) == ["working"]).await;
    socket.send(events_envelope(
        "stop",
        in_thread("1700000000.000003", "stop"),
    ));
    socket.acknowledged("stop").await;
    until("the working sign goes", || {
        signs(&life) == ["working", "idle"]
    })
    .await;
    assert_eq!(saved(&store), 0);
    life.model.release();
    life.ended().await;
}
