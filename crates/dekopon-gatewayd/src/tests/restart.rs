use super::*;
use crate::{
    follow::{FollowHome, FollowTable},
    gateway::CurrentGeneration,
    restart::{Intake, OnStop, Phase, Resume},
    store::DurableStore,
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
    model: Arc<InterruptibleModel>,
    driver: Arc<RecordingDriver>,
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
    collector: crate::collection::Collector,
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
            collector: crate::collection::Collector::new(&[], 4),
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
        let (follows, messages) = match &self.store {
            Some(store) => {
                let rows = store.restore(SystemTime::now()).expect("restores");
                (rows.follows, rows.messages)
            }
            None => (Vec::new(), Vec::new()),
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
        runner.follow = Some(table);
        runner.durable = self.store.clone();

        let intake = Intake::default();
        let (mut resume, mut restart) = Resume::new(intake.clone(), messages);
        let mut transport = RecoveringTransport::new(build(generation));
        let name = transport.name().to_owned();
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
        let collector = self.collector;
        let serving = tokio::spawn(async move {
            gateway
                .serve(
                    receiver,
                    async move { stopped.await.expect("the test stops the gateway") },
                    GRACE,
                    collector,
                )
                .await
        });
        Life {
            directory,
            model,
            driver,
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

#[tokio::test]
async fn a_line_waiting_in_a_followed_thread_is_answered_after_the_restart() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let followed = |store: &Arc<DurableStore>| {
        let mut boot = Boot::slack(store);
        boot.route["conversation"] = json!({"kind": ["channel"]});
        boot.route["memory"] = json!({"mode": "persistent"});
        boot
    };
    let key = crate::follow::follow_key(
        "scientist-slack",
        "reviewer",
        Some(TEAM),
        "c0123abc:1700000000.000001",
    );
    let line = channel_message(
        ALICE,
        "1700000000.000002",
        Some("1700000000.000001"),
        "a line nobody addressed",
    );
    Arc::new(FollowTable::restored(
        Some(Arc::clone(&store)),
        Vec::new(),
        SystemTime::now(),
    ))
    .stay_and_write(
        &key,
        FollowHome::Conversation(crate::store::ConversationKey::of(
            &"scientist-slack".parse().expect("transport"),
            &Conversation {
                kind: ConversationKind::Thread,
                container: Some(TEAM.to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1700000000.000001".to_owned()),
            },
        )),
        SystemTime::now(),
    )
    .expect("the thread is followed");

    let mut socket = LiveSocket::slack();
    let mut life = followed(&store).start(slack_life(&socket)).await;
    socket.send(events_envelope("line", line));
    socket.acknowledged("line").await;
    life.stopping().await;
    let model = Arc::clone(&life.model);
    life.ended().await;
    assert_eq!(model.requests(), 0);
    assert_eq!(saved(&store), 1);

    let socket = LiveSocket::slack();
    let next = followed(&store).start(slack_life(&socket)).await;
    for _ in 0..30 {
        // The restored line waits for more lines, as a new one does.
        tokio::time::sleep(Duration::from_millis(300)).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        if !next.driver.replies().is_empty() {
            break;
        }
    }
    assert_eq!(next.driver.replies(), ["answered"]);
    assert_eq!(asked_about(&next.model, "a line nobody addressed"), 1);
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
async fn an_album_still_being_collected_at_the_stop_is_saved() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let address = free_address();
    let mut boot = whatsapp_boot(&store, address);
    boot.transport["debounceMs"] = json!(5_000);
    boot.collector = crate::collection::Collector::new(
        &[serde_json::from_value(boot.transport.clone()).expect("typed transport")],
        4,
    );
    let mut life = boot.start(whatsapp_life(address)).await;
    listening(address).await;
    let mut body = json!({
        "object": "whatsapp_business_account",
        "entry": [{"id": "123", "changes": [{"field": "messages", "value": {
            "messaging_product": "whatsapp", "metadata": {"phone_number_id": "456"},
            "contacts": [{"wa_id": "16035550100"}], "messages": []
        }}]}]
    });
    body["entry"][0]["changes"][0]["value"]["messages"] = ["1", "2"]
        .map(|id| {
            json!({"id": format!("wamid.{id}"), "from": "16035550100", "type": "image",
                "image": {"id": format!("100{id}"), "mime_type": "image/png"}})
        })
        .to_vec()
        .into();
    let response = post_signed(
        &reqwest::Client::new(),
        format!("http://{address}/wa"),
        b"secret",
        serde_json::to_vec(&body).expect("body"),
        &[],
    )
    .await;
    assert!(response.status().is_success());
    life.stopping().await;
    let model = Arc::clone(&life.model);
    life.ended().await;
    assert_eq!(model.requests(), 0);
    assert_eq!(saved(&store), 2);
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

struct ScriptedTransport(VecDeque<TransportEvent>);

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
            match self.0.pop_front() {
                Some(event) => Ok(event),
                None => std::future::pending().await,
            }
        })
    }

    fn resume(&mut self, _resume: &mut Resume) -> OnStop {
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
        .start(|_| Box::new(ScriptedTransport(VecDeque::new())))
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

#[tokio::test]
async fn a_message_acknowledged_just_before_the_stop_is_saved() {
    let directory = temporary();
    let store = durable_store(directory.path());
    let mut acknowledged = message("acknowledged, not yet read");
    acknowledged.originals = Vec::from_iter(crate::restart::Original::of(
        &json!({"text": "acknowledged"}),
        &tracing::Span::none(),
    ));
    let mut life = Boot::slack(&store)
        .on(
            document(directory.path())["transports"][0].clone(),
            document(directory.path())["routes"][0].clone(),
        )
        .start(|_| {
            Box::new(ScriptedTransport(VecDeque::from([
                TransportEvent::Message(Box::new(acknowledged)),
            ])))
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
