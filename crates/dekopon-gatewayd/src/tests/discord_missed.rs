use axum::{
    body::Body,
    extract::{Request, State},
    response::Response,
};
use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
use dekopon_test_support::{BrokerFixture, CaptureLayer};
use tokio::sync::{Notify, oneshot};

use super::*;

const TRANSPORT: &str = "fixture-discord";
const DIRECT: &str = "200000000000000001";
const TAGGED: &str = "200000000000000002";
const FOLLOWED: &str = "200000000000000003";
const THREAD: &str = "200000000000000004";
const OTHER_USER: &str = "200000000000000005";
const MANAGED_ROLE: &str = "200000000000000006";
const ROLE_PAUSE: Duration = Duration::from_secs(60);

fn current_snowflake() -> u64 {
    snowflake_ago(Duration::ZERO)
}

fn snowflake_ago(age: Duration) -> u64 {
    let now = (SystemTime::now() - age)
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    (u64::try_from(now.as_millis()).unwrap() - 1_420_070_400_000) << 22
}

fn row(id: u64, channel: &str, text: &str, tagged: bool) -> Value {
    let text = if tagged {
        format!("<@{DISCORD_BOT}> {text}")
    } else {
        text.to_owned()
    };
    let mut row = discord_message(
        &id.to_string(),
        channel,
        (channel != DIRECT).then_some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        &text,
    );
    if tagged {
        row["mentions"] = json!([{"id": DISCORD_BOT}]);
    }
    row
}

fn snowflake(row: &Value) -> u64 {
    row["id"].as_str().unwrap().parse().unwrap()
}

fn role_row(id: u64, text: &str) -> Value {
    let mut row = row(id, TAGGED, &format!("<@&{MANAGED_ROLE}> {text}"), false);
    row["mention_roles"] = json!([MANAGED_ROLE]);
    row
}

#[derive(Default)]
struct Chats {
    rows: Vec<Value>,
    reads: Vec<(String, Option<u64>, tokio::time::Instant)>,
    refused: HashMap<String, u16>,
    posts: Vec<(String, Value)>,
    hold_post: Option<oneshot::Receiver<()>>,
    prompts: Vec<String>,
    messages: Vec<String>,
    scripted: VecDeque<AssistantTurn>,
    park_model: bool,
    held_history: Option<String>,
    role_failures: VecDeque<u16>,
    role_rate_limit_global: bool,
    role_reads: Vec<tokio::time::Instant>,
}

struct Discord {
    chats: Mutex<Chats>,
    changed: Notify,
    socket: String,
}

fn json_response(status: u16, body: Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn discord_http(State(discord): State<Arc<Discord>>, request: Request) -> Response {
    let url = reqwest::Url::parse(&format!("http://example.test{}", request.uri())).unwrap();
    let method = request.method().clone();
    let body = axum::body::to_bytes(request.into_body(), 8 * 1024 * 1024)
        .await
        .unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    if url.path() == "/v1/chat/completions" {
        let request: Value = serde_json::from_str(&body).unwrap();
        let messages = request["messages"].as_array().unwrap();
        let latest = messages
            .iter()
            .rposition(|message| matches!(message["role"].as_str(), Some("assistant" | "tool")))
            .map_or(0, |index| index + 1);
        let prompt = messages[latest..]
            .iter()
            .filter(|message| message["role"] == "user")
            .map(|message| message["content"].to_string())
            .collect::<Vec<_>>()
            .join("\n");
        let turn = {
            let mut chats = discord.chats.lock();
            chats.prompts.push(prompt);
            chats.messages.push(request["messages"].to_string());
            chats.prompts.len()
        };
        loop {
            let changed = discord.changed.notified();
            let parked = {
                let chats = discord.chats.lock();
                chats.park_model && chats.scripted.is_empty()
            };
            if !parked {
                break;
            }
            changed.await;
        }
        let reply = discord
            .chats
            .lock()
            .scripted
            .pop_front()
            .unwrap_or_else(|| answer(&format!("answer {turn}")));
        return json_response(
            200,
            json!({"choices":[{"message":reply, "finish_reason":"stop"}]}),
        );
    }
    if url.path() == format!("/api/v10/guilds/{DISCORD_GUILD}/roles") {
        let mut chats = discord.chats.lock();
        chats.role_reads.push(tokio::time::Instant::now());
        match chats.role_failures.pop_front() {
            Some(429) => {
                return json_response(
                    429,
                    json!({"retry_after": ROLE_PAUSE.as_secs_f64(), "global": chats.role_rate_limit_global}),
                );
            }
            Some(status) => return json_response(status, json!({"message":"roles unavailable"})),
            None => {}
        }
        return json_response(
            200,
            json!([{"id": MANAGED_ROLE, "tags": {"bot_id": DISCORD_BOT}}]),
        );
    }
    if let Some(channel) = url.path().strip_prefix("/api/v10/channels/") {
        if channel.ends_with("/typing") {
            return json_response(200, Value::Null);
        }
        if let Some(channel) = channel.strip_suffix("/messages") {
            if method == reqwest::Method::GET {
                while discord.chats.lock().held_history.as_deref() == Some(channel) {
                    discord.changed.notified().await;
                }
                let mut chats = discord.chats.lock();
                let query: HashMap<_, _> = url.query_pairs().collect();
                assert_eq!(query.get("limit").map(AsRef::as_ref), Some("100"));
                assert!(!query.contains_key("after"));
                let before = query
                    .get("before")
                    .map(|before| before.parse::<u64>().unwrap());
                chats
                    .reads
                    .push((channel.to_owned(), before, tokio::time::Instant::now()));
                if let Some(status) = chats.refused.get(channel).copied() {
                    if status == 429 {
                        chats.refused.remove(channel);
                        return json_response(429, json!({"retry_after": 1.5, "global": false}));
                    }
                    if status == 200 {
                        return json_response(200, json!([]));
                    }
                    return json_response(status, json!({"message":"history refused"}));
                }
                let mut rows = chats
                    .rows
                    .iter()
                    .filter(|row| {
                        row["channel_id"] == channel
                            && before.is_none_or(|before| snowflake(row) < before)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                rows.sort_by_key(|row| std::cmp::Reverse(snowflake(row)));
                rows.truncate(100);
                for row in &mut rows {
                    row.as_object_mut().unwrap().remove("guild_id");
                }
                return json_response(200, json!(rows));
            }
            let post: Value = serde_json::from_str(&body).unwrap();
            let hold = {
                let mut chats = discord.chats.lock();
                chats.posts.push((channel.to_owned(), post));
                chats.hold_post.take()
            };
            if let Some(hold) = hold {
                hold.await.unwrap();
            }
            return json_response(
                200,
                json!({"channel_id": channel, "id": current_snowflake().to_string()}),
            );
        }
        if channel == THREAD {
            return json_response(
                200,
                json!({"id":channel, "type":11, "parent_id": FOLLOWED, "guild_id":DISCORD_GUILD}),
            );
        }
    }
    json_response(
        200,
        discord_handler(discord.socket.clone())(url.path(), &body),
    )
}

type RunTask = tokio::task::JoinHandle<Result<(), crate::GatewaydError>>;

struct Running {
    store: std::sync::Weak<crate::store::DurableStore>,
    stop: oneshot::Sender<()>,
    task: RunTask,
}

impl Running {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(8), self.task)
            .await
            .expect("gateway stops")
            .unwrap()
            .unwrap();
    }
}

struct World {
    directory: tempfile::TempDir,
    config: Value,
    socket: DiscordSocketMock,
    discord: Arc<Discord>,
    logs: CaptureLayer,
    _guard: tracing::subscriber::DefaultGuard,
    _broker: BrokerFixture,
    next_id: u64,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for World {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl World {
    async fn new(connections: Vec<Vec<Value>>) -> Self {
        let (logs, guard) = capture_spans();
        let directory = catalog_root();
        let socket = spawn_discord_connections_mock(connections, None, 60_000, true);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let discord = Arc::new(Discord {
            chats: Mutex::default(),
            changed: Notify::new(),
            socket: socket.url.clone(),
        });
        let router = axum::Router::new()
            .fallback(discord_http)
            .with_state(Arc::clone(&discord));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let broker = BrokerFixture::scripted(directory.path(), |request, _| {
            let response = match &request.request {
                BrokerRequest::ObserveGeneration => ResponseEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    response: BrokerResponse::Generation(broker_generation(
                        GenerationOutcome::Active,
                    )),
                },
                BrokerRequest::Capabilities { .. } => ResponseEnvelope::chat_capabilities(
                    vec![
                        capability("cli-probe.upper"),
                        capability(crate::wake::DELIVER_WAKE_CAPABILITY),
                    ],
                    Vec::new(),
                    BTreeMap::new(),
                    Some("alice".parse().unwrap()),
                ),
                BrokerRequest::Invoke { invocation, .. }
                    if invocation.capability.as_str() == crate::wake::DELIVER_WAKE_CAPABILITY =>
                {
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![])
                }
                BrokerRequest::Run { .. }
                | BrokerRequest::Invoke { .. }
                | BrokerRequest::CarryWorkspace { .. }
                | BrokerRequest::SpoolOutput { .. }
                | BrokerRequest::UpcallResult { .. }
                | BrokerRequest::ResolveWriter { .. }
                | BrokerRequest::SignAwsPost { .. }
                | BrokerRequest::WouldPass { .. }
                | BrokerRequest::ManageSpools { .. } => ResponseEnvelope::error(
                    dekopon_broker_protocol::ERROR_STORAGE_ABSENT,
                    "no workspace is stored",
                ),
            };
            Some((response, Vec::new()))
        });
        let mut config = document(directory.path());
        config["broker"]["serverUid"] = json!(crate::current_uid());
        config["transports"] = json!([{"name":TRANSPORT, "kind":"discordGateway",
            "botTokenEnv":"CARGO_PKG_VERSION", "endpoint":base, "messageContent": true}]);
        config["models"]["local-qwen"]["endpoint"] = json!(format!("{base}/v1"));
        config["models"]["local-qwen"]["stream"] = json!(false);
        config["routes"][0] = json!({"transport":TRANSPORT, "conversation":{"kind":"any"},
            "agent":"reviewer", "steering":"queue",
            "memory":{"mode":"persistent","summaries":"off"}});
        config["sessions"] = json!({
            "memory":{"path":directory.path().join("journal")},
            "assets":{"path":directory.path().join("assets")},
            "durable":{"path":directory.path().join("state").join("state.sqlite")}
        });
        config["shutdownGraceMs"] = json!(250);
        Self {
            directory,
            config,
            socket,
            discord,
            logs,
            _guard: guard,
            _broker: broker,
            next_id: current_snowflake(),
            server,
        }
    }

    fn follow(&self, channel: &str) {
        let path = self.config["sessions"]["durable"]["path"].as_str().unwrap();
        let store = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
            path: path.into(),
            sync: crate::store::SyncMode::Normal,
        })
        .unwrap()
        .store;
        let table = Arc::new(crate::follow::FollowTable::restored(
            Some(store),
            Vec::new(),
            SystemTime::now(),
        ));
        let key = if channel == THREAD {
            format!("{FOLLOWED}:{THREAD}")
        } else {
            channel.to_owned()
        };
        let key = crate::follow::follow_key(TRANSPORT, "reviewer", Some(DISCORD_GUILD), &key);
        table
            .stay_and_write(&key, crate::follow::FollowHome::Retained, SystemTime::now())
            .unwrap();
    }

    async fn handshake(&mut self) -> Value {
        self.socket_payload(|frame| matches!(frame["op"].as_u64(), Some(2 | 6)))
            .await
    }

    async fn socket_payload(&mut self, accepts: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let frame = self.socket.sent.recv().await.unwrap();
                if accepts(&frame) {
                    return frame;
                }
            }
        })
        .await
        .expect("Discord gets a matching gateway frame")
    }

    async fn start(&mut self) -> Running {
        let path = write_config(self.directory.path(), &self.config);
        let (stop, stopped) = oneshot::channel();
        let store = Arc::default();
        let mut task = tokio::spawn(GATEWAY_STORE.scope(Arc::clone(&store), async move {
            crate::run(
                &path,
                futures_util::stream::once(async { stopped.await.unwrap() }),
                Duration::ZERO,
                32,
            )
            .await
        }));
        let opened = tokio::select! {
            result = &mut task => panic!("gateway stopped before Identify: {result:?}\n{}", self.logs.events_text()),
            opened = self.handshake() => opened,
        };
        assert_eq!(opened["op"], 2);
        Running {
            stop,
            task,
            store: store.get().cloned().unwrap_or_default(),
        }
    }

    fn post(&mut self, channel: &str, text: &str, tagged: bool) -> Value {
        self.next_id = current_snowflake().max(self.next_id + 1);
        let row = row(self.next_id, channel, text, tagged);
        self.store(&row);
        row
    }

    fn store(&self, row: &Value) {
        self.discord.chats.lock().rows.push(row.clone());
    }

    fn push(&self, frame: Value) {
        self.socket.push.send(frame).unwrap();
    }

    fn deliver(&self, row: &Value) {
        self.push(discord_dispatch(
            snowflake(row),
            "MESSAGE_CREATE",
            row.clone(),
        ));
    }

    async fn until(&self, description: &str, check: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !check() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {description}\n{}", self.logs.events_text()));
    }

    fn answer_count(&self) -> usize {
        self.discord
            .chats
            .lock()
            .posts
            .iter()
            .filter(|(_, post)| {
                post["content"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("answer "))
            })
            .count()
    }

    async fn answers(&self, count: usize) {
        self.until("Discord answers", || self.answer_count() >= count)
            .await;
    }

    async fn seed(&mut self, channel: &str) {
        let before = self.answer_count();
        let row = self.post(channel, "seed request", true);
        self.deliver(&row);
        self.answers(before + 1).await;
    }

    fn prompts(&self) -> Vec<String> {
        self.discord.chats.lock().prompts.clone()
    }
}

async fn elapse_role_pause(elapsed: Duration) {
    tokio::time::pause();
    tokio::time::advance(elapsed).await;
    tokio::time::resume();
}

impl World {
    async fn stop_with_last_user(&mut self) -> (RunTask, Arc<crate::store::DurableStore>) {
        let first = self.start().await;
        self.seed(DIRECT).await;
        let store = first.store.upgrade().unwrap();
        first.stop.send(()).unwrap();
        self.until("only the last user remains", || {
            Arc::strong_count(&store) == 1
        })
        .await;
        assert!(!first.task.is_finished());
        (first.task, store)
    }
}

#[tokio::test]
async fn discord_shutdown_waits_for_the_last_store_user_before_the_next_identify() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let (first, store) = world.stop_with_last_user().await;
    store.write_meta("last", || Some(42)).unwrap();
    let released = Arc::downgrade(&store);
    drop(store);
    first.await.unwrap().unwrap();
    assert!(released.upgrade().is_none());
    world.post(DIRECT, "while stopped", false);
    let next = world.start().await;
    assert_eq!(
        next.store
            .upgrade()
            .unwrap()
            .read_meta::<u32>("last")
            .unwrap(),
        Some(42)
    );
    world.answers(2).await;
    assert!(world.prompts()[1].contains("while stopped"));
    next.stop().await;
}

#[tokio::test]
async fn discord_shutdown_reports_a_store_user_still_alive_after_the_checkpoint() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let (first, store) = world.stop_with_last_user().await;
    let result = tokio::time::timeout(Duration::from_secs(3), first)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        result,
        Err(crate::GatewaydError::Store(
            crate::StoreError::ShutdownTimeout
        ))
    ));
    assert!(matches!(
        crate::store::DurableStore::acquire(&crate::store::DurableSettings {
            path: world.directory.path().join("state/state.sqlite"),
            sync: crate::SyncMode::Normal,
        }),
        Err(crate::StoreError::Owned { .. })
    ));
    drop(store);
    world.start().await.stop().await;
}

#[tokio::test]
async fn discord_shutdown_reports_the_last_writers_failure() {
    let mut world = World::new(vec![vec![]]).await;
    let (first, store) = world.stop_with_last_user().await;
    store
        .hold_for_test()
        .execute_batch("PRAGMA query_only = ON")
        .unwrap();
    store.write_meta("last", || Some(42)).unwrap_err();
    assert!(matches!(
        first.await.unwrap(),
        Err(crate::GatewaydError::Store(crate::StoreError::Sqlite {
            code: Some(rusqlite::ffi::SQLITE_READONLY),
            ..
        }))
    ));
}

#[tokio::test]
async fn discord_shutdown_preserves_the_second_drivers_marks_after_a_checkpoint_timeout() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let mut slack = spawn_socket_mock(vec![]);
    let http = spawn_http_mock(slack_handler(vec![
        slack.url,
        spawn_socket_mock(vec![]).url,
    ]));
    world.config["transports"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "name": "first", "kind": "slackSocketMode", "endpoint": http.base,
            "appTokenEnv": "CARGO_PKG_NAME", "botTokenEnv": "CARGO_PKG_VERSION"
        }));
    world.config["routes"].as_array_mut().unwrap().push(json!({
        "transport": "first", "conversation": {"kind": "any"}, "agent": "reviewer"
    }));
    let first = world.start().await;
    let store = first.store.upgrade().unwrap();
    world
        .until("Slack connected", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.transport.connected"),
                        ("transport", "first"),
                    ],
                )
                .is_empty()
        })
        .await;
    let (respond, held_post) = oneshot::channel();
    world.discord.chats.lock().hold_post = Some(held_post);
    let request = world.post(DIRECT, "", false);
    world.deliver(&request);
    let stamp = format!("{:020}", snowflake(&request));
    world
        .until("refusal in flight with a pending mark", || {
            let saved = store.read_meta::<Value>(MARKS).unwrap().unwrap();
            !world.discord.chats.lock().posts.is_empty()
                && saved["chats"][DIRECT]["discord_waiting"]["newest"] == stamp
        })
        .await;
    let (locked, ready) = oneshot::channel();
    let (release, held) = oneshot::channel::<()>();
    let writing = Arc::clone(&store);
    let writer = dekopon_concurrency::offload(move || {
        writing.write_meta("last", || {
            locked.send(()).unwrap();
            held.blocking_recv().unwrap();
            Some(42)
        })
    });
    ready.await.unwrap();
    first.stop.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), slack.acks.recv())
            .await
            .unwrap(),
        None
    );
    respond.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), first.task).await;
    release.send(()).unwrap();
    writer.await.unwrap().unwrap();
    assert!(matches!(
        result.unwrap().unwrap(),
        Err(crate::GatewaydError::Store(
            crate::StoreError::ShutdownTimeout
        ))
    ));
    world
        .until("final checkpoints complete", || {
            Arc::strong_count(&store) == 1
        })
        .await;
    let saved = store.read_meta::<Value>(MARKS).unwrap().unwrap();
    drop(store);
    world.post(DIRECT, "while stopped", false);
    let next = world.start().await;
    world.answers(1).await;
    next.stop().await;
    assert_eq!(world.discord.chats.lock().posts.len(), 2);
    assert_eq!(saved["chats"][DIRECT]["threads"][""], stamp);
}

#[tokio::test]
async fn discord_recovers_a_dm_a_tag_and_followed_channel_and_thread_after_restart() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    world.follow(FOLLOWED);
    world.follow(THREAD);
    let first = world.start().await;
    for channel in [DIRECT, TAGGED, FOLLOWED, THREAD] {
        world.seed(channel).await;
    }
    assert!(world.discord.chats.lock().reads.is_empty());
    first.stop().await;
    let missed = [
        (DIRECT, "missed direct question", false),
        (TAGGED, "missed tagged question", true),
        (FOLLOWED, "missed followed channel", false),
        (THREAD, "missed followed thread", false),
    ];
    for (channel, text, tagged) in missed {
        world.post(channel, text, tagged);
    }
    let second = world.start().await;
    world.answers(8).await;
    second.stop().await;
    let prompts = world.prompts();
    let chats = world.discord.chats.lock();
    assert_eq!(chats.posts.len(), 8);
    let mut answered = BTreeSet::new();
    for (channel, post) in &chats.posts[4..] {
        assert!(
            answered.insert(channel.as_str()),
            "duplicate answer in {channel}"
        );
        let number = post["content"]
            .as_str()
            .unwrap()
            .strip_prefix("answer ")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let prompt = &prompts[number - 1];
        let (_, text, _) = missed.iter().find(|(id, _, _)| id == channel).unwrap();
        assert!(prompt.contains(text), "{prompt}");
        assert!(prompt.contains("Discord couldn't reach me"), "{prompt}");
        assert!(prompt.contains(" UTC"), "{prompt}");
    }
    assert_eq!(answered, BTreeSet::from([DIRECT, TAGGED, FOLLOWED, THREAD]));
    assert_eq!(
        chats
            .reads
            .iter()
            .map(|(channel, _, _)| channel.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([DIRECT, TAGGED, FOLLOWED, THREAD])
    );
}

const MARKS: &str = "discord-marks/fixture-discord";
const GOES_ON: &str = "A restart cut this off. I'll pick it up again in a minute.";

impl World {
    fn marks(&self) -> Value {
        durable_store(self.directory.path())
            .read_meta(MARKS)
            .unwrap()
            .unwrap()
    }

    fn restore_marks(&self, marks: Value) {
        durable_store(self.directory.path())
            .write_meta(MARKS, || Some(marks))
            .unwrap();
    }

    fn shown(&self, index: usize) -> String {
        self.discord.chats.lock().messages[index].clone()
    }

    async fn blocked_script(&self) {
        self.until("second script starts", || {
            running_rows(&self.directory.path().join("state"))
                .values()
                .any(|lines| lines.contains("sleep 60"))
        })
        .await;
    }

    async fn occupy_slot(&mut self) {
        let before = self.prompts().len();
        self.discord.chats.lock().park_model = true;
        let blocker = self.post(DIRECT, "hold the only turn slot", false);
        self.deliver(&blocker);
        self.until("the only slot is occupied", || {
            self.prompts().len() == before + 1
        })
        .await;
    }

    async fn admitted(&self, outcome: &str, count: usize) {
        self.until(outcome, || {
            self.logs
                .events_where(
                    "dekopon_gatewayd::audit",
                    &[("audit.event", "gateway.admission"), ("outcome", outcome)],
                )
                .len()
                == count
        })
        .await;
    }
}

#[derive(Clone, Copy)]
enum OtherTurn {
    PendingReminder,
    NewReminder,
    Job,
}

impl World {
    async fn interrupt_request(&mut self, channel: &str) -> String {
        dekopon_test_support::supply_worker();
        let first = self.start().await;
        {
            let mut chats = self.discord.chats.lock();
            chats
                .scripted
                .push_back(script_call("echo published-$((40+2))"));
            chats.park_model = true;
        }
        let request = self.post(channel, "publish the release notes", channel != DIRECT);
        self.deliver(&request);
        self.until("completed command at model", || self.prompts().len() == 2)
            .await;
        assert!(self.shown(1).contains("published-42"));
        first.stop().await;
        self.discord.chats.lock().park_model = false;
        self.discord.changed.notify_waiters();
        running_rows(&self.directory.path().join("state"))
            .into_keys()
            .next()
            .unwrap()
    }

    fn owe_turns(&self, file: &str, other: OtherTurn) {
        use crate::wake::{Anchor, WakeStore, store::Schedule};

        let lines = &running_rows(&self.directory.path().join("state"))[file];
        let opening: Value = serde_json::from_str(lines.lines().next().unwrap()).unwrap();
        let row: crate::store::AnchorRow =
            serde_json::from_value(opening["turn"]["anchor"].clone()).unwrap();
        let anchor = Anchor::restored(row.clone()).unwrap();
        let durable = durable_store(self.directory.path());
        let now = SystemTime::now();
        let (store, _) =
            WakeStore::restored(Some(&durable), vec![], None, vec![], Default::default());
        let once = |anchor, text: &str| {
            store
                .register(
                    anchor,
                    text.to_owned(),
                    now,
                    Schedule::Once {
                        after: Duration::from_secs(1),
                    },
                )
                .unwrap();
        };
        match other {
            OtherTurn::PendingReminder => {
                once(anchor, "water the basil");
                let pending = store.take_due(now + Duration::from_secs(2)).unwrap();
                assert_eq!(pending.fired.len(), 1);
            }
            OtherTurn::NewReminder => once(anchor, "water the basil"),
            OtherTurn::Job => {
                let job = durable_store::job(&anchor, 7, crate::store::millis(now));
                durable
                    .commit(vec![(anchor.key(), crate::store::Change::JobStarted(job))])
                    .unwrap();
            }
        }
        let mut elsewhere = row;
        elsewhere.conversation = Conversation {
            kind: ConversationKind::Channel,
            container: Some(DISCORD_GUILD.to_owned()),
            id: FOLLOWED.to_owned(),
            thread: None,
        };
        elsewhere.reply = ReplyTarget::Discord {
            channel_id: FOLLOWED.to_owned(),
            reply_to: None,
        };
        once(Anchor::restored(elsewhere).unwrap(), "check the other room");
    }
}

async fn discord_recovery(channel: &str, other: OtherTurn) {
    let mut world = World::new(vec![vec![]; 3]).await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let path = world.interrupt_request(channel).await;
    let partial = "The notes are published";
    let (instruction, notice) = match other {
        OtherTurn::PendingReminder => {
            durable_store(world.directory.path())
                .running(path.clone())
                .append(&json!({"cut":{"part":partial}}));
            ("finish the answer above", "water the basil")
        }
        OtherTurn::NewReminder => ("go on with the request above", "water the basil"),
        OtherTurn::Job => ("go on with the request above", "sleep 600"),
    };
    world.owe_turns(&path, other);
    world.discord.chats.lock().held_history = Some(channel.to_owned());
    let mut recovering = world.start().await;
    world.admitted("queued", 1).await;
    world
        .until("the other channel releases the only turn slot", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd::audit",
                    &[("audit.event", "reply.delivered"), ("outcome", "answered")],
                )
                .is_empty()
        })
        .await;
    {
        let chats = world.discord.chats.lock();
        assert_eq!(chats.prompts.len(), 3, "{:?}", chats.prompts);
        assert!(chats.prompts[2].contains("check the other room"));
        assert!(chats.posts.iter().any(|(target, post)| target == FOLLOWED
            && post["content"].as_str().unwrap().starts_with("answer 3")));
    }
    if let OtherTurn::Job = other {
        recovering.stop().await;
        recovering = world.start().await;
        world.admitted("queued", 2).await;
    }
    world.discord.chats.lock().held_history = None;
    world.discord.changed.notify_waiters();
    world.answers(3).await;
    recovering.stop().await;

    let prompts = world.prompts();
    assert_eq!(prompts.len(), 5, "{prompts:?}");
    assert!(prompts[3].contains(instruction), "{prompts:?}");
    assert!(prompts[4].contains(notice), "{prompts:?}");
    let shown = world.shown(3);
    let mut rest = shown.as_str();
    for words in [
        "publish the release notes",
        "published-42",
        "and cut it here",
        instruction,
    ] {
        assert_eq!(shown.matches(words).count(), 1, "{shown}");
        rest = rest.split_once(words).unwrap().1;
    }
    if let OtherTurn::PendingReminder = other {
        assert!(
            shown
                .split_once("and cut it here")
                .unwrap()
                .0
                .contains(partial),
            "{shown}"
        );
    }
    assert!(!shown.contains(notice), "{shown}");
    let chats = world.discord.chats.lock();
    let answers = chats
        .posts
        .iter()
        .filter(|(target, _)| target == channel)
        .filter_map(|(_, post)| post["content"].as_str()?.lines().next())
        .filter(|text| text.starts_with("answer "))
        .collect::<Vec<_>>();
    assert_eq!(answers, ["answer 4", "answer 5"]);
    let restored = durable_store(world.directory.path())
        .restore(SystemTime::now())
        .unwrap();
    assert!(restored.wakes.is_empty());
    assert!(restored.interrupted_jobs.is_empty());
}

#[tokio::test]
async fn discord_finishes_the_cut_answer_before_a_pending_reminder() {
    discord_recovery(TAGGED, OtherTurn::PendingReminder).await;
}

#[tokio::test]
async fn discord_resumes_before_a_reminder_due_during_history() {
    discord_recovery(THREAD, OtherTurn::NewReminder).await;
}

#[tokio::test]
async fn discord_resumes_before_a_separate_job_report() {
    discord_recovery(DIRECT, OtherTurn::Job).await;
}

#[tokio::test]
async fn discord_continues_a_cut_script_once_with_its_completed_result() {
    use std::os::unix::process::ExitStatusExt as _;

    dekopon_test_support::supply_worker();
    for (channel, kill) in [
        (DIRECT, true),
        (THREAD, false),
        (DIRECT, false),
        (THREAD, true),
    ] {
        let mut world = World::new(vec![vec![], vec![], vec![]]).await;
        let seed = world.start().await;
        world.seed(channel).await;
        seed.stop().await;
        let before = world.marks();
        world.discord.chats.lock().scripted.extend([
            script_call("echo published-$((40+2))"),
            script_call("echo pending-$((40+3)); sleep 60; echo never-$((40+4))"),
        ]);
        let work = async |world: &mut World| {
            let request = world.post(channel, "publish the release notes", channel == THREAD);
            world.deliver(&request);
            world.blocked_script().await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            format!("{:020}", snowflake(&request))
        };
        let taken = if kill {
            let child = GatewayChild::start(write_config(world.directory.path(), &world.config));
            assert_eq!(world.handshake().await["op"], 2);
            let taken = work(&mut world).await;
            assert_eq!(child.terminate().unwrap().signal(), Some(9));
            taken
        } else {
            world.config["shutdownGraceMs"] = json!(3000);
            let first = world.start().await;
            let taken = work(&mut world).await;
            first.stop().await;
            taken
        };
        assert_eq!(world.marks()["chats"][channel]["threads"][""], taken);
        let files = running_rows(&world.directory.path().join("state"));
        assert_eq!(files.len(), 1);
        let lines: Vec<Value> = files
            .values()
            .next()
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let told: Vec<_> = lines.iter().filter_map(|line| line.get("told")).collect();
        if kill {
            assert!(told.is_empty());
        } else {
            assert_eq!(told, [&json!(crate::session::PickUp::ByItself)]);
        }
        world.restore_marks(before);
        world.logs.clear();
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        assert_eq!(world.marks()["chats"][channel]["threads"][""], taken);
        assert_eq!(world.prompts().len(), 4);
        let shown = world.shown(3);
        for words in [
            "publish the release notes",
            "published-42",
            "sleep 60",
            "and cut it here",
            "go on with the request above",
            "Check what the cut script did",
        ] {
            assert_eq!(shown.matches(words).count(), 1, "{words} in {shown}");
        }
        assert!(
            shown.contains("Any of its commands may have taken effect")
                || (!kill && shown.contains("pending-43")),
            "{shown}"
        );
        assert!(!shown.contains("never-44"));
        assert!(
            world
                .logs
                .events_where(
                    "dekopon_agent::audit",
                    &[("audit.event", "agent.tool.script")]
                )
                .is_empty()
        );
        let chats = world.discord.chats.lock();
        assert_eq!(chats.posts.len(), 3);
        for ((target, post), content) in chats.posts[1..].iter().zip([GOES_ON, "answer 4"]) {
            assert_eq!(target, channel);
            assert_eq!(
                post["content"].as_str().unwrap().lines().next(),
                Some(content)
            );
        }
    }
}

async fn cut_joined_request(world: &mut World) -> (Value, Value) {
    dekopon_test_support::supply_worker();
    let seed = world.start().await;
    world.seed(THREAD).await;
    seed.stop().await;
    let before = world.marks();
    world.config["routes"][0]["steering"] = json!("boundary");
    let first = world.start().await;
    world.discord.chats.lock().park_model = true;
    world.next_id += 1;
    let lead = world.post(THREAD, "draft the notice", true);
    world.deliver(&lead);
    world
        .until("opener at model", || world.prompts().len() == 2)
        .await;
    world.next_id += 2;
    let joined = world.post(THREAD, "include the schedule", true);
    world.deliver(&joined);
    world.admitted("steered", 1).await;
    world
        .discord
        .chats
        .lock()
        .scripted
        .extend([script_call("echo ready"), script_call("sleep 60")]);
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    world.blocked_script().await;
    assert!(world.shown(2).contains("include the schedule"));
    world.next_id += 1;
    let waiter = world.post(THREAD, "a separate question", true);
    world.deliver(&waiter);
    world.admitted("steered", 2).await;
    first.stop().await;
    assert_eq!(
        world.marks()["chats"][THREAD]["threads"][""],
        format!("{:020}", snowflake(&joined))
    );
    world.restore_marks(before);
    world.store(&row(snowflake(&lead) - 1, THREAD, "stop", false));
    (joined, waiter)
}

#[tokio::test]
async fn discord_skips_both_taken_lines_at_a_stale_mark_and_answers_the_waiter() {
    let mut world = World::new(vec![vec![], vec![], vec![]]).await;
    let (joined, waiter) = cut_joined_request(&mut world).await;
    let mut other_stop = row(snowflake(&joined) + 1, THREAD, "stop", false);
    other_stop["author"]["id"] = json!(OTHER_USER);
    world.store(&other_stop);
    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 4, "{prompts:?}");
    let resumed = world.shown(3);
    for text in [
        "draft the notice",
        "include the schedule",
        "go on with the request above",
    ] {
        assert_eq!(resumed.matches(text).count(), 1, "{resumed}");
    }
    assert_eq!(resumed.matches("a separate question").count(), 1);
    assert!(resumed.contains("Discord couldn't reach me"));
    assert_eq!(
        world.marks()["chats"][THREAD]["threads"][""],
        format!("{:020}", snowflake(&waiter))
    );
}

#[tokio::test]
async fn discord_keeps_taken_lines_across_a_second_cut_during_delayed_history() {
    let mut world = World::new(vec![vec![]; 5]).await;
    let (joined, waiter) = cut_joined_request(&mut world).await;
    world.store(&row(snowflake(&joined) - 1, THREAD, "older waiter", true));
    world.config["routes"][0]["steering"] = json!("queue");
    {
        let mut chats = world.discord.chats.lock();
        chats.reads.clear();
        chats.refused.insert(THREAD.to_owned(), 429);
        chats.park_model = true;
    }
    let delayed = GatewayChild::start(write_config(world.directory.path(), &world.config));
    world.handshake().await;
    world
        .until("delayed history", || {
            !world.discord.chats.lock().reads.is_empty()
        })
        .await;
    delayed.terminate().unwrap();
    let taken = world.marks()["discord_taken"].as_array().unwrap().clone();
    assert_eq!(taken.len(), 2);
    assert_eq!(taken[1]["ts"], format!("{:020}", snowflake(&joined)));
    assert_eq!(world.prompts().len(), 3);

    let resumed = GatewayChild::start(write_config(world.directory.path(), &world.config));
    world.handshake().await;
    world
        .until("continuation at model", || world.prompts().len() == 4)
        .await;
    resumed.terminate().unwrap();
    assert!(world.prompts()[3].contains("go on with the request above"));
    assert!(!world.prompts()[3].contains("a separate question"));
    assert_eq!(world.marks()["discord_taken"], json!([taken[1]]));

    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    let last = world.start().await;
    world.answers(3).await;
    last.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 6, "{prompts:?}");
    assert!(prompts[4].contains("older waiter"));
    assert!(prompts[5].contains("a separate question"));
    assert!(prompts[5].contains("Discord couldn't reach me"));
    assert!(world.marks().get("discord_taken").is_none());
    assert_eq!(
        world.marks()["chats"][THREAD]["threads"][""],
        format!("{:020}", snowflake(&waiter))
    );
}

#[tokio::test]
async fn discord_keeps_a_continuation_when_shutdown_interrupts_history() {
    let mut world = World::new(vec![vec![]; 3]).await;
    let first = world.start().await;
    world.discord.chats.lock().park_model = true;
    let request = world.post(DIRECT, "waiting for history", false);
    world.deliver(&request);
    world
        .until("running request", || world.prompts().len() == 1)
        .await;
    first.stop().await;
    world
        .discord
        .chats
        .lock()
        .refused
        .insert(DIRECT.to_owned(), 429);
    let second = world.start().await;
    world.admitted("queued", 1).await;
    second.stop().await;
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    let last = world.start().await;
    world.answers(1).await;
    last.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2, "{prompts:?}");
    assert!(prompts[1].contains("go on with the request above"));
    assert!(world.shown(1).contains("waiting for history"));
}

#[tokio::test]
async fn discord_applies_a_missed_stop_before_continuing_after_delayed_history() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.discord.chats.lock().park_model = true;
    let request = world.post(DIRECT, "withdraw this request", false);
    world.deliver(&request);
    world
        .until("running request", || world.prompts().len() == 1)
        .await;
    first.stop().await;
    world.restore_marks(json!({"chats": {}}));
    world.post(DIRECT, "stop", false);
    world.post(DIRECT, "new request after stop", false);
    {
        let mut chats = world.discord.chats.lock();
        chats.park_model = false;
        chats.refused.insert(DIRECT.to_owned(), 429);
    }
    world.discord.changed.notify_waiters();
    let second = world.start().await;
    world
        .until("retried history", || {
            world.discord.chats.lock().reads.len() >= 2
        })
        .await;
    world.answers(1).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2, "{prompts:?}");
    assert!(prompts[1].contains("new request after stop"));
    assert!(!prompts[1].contains("go on with the request above"));
    assert_eq!(world.answer_count(), 1);
}

#[tokio::test]
async fn discord_leaves_a_request_waiting_at_shutdown_for_the_next_gateway() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.discord.chats.lock().park_model = true;
    let cut = world.post(TAGGED, "already running", true);
    world.deliver(&cut);
    world
        .until("running model request", || world.prompts().len() == 1)
        .await;
    let waiting = world.post(TAGGED, "waiting for the next gateway", true);
    world.deliver(&waiting);
    world.admitted("queued", 1).await;
    first.stop().await;
    assert!(
        world
            .discord
            .chats
            .lock()
            .posts
            .iter()
            .all(|(_, post)| post["content"] != "Stopped.")
    );
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 3);
    assert!(prompts[1].contains("go on with the request above"));
    assert!(!prompts[1].contains("waiting for the next gateway"));
    assert!(prompts[2].contains("waiting for the next gateway"));
    assert!(prompts[2].contains("Discord couldn't reach me"));
}

#[tokio::test]
async fn discord_resume_replay_and_history_answer_one_time() {
    let id = current_snowflake();
    let seed = row(id, DIRECT, "seed direct message", false);
    let missed = row(id + 1, DIRECT, "overlap between replay and history", false);
    let mut world = World::new(vec![
        vec![],
        vec![discord_dispatch(id + 1, "MESSAGE_CREATE", missed.clone())],
    ])
    .await;
    world.config["sessions"]
        .as_object_mut()
        .unwrap()
        .remove("durable");
    let gateway = world.start().await;
    world.discord.chats.lock().rows.push(seed.clone());
    world.deliver(&seed);
    world.answers(1).await;
    world.discord.chats.lock().rows.push(missed);
    world.push(json!({"op":7,"d":null}));
    let resume = world.handshake().await;
    assert_eq!(resume["op"], 6);
    assert_eq!(resume["d"]["seq"], id);
    world.answers(2).await;
    let live = world.post(DIRECT, "after the overlap", false);
    world.deliver(&live);
    world.answers(3).await;
    gateway.stop().await;
    assert_eq!(world.discord.chats.lock().reads.len(), 1);
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 3);
    assert!(prompts[1].contains("overlap between replay and history"));
    assert!(prompts[1].contains("Discord couldn't reach me"));
    assert!(prompts[2].contains("after the overlap"));
}

#[tokio::test]
async fn discord_recovers_more_tags_than_lookup_slots_behind_a_page_of_chatter() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.seed(TAGGED).await;
    first.stop().await;
    let tags = (0..40)
        .map(|id| world.post(TAGGED, &format!("missed-tag-{id:02}"), true))
        .collect::<Vec<_>>();
    let chatter = (0..150)
        .map(|_| world.post(TAGGED, "unfollowed chatter", false))
        .collect::<Vec<_>>();
    let second = world.start().await;
    world.answers(41).await;
    second.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.posts.len(), 41);
    assert_eq!(chats.prompts.len(), 41);
    for (prompt, tag) in chats.prompts[1..].iter().zip(tags) {
        let text = tag["content"].as_str().unwrap().split_once(' ').unwrap().1;
        assert!(prompt.contains(text), "{prompt}");
        assert!(prompt.contains("Discord couldn't reach me"), "{prompt}");
        assert!(!prompt.contains("unfollowed chatter"), "{prompt}");
    }
    assert_eq!(chats.reads.len(), 2);
    assert_eq!(chats.reads[0].1, None);
    assert_eq!(chats.reads[1].1, Some(snowflake(&chatter[50])));
}

#[tokio::test]
async fn discord_refused_history_logs_the_channel_and_releases_live_messages() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    for channel in [DIRECT, TAGGED, FOLLOWED] {
        world.seed(channel).await;
    }
    first.stop().await;
    world.discord.chats.lock().refused.extend([
        (DIRECT.to_owned(), 403),
        (TAGGED.to_owned(), 500),
        (FOLLOWED.to_owned(), 200),
    ]);
    let second = world.start().await;
    for (channel, status) in [(DIRECT, "403"), (TAGGED, "500")] {
        world
            .until("first history attempt", || {
                world
                    .discord
                    .chats
                    .lock()
                    .reads
                    .iter()
                    .any(|(id, _, _)| id == channel)
            })
            .await;
        let line = world.post(channel, &format!("live after {status}"), true);
        world.deliver(&line);
        world
            .until("history refusal is logged", || {
                world
                    .logs
                    .events_where(
                        "dekopon_gatewayd",
                        &[
                            ("message", "gateway.discord.catchup.read.failed"),
                            ("channel", channel),
                        ],
                    )
                    .iter()
                    .any(|record| {
                        record
                            .field("error")
                            .is_some_and(|error| error.contains(status))
                    })
            })
            .await;
    }
    let line = world.post(FOLLOWED, "live with empty history", true);
    world.deliver(&line);
    world.answers(6).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 6);
    assert!(
        prompts[3..]
            .iter()
            .any(|prompt| prompt.contains("live with empty history"))
    );
    assert!(
        world
            .logs
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("message", "gateway.discord.catchup.read.failed"),
                    ("channel", FOLLOWED)
                ]
            )
            .is_empty()
    );
    for status in ["403", "500"] {
        assert!(
            prompts[3..]
                .iter()
                .any(|prompt| prompt.contains(&format!("live after {status}")))
        );
    }
}

#[tokio::test]
async fn discord_missed_stop_withdraws_its_senders_missed_tag_in_an_unfollowed_channel() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.seed(TAGGED).await;
    first.stop().await;
    world.post(TAGGED, "withdrawn request", true);
    world.post(TAGGED, "stop", false);
    let second = world.start().await;
    world
        .until("history finishes", || {
            world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[("message", "gateway.discord.catchup")],
                )
                .len()
                == 2
        })
        .await;
    assert_eq!(world.prompts().len(), 1);
    let live = world.post(TAGGED, "new request after stop", true);
    world.deliver(&live);
    world.answers(2).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("new request after stop"));
    assert!(!prompts[1].contains("withdrawn request"));
    assert_eq!(world.discord.chats.lock().posts.len(), 2);
}

#[tokio::test]
async fn discord_reads_after_a_refused_resume_and_waits_out_the_rest_pause() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let gateway = world.start().await;
    world.seed(TAGGED).await;
    world.post(TAGGED, "missed while the session was lost", true);
    world
        .discord
        .chats
        .lock()
        .refused
        .insert(TAGGED.to_owned(), 429);
    world.push(json!({"op":9, "d":false}));
    assert_eq!(world.handshake().await["op"], 2);
    world.answers(2).await;
    gateway.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.reads.len(), 2);
    assert_eq!(chats.reads[0].1, None);
    assert_eq!(chats.reads[1].1, None);
    assert!(chats.reads[1].2 - chats.reads[0].2 >= Duration::from_millis(1500));
    assert!(chats.prompts[1].contains("missed while the session was lost"));
    assert!(chats.prompts[1].contains("Discord couldn't reach me"));
}

#[tokio::test]
async fn discord_bounds_a_look_to_ten_pages_and_one_hundred_eligible_lines() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.seed(TAGGED).await;
    first.stop().await;
    world.post(TAGGED, "below the page budget", true);
    for _ in 0..902 {
        world.post(TAGGED, "chatter", false);
    }
    let excluded = world.post(TAGGED, "below the eligible-line budget", true);
    {
        let mut chats = world.discord.chats.lock();
        let row = chats
            .rows
            .iter_mut()
            .find(|row| row["id"] == excluded["id"])
            .unwrap();
        row["author"]["id"] = json!(OTHER_USER);
    }
    for _ in 0..100 {
        world.post(TAGGED, "tag withdrawn by the missed stop", true);
    }
    world.post(TAGGED, "stop", false);
    let second = world.start().await;
    world
        .until("page and line caps are logged", || {
            world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.discord.catchup.capped"),
                        ("channel", TAGGED),
                    ],
                )
                .len()
                == 2
        })
        .await;
    let line = world.post(TAGGED, "live after the capped look", true);
    world.deliver(&line);
    world.answers(2).await;
    second.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.reads.len(), 10);
    assert_eq!(chats.posts.len(), 2);
    assert_eq!(chats.prompts.len(), 2);
    assert!(chats.prompts[1].contains("live after the capped look"));
    assert!(!chats.prompts[1].contains("tag withdrawn by the missed stop"));
    assert!(
        chats
            .prompts
            .iter()
            .all(|prompt| !prompt.contains("below the eligible-line budget"))
    );
}

#[tokio::test]
async fn discord_does_not_read_back_a_live_stop_that_cancelled_work() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    for (index, channel) in [TAGGED, THREAD].into_iter().enumerate() {
        world.discord.chats.lock().park_model = true;
        let running = world.post(channel, "cancel this running request", true);
        world.deliver(&running);
        world
            .until("running request reaches the model", || {
                world.prompts().len() == index + 1
            })
            .await;
        let stop = world.post(channel, "stop", false);
        world.deliver(&stop);
        world
            .until("live stop cancels the turn", || {
                world
                    .logs
                    .events_where(
                        "dekopon_gatewayd",
                        &[("message", "gateway.session.cancelled")],
                    )
                    .len()
                    == index + 1
            })
            .await;
    }
    first.stop().await;
    let second = world.start().await;
    world
        .until(
            "both marked chats were checked without replaying their stops",
            || {
                world
                    .logs
                    .events_where(
                        "dekopon_gatewayd",
                        &[
                            ("message", "gateway.discord.catchup"),
                            ("chats.looked", "2"),
                            ("lines.found", "0"),
                        ],
                    )
                    .len()
                    == 1
            },
        )
        .await;
    second.stop().await;
}

#[tokio::test]
async fn discord_recovers_both_waiters_in_order_when_the_newer_arrives_first() {
    recover_waiters(None).await;
}

#[tokio::test]
async fn discord_skips_an_answered_request_between_two_waiters_after_restart() {
    recover_waiters(Some("how many servings")).await;
}

async fn recover_waiters(answered: Option<&str>) {
    const OLDER: &str = "list the ingredients";
    const NEWER: &str = "estimate the cost";
    let mut world = World::new(vec![vec![], vec![]]).await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let first = world.start().await;
    let older = world.post(TAGGED, OLDER, true);
    if let Some(text) = answered {
        let middle = world.post(TAGGED, text, true);
        world.deliver(&middle);
        world.answers(1).await;
    }
    let before_restart = world.prompts().len() + 1;
    world.occupy_slot().await;
    let newer = world.post(TAGGED, NEWER, true);
    world.deliver(&newer);
    world.admitted("queued", 1).await;
    world.deliver(&older);
    world.admitted("queued", 2).await;
    first.stop().await;
    assert_eq!(world.prompts().len(), before_restart);

    let second = world.start().await;
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    world
        .until("newer request reaches the model", || {
            world.prompts().iter().any(|prompt| prompt.contains(NEWER))
        })
        .await;
    second.stop().await;
    let resumed = world.prompts()[before_restart..].join("\n");
    if let Some(text) = answered {
        assert!(!resumed.contains(text), "{resumed}");
    }
    assert_eq!(resumed.matches(OLDER).count(), 1, "{resumed}");
    assert_eq!(resumed.matches(NEWER).count(), 1, "{resumed}");
    assert!(
        resumed.find(OLDER).unwrap() < resumed.find(NEWER).unwrap(),
        "{resumed}"
    );
}

#[tokio::test]
async fn discord_skips_an_answered_request_when_the_next_turn_is_interrupted() {
    dekopon_test_support::supply_worker();
    let mut world = World::new(vec![vec![], vec![]]).await;
    world.config["routes"][0]["steering"] = json!("boundary");
    let first = world.start().await;
    let older = world.post(TAGGED, "list the ingredients", true);
    let answered = world.post(TAGGED, "how many servings", true);
    world.deliver(&answered);
    world.answers(1).await;

    world
        .discord
        .chats
        .lock()
        .scripted
        .push_back(script_call("sleep 60"));
    let running = world.post(TAGGED, "estimate the cost", true);
    world.deliver(&running);
    world.blocked_script().await;
    world.deliver(&older);
    world.admitted("steered", 1).await;
    first.stop().await;
    assert_eq!(world.prompts().len(), 2);

    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let resumed = world.prompts()[2..].join("\n");
    assert!(world.shown(2).contains("estimate the cost"));
    assert!(!resumed.contains("estimate the cost"), "{resumed}");
    assert_eq!(
        resumed.matches("list the ingredients").count(),
        1,
        "{resumed}"
    );
    assert!(!resumed.contains("how many servings"), "{resumed}");
}

#[tokio::test]
async fn discord_keeps_a_fresh_waiter_when_the_previous_mark_expires() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let first = world.start().await;
    let old = row(
        snowflake_ago(Duration::from_hours(25)),
        TAGGED,
        "yesterday's request",
        true,
    );
    world.store(&old);
    world.deliver(&old);
    world.answers(1).await;

    world.occupy_slot().await;
    let waiting = world.post(TAGGED, "fresh request in an idle chat", true);
    world.deliver(&waiting);
    world.admitted("queued", 1).await;
    first.stop().await;
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    let second = world.start().await;
    world.answers(3).await;
    second.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.prompts.len(), 4);
    let resumed = &chats.prompts[2..];
    assert!(
        resumed
            .iter()
            .any(|prompt| prompt.contains("go on with the request above"))
    );
    assert!(
        resumed
            .iter()
            .any(|prompt| prompt.contains("fresh request in an idle chat")
                && prompt.contains("Discord couldn't reach me"))
    );
    assert!(
        chats
            .posts
            .iter()
            .filter(|(channel, _)| channel == TAGGED)
            .all(|(_, post)| post["content"] != "Stopped.")
    );
}

#[tokio::test]
async fn discord_applies_a_missed_follow_stop_before_counting_later_chatter() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    world.follow(FOLLOWED);
    let first = world.start().await;
    world.seed(FOLLOWED).await;
    first.stop().await;
    world.post(FOLLOWED, "stop", false);
    for _ in 0..100 {
        world.post(FOLLOWED, "chatter after the follow stopped", false);
    }
    let second = world.start().await;
    world
        .until("missed stop ends the follow", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd::gateway",
                    &[("audit.event", "gateway.follow"), ("operation", "banished")],
                )
                .is_empty()
        })
        .await;
    let tag = world.post(FOLLOWED, "explicit request after the follow stopped", true);
    world.deliver(&tag);
    world.answers(2).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("explicit request after the follow stopped"));
    assert!(!prompts[1].contains("chatter after the follow stopped"));
}

#[tokio::test]
async fn discord_follow_only_recovers_untagged_lines_sent_during_the_invitation() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    let seed = row(
        snowflake_ago(Duration::from_secs(120)),
        FOLLOWED,
        "seed request",
        true,
    );
    world.store(&seed);
    world.deliver(&seed);
    world.answers(1).await;
    let before = row(
        snowflake_ago(Duration::from_secs(60)),
        FOLLOWED,
        "written before the follow",
        false,
    );
    world.store(&before);
    world.deliver(&before);
    world
        .until("live line is ignored before the follow", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd::gateway",
                    &[
                        ("message", "gateway.message.ignored"),
                        ("reason", "not-addressed"),
                    ],
                )
                .is_empty()
        })
        .await;
    first.stop().await;
    world.follow(FOLLOWED);
    for index in 0..100 {
        world.store(&row(
            snowflake(&before) + index + 1,
            FOLLOWED,
            "earlier chatter",
            false,
        ));
    }
    world.post(FOLLOWED, "written during the follow", false);
    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("written during the follow"));
    assert!(
        !prompts
            .iter()
            .any(|prompt| prompt.contains("written before the follow")
                || prompt.contains("earlier chatter"))
    );
    assert!(
        world
            .logs
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("message", "gateway.discord.catchup.capped"),
                    ("channel", FOLLOWED)
                ],
            )
            .is_empty()
    );
}

#[tokio::test]
async fn discord_resolves_replayed_role_tags_and_stops_before_deduplicating_history() {
    let id = snowflake_ago(Duration::from_secs(1));
    let withdrawn = role_row(id + 1, "request withdrawn by a managed-role stop");
    let stop = role_row(id + 2, "stop");
    let kept = role_row(id + 3, "managed-role request after stop");
    let mut world = World::new(vec![
        vec![],
        [&withdrawn, &stop, &kept]
            .into_iter()
            .map(|line| discord_dispatch(snowflake(line), "MESSAGE_CREATE", line.clone()))
            .collect(),
    ])
    .await;
    let gateway = world.start().await;
    let seed = row(id, TAGGED, "seed request", true);
    world.store(&seed);
    world.deliver(&seed);
    world.answers(1).await;
    world.discord.chats.lock().role_failures = [500, 500, 500].into();
    for line in [&withdrawn, &stop, &kept] {
        world.store(line);
    }
    world.push(json!({"op":7,"d":null}));
    assert_eq!(world.handshake().await["op"], 6);
    world.answers(2).await;
    let tag = world.post(TAGGED, "ordinary tag after the resume", true);
    world.deliver(&tag);
    world.answers(3).await;
    gateway.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.role_reads.len(), 4);
    assert_eq!(chats.posts.len(), 3);
    assert_eq!(chats.prompts.len(), 3);
    assert!(chats.prompts[1].contains("managed-role request after stop"));
    assert!(chats.prompts[1].contains("Discord couldn't reach me"));
    assert!(chats.prompts[2].contains("ordinary tag after the resume"));
    assert!(
        !chats
            .prompts
            .iter()
            .any(|prompt| prompt.contains("withdrawn by a managed-role stop"))
    );
}

#[tokio::test]
async fn discord_holds_replayed_managed_role_stops_and_requests_through_a_long_rate_limit() {
    let id = snowflake_ago(Duration::from_secs(1));
    let withdrawn = row(id + 1, TAGGED, "request withdrawn during the pause", true);
    let stop = role_row(id + 2, "stop");
    let kept = role_row(id + 3, "managed-role request after stop");
    let ordinary = row(id + 4, TAGGED, "ordinary tag after the role request", true);
    let lines = [&withdrawn, &stop, &kept, &ordinary];
    let mut world = World::new(vec![
        vec![],
        lines
            .into_iter()
            .map(|line| discord_dispatch(snowflake(line), "MESSAGE_CREATE", line.clone()))
            .collect(),
    ])
    .await;
    let gateway = world.start().await;
    let seed = row(id, TAGGED, "seed request", true);
    world.store(&seed);
    world.deliver(&seed);
    world.answers(1).await;
    world.discord.chats.lock().role_failures = [429].into();
    for line in lines {
        world.store(line);
    }
    world.push(json!({"op":7,"d":null}));
    assert_eq!(world.handshake().await["op"], 6);
    world
        .until("Discord history read", || {
            !world.discord.chats.lock().reads.is_empty()
        })
        .await;
    let elapsed = Duration::from_secs(40);
    elapse_role_pause(elapsed).await;
    world.push(json!({"op":1,"d":null}));
    world
        .socket_payload(|frame| frame["op"] == 1 && frame["d"] == snowflake(&ordinary))
        .await;
    let heartbeat = tokio::time::Instant::now();
    assert_eq!(world.discord.chats.lock().role_reads.len(), 1);
    assert_eq!(world.prompts().len(), 1);
    elapse_role_pause(ROLE_PAUSE - elapsed).await;
    world.answers(3).await;
    gateway.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.prompts.len(), 3);
    assert!(chats.prompts[1].contains("managed-role request after stop"));
    assert!(chats.prompts[1].contains("Discord couldn't reach me"));
    assert!(chats.prompts[2].contains("ordinary tag after the role request"));
    assert_eq!(chats.role_reads.len(), 2);
    assert!(heartbeat < chats.role_reads[1]);
    assert!(chats.role_reads[1] - chats.role_reads[0] >= ROLE_PAUSE);
}

#[tokio::test]
async fn discord_retries_a_long_rate_limited_role_lookup_for_history_after_restart() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.seed(TAGGED).await;
    first.stop().await;
    let id = current_snowflake().max(world.next_id + 1);
    world.store(&row(id, TAGGED, "request withdrawn from history", true));
    world.store(&role_row(id + 1, "stop"));
    world.store(&role_row(id + 2, "managed-role request from history"));
    world.store(&row(id + 3, TAGGED, "ordinary tag from history", true));
    world.discord.chats.lock().role_failures = [429].into();
    let second = world.start().await;
    world
        .until("Discord records the role rate limit", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.discord.lookup.failed"),
                        ("lookup", "FetchRoles"),
                        ("status", "429"),
                    ],
                )
                .is_empty()
        })
        .await;
    elapse_role_pause(ROLE_PAUSE).await;
    world.answers(3).await;
    second.stop().await;
    let chats = world.discord.chats.lock();
    assert_eq!(chats.role_reads.len(), 2);
    assert!(chats.role_reads[1] - chats.role_reads[0] >= ROLE_PAUSE);
    assert_eq!(chats.prompts.len(), 3);
    assert!(chats.prompts[1].contains("managed-role request from history"));
    assert!(chats.prompts[1].contains("Discord couldn't reach me"));
    assert!(chats.prompts[2].contains("ordinary tag from history"));
}

#[tokio::test]
async fn discord_holds_live_stop_and_tag_during_a_global_role_pause_after_restart() {
    let mut world = World::new(vec![vec![], vec![]]).await;
    let first = world.start().await;
    world.seed(TAGGED).await;
    first.stop().await;
    world.next_id = current_snowflake().max(world.next_id + 1);
    world.store(&role_row(
        world.next_id,
        "managed-role request withdrawn by a live stop",
    ));
    {
        let mut chats = world.discord.chats.lock();
        chats.role_failures = [429].into();
        chats.role_rate_limit_global = true;
    }

    let second = world.start().await;
    world
        .until("Discord records the global role rate limit", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.discord.lookup.failed"),
                        ("lookup", "FetchRoles"),
                        ("status", "429"),
                    ],
                )
                .is_empty()
        })
        .await;
    let stop = world.post(TAGGED, "stop", false);
    let kept = world.post(TAGGED, "live tag after the stop", true);
    world.deliver(&stop);
    world.deliver(&kept);
    world.push(json!({"op":1,"d":null}));
    world
        .socket_payload(|frame| frame["op"] == 1 && frame["d"] == snowflake(&kept))
        .await;
    let elapsed = Duration::from_secs(20);
    elapse_role_pause(elapsed).await;
    assert_eq!(world.discord.chats.lock().role_reads.len(), 1);
    assert_eq!(world.prompts().len(), 1);
    elapse_role_pause(ROLE_PAUSE - elapsed).await;
    world.answers(2).await;
    second.stop().await;

    let chats = world.discord.chats.lock();
    assert_eq!(chats.role_reads.len(), 2);
    assert!(chats.role_reads[1] - chats.role_reads[0] >= ROLE_PAUSE);
    assert_eq!(chats.posts.len(), 2);
    assert_eq!(chats.prompts.len(), 2);
    assert!(chats.prompts[1].contains("live tag after the stop"));
    assert!(!chats.prompts[1].contains("managed-role request withdrawn by a live stop"));
}
