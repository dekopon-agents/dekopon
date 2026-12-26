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

fn current_snowflake() -> u64 {
    let now = SystemTime::now()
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

#[derive(Default)]
struct Chats {
    rows: Vec<Value>,
    reads: Vec<(String, Option<u64>, tokio::time::Instant)>,
    refused: HashMap<String, u16>,
    posts: Vec<(String, Value)>,
    prompts: Vec<String>,
    park_model: bool,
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
            chats.prompts.len()
        };
        loop {
            let changed = discord.changed.notified();
            if !discord.chats.lock().park_model {
                break;
            }
            changed.await;
        }
        return json_response(
            200,
            json!({"choices":[{"message":answer(&format!("answer {turn}")), "finish_reason":"stop"}]}),
        );
    }
    if let Some(channel) = url.path().strip_prefix("/api/v10/channels/") {
        if let Some(channel) = channel.strip_suffix("/messages") {
            let mut chats = discord.chats.lock();
            if method == reqwest::Method::GET {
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
            chats.posts.push((channel.to_owned(), post));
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

struct Running {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), crate::GatewaydError>>,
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
        fs::set_permissions(
            directory.path().join("dekopon.yaml"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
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
                BrokerRequest::Capabilities { .. } => principal_listing("alice"),
                BrokerRequest::Run { .. }
                | BrokerRequest::Invoke { .. }
                | BrokerRequest::CarryWorkspace { .. }
                | BrokerRequest::SpoolOutput { .. }
                | BrokerRequest::UpcallResult { .. }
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
            "botTokenEnv":"CARGO_PKG_VERSION", "endpoint":base, "messageContent": true,
            "indicators":{"mode":"off"}}]);
        config["models"][0]["endpoint"] = json!(format!("{base}/v1"));
        config["models"][0]["stream"] = json!(false);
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
        tokio::time::timeout(Duration::from_secs(12), self.socket.sent.recv())
            .await
            .expect("Discord gets a handshake")
            .unwrap()
    }

    async fn start(&mut self) -> Running {
        let path = write_config(self.directory.path(), &self.config);
        let (stop, stopped) = oneshot::channel();
        let mut task = tokio::spawn(async move {
            crate::run(
                &path,
                futures_util::stream::once(async { stopped.await.unwrap() }),
                Duration::ZERO,
                32,
            )
            .await
        });
        let opened = tokio::select! {
            result = &mut task => panic!("gateway stopped before Identify: {result:?}\n{}", self.logs.events_text()),
            opened = self.handshake() => opened,
        };
        assert_eq!(opened["op"], 2);
        Running { stop, task }
    }

    fn post(&mut self, channel: &str, text: &str, tagged: bool) -> Value {
        self.next_id = current_snowflake().max(self.next_id + 1);
        let row = row(self.next_id, channel, text, tagged);
        self.discord.chats.lock().rows.push(row.clone());
        row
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

    async fn answers(&self, count: usize) {
        self.until("Discord answers", || {
            self.discord.chats.lock().posts.len() >= count
        })
        .await;
    }

    async fn seed(&mut self, channel: &str) {
        let before = self.discord.chats.lock().posts.len();
        let row = self.post(channel, "seed request", true);
        self.deliver(&row);
        self.answers(before + 1).await;
    }

    fn prompts(&self) -> Vec<String> {
        self.discord.chats.lock().prompts.clone()
    }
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
    for ((channel, _), prompt) in chats.posts[4..].iter().zip(&prompts[4..]) {
        let (_, text, _) = missed.iter().find(|(id, _, _)| id == channel).unwrap();
        assert!(prompt.contains(text), "{prompt}");
        assert!(prompt.contains("Discord couldn't reach me"), "{prompt}");
        assert!(prompt.contains(" UTC"), "{prompt}");
    }
    assert_eq!(
        chats
            .reads
            .iter()
            .map(|(channel, _, _)| channel.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([DIRECT, TAGGED, FOLLOWED, THREAD])
    );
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
    world
        .until("waiting request enters the queue", || {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd::audit",
                    &[("audit.event", "gateway.admission"), ("outcome", "queued")],
                )
                .is_empty()
        })
        .await;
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
    let before = world.discord.chats.lock().posts.len();
    world.discord.chats.lock().park_model = false;
    world.discord.changed.notify_waiters();
    let second = world.start().await;
    world.answers(before + 1).await;
    second.stop().await;
    let prompts = world.prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[1].contains("waiting for the next gateway"));
    assert!(prompts[1].contains("Discord couldn't reach me"));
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
                            ("event", "gateway_discord_catchup_read_failed"),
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
                    ("event", "gateway_discord_catchup_read_failed"),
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
                .events_where("dekopon_gatewayd", &[("event", "gateway_discord_catchup")])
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
    world.post(TAGGED, "below the eligible-line budget", true);
    for _ in 0..99 {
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
                        ("event", "gateway_discord_catchup_capped"),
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
}
