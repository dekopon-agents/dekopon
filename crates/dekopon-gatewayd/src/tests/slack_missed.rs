use std::collections::HashSet;

use axum::{
    body::Body,
    extract::{Request, State},
    response::Response,
};
use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion, SessionRefusal};
use dekopon_test_support::{BrokerFixture, CaptureLayer};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::sync::{Notify, oneshot};
use tokio_tungstenite::tungstenite::Message;

use super::*;

const WORKSPACE: &str = "T0123ABC";
const BOT: &str = "U0BOTBOT";
const ASKER: &str = "U9XYZ";
const COLLEAGUE: &str = "U8OTHER";
const STRANGER: &str = "U0STRANGER";
const ROBOT: &str = "U0ROBOT";
const ROOM: &str = "G0123ABC";
const CHANNEL: &str = "C0123ABC";
const PRIVATE: &str = "C0PRIVATE";
const DIRECT: &str = "D0123ABC";
const STAY: &str = "dekopon-provider-follow.stay";
const HEARD: &str = "slack-heard-fixture-slack";
const INVITE: &str = "<@U0BOTBOT> follow this thread";

fn ago(seconds: u64) -> String {
    let at = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        - Duration::from_secs(seconds);
    format!("{}.{:06}", at.as_secs(), at.subsec_micros())
}

fn said(channel: &str, thread: Option<&str>, user: &str, text: &str) -> Value {
    said_at(channel, thread, user, text, &ago(0))
}

fn said_at(channel: &str, thread: Option<&str>, user: &str, text: &str, ts: &str) -> Value {
    let mut message = json!({"type": "message", "channel": channel, "user": user, "ts": ts,
        "text": text, "team": WORKSPACE});
    if let Some(thread) = thread {
        message["thread_ts"] = json!(thread);
    }
    message
}

fn ts(message: &Value) -> &str {
    message["ts"].as_str().unwrap()
}

// What the model reads after its own last words, standing instructions aside.
fn latest(messages: &[Value]) -> String {
    let own = |message: &Value| matches!(message["role"].as_str(), Some("assistant" | "tool"));
    messages[messages.iter().rposition(own).map_or(0, |at| at + 1)..]
        .iter()
        .filter(|message| message["role"] == "user")
        .map(|message| match message["content"].as_str() {
            Some(text) => text.to_owned(),
            None => message["content"].to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

enum Push {
    Frame(Value),
    Drop,
}

#[derive(Clone, Copy)]
enum Refusal {
    Error(&'static str),
    Once(&'static str),
    RateLimited { seconds: u64 },
}

#[derive(Default)]
struct Chats {
    messages: Vec<Value>,
    page: Option<usize>,
    refused: HashMap<(&'static str, &'static str), Refusal>,
    parked: HashSet<(&'static str, &'static str)>,
    calls: Vec<(String, HashMap<String, String>)>,
    posts: Vec<Value>,
    acks: Vec<String>,
    line: Option<mpsc::UnboundedSender<Push>>,
    connections: usize,
    asked: Vec<Vec<Value>>,
}

impl Chats {
    fn root(&self, channel: &str, ts: &str) -> Option<Value> {
        self.messages
            .iter()
            .find(|message| message["channel"] == channel && message["ts"] == ts)
            .cloned()
    }

    fn replies(&self, channel: &str, root: &str) -> Vec<Value> {
        self.messages
            .iter()
            .filter(|message| {
                message["channel"] == channel
                    && message["thread_ts"] == root
                    && message["ts"] != root
            })
            .cloned()
            .collect()
    }

    fn row(&self, mut message: Value) -> Value {
        let channel = message["channel"].as_str().unwrap().to_owned();
        let replies = self.replies(&channel, ts(&message));
        if let Some(latest) = replies.iter().map(ts).max() {
            message["latest_reply"] = json!(latest);
            message["reply_count"] = json!(replies.len());
            message["thread_ts"] = message["ts"].clone();
        }
        message.as_object_mut().unwrap().remove("channel");
        message
    }

    fn paged(&self, rows: Vec<Value>, query: &HashMap<String, String>) -> Value {
        let page = self.page.unwrap_or(200);
        let from = query
            .get("cursor")
            .and_then(|cursor| cursor.parse::<usize>().ok())
            .unwrap_or(0);
        let more = rows.len() > from + page;
        let rows: Vec<Value> = rows.into_iter().skip(from).take(page).collect();
        json!({"ok": true, "messages": rows, "has_more": more, "response_metadata": {
            "next_cursor": if more { (from + page).to_string() } else { String::new() }}})
    }

    fn history(&self, query: &HashMap<String, String>) -> Value {
        let oldest = query.get("oldest").map_or("", String::as_str);
        let mut rows: Vec<Value> = self
            .messages
            .iter()
            .filter(|message| {
                message["channel"] == query["channel"].as_str()
                    && (message["thread_ts"].is_null() || message["thread_ts"] == message["ts"])
                    && ts(message) > oldest
            })
            .cloned()
            .map(|message| self.row(message))
            .collect();
        rows.sort_by(|left, right| ts(right).cmp(ts(left)));
        self.paged(rows, query)
    }

    fn thread(&self, query: &HashMap<String, String>) -> Value {
        let (channel, root) = (query["channel"].as_str(), query["ts"].as_str());
        let Some(first) = self.root(channel, root) else {
            return json!({"ok": false, "error": "thread_not_found"});
        };
        let oldest = query.get("oldest").map_or("", String::as_str);
        let mut rows: Vec<Value> = self
            .replies(channel, root)
            .into_iter()
            .filter(|reply| ts(reply) > oldest)
            .map(|reply| self.row(reply))
            .collect();
        rows.sort_by(|left, right| ts(left).cmp(ts(right)));
        rows.insert(0, self.row(first));
        self.paged(rows, query)
    }

    fn api(
        &mut self,
        method: &str,
        query: &HashMap<String, String>,
        body: &str,
        socket: &str,
    ) -> Value {
        match method {
            "auth.test" => json!({"ok": true, "user_id": BOT, "team_id": WORKSPACE,
                "url": "https://example.slack.com/"}),
            "apps.connections.open" => json!({"ok": true, "url": socket}),
            "users.info" => {
                json!({"ok": true, "user": {"id": query["user"], "is_bot": false}})
            }
            "users.conversations" => match query["types"].as_str() {
                "im" => json!({"ok": true, "channels": [{"id": DIRECT, "is_im": true}]}),
                _ => json!({"ok": true, "channels": []}),
            },
            "conversations.info" => {
                let channel = query["channel"].to_ascii_uppercase();
                json!({"ok": true, "channel": {"id": channel, "is_im": channel.starts_with('D'),
                    "is_mpim": channel.starts_with('G'), "is_channel": channel.starts_with('C'),
                    "is_private": channel == PRIVATE}})
            }
            "conversations.history" => self.history(query),
            "conversations.replies" => self.thread(query),
            "chat.postMessage" => {
                let post: Value = serde_json::from_str(body).unwrap();
                let channel = post["channel"].as_str().unwrap().to_ascii_uppercase();
                let mut message = said(
                    &channel,
                    post["thread_ts"].as_str(),
                    BOT,
                    post["text"].as_str().unwrap_or_default(),
                );
                message["bot_id"] = json!("B0BOTBOT");
                let answer = json!({"ok": true, "channel": channel, "ts": message["ts"]});
                self.messages.push(message);
                self.posts.push(post);
                answer
            }
            _ => json!({"ok": true, "ts": ago(0)}),
        }
    }
}

struct FakeSlack {
    chats: Mutex<Chats>,
    changed: Notify,
    socket: String,
}

fn answered(status: u16, body: &Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn fake_http(State(slack): State<Arc<FakeSlack>>, request: Request) -> Response {
    let url = reqwest::Url::parse(&format!("http://fake.invalid{}", request.uri())).unwrap();
    let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
    let body = axum::body::to_bytes(request.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = String::from_utf8_lossy(&body).into_owned();
    if url.path() == "/v1/chat/completions" {
        return slack.model(&body).await;
    }
    let method = url.path().trim_start_matches("/api/").to_owned();
    let channel = query.get("channel").cloned().unwrap_or_default();
    slack
        .chats
        .lock()
        .calls
        .push((method.clone(), query.clone()));
    slack.unparked(&method, &channel).await;
    let refusal = slack
        .chats
        .lock()
        .refused
        .iter()
        .find(|((refused, chat), _)| *refused == method && *chat == channel)
        .map(|(place, refusal)| (*place, *refusal));
    match refusal {
        Some((_, Refusal::Error(error))) => answered(200, &json!({"ok": false, "error": error})),
        Some((place, Refusal::Once(error))) => {
            slack.chats.lock().refused.remove(&place);
            answered(200, &json!({"ok": false, "error": error}))
        }
        Some((_, Refusal::RateLimited { seconds })) => {
            let mut response = answered(429, &json!({"ok": false, "error": "ratelimited"}));
            response
                .headers_mut()
                .insert("retry-after", seconds.to_string().parse().unwrap());
            response
        }
        None => {
            let reply = slack
                .chats
                .lock()
                .api(&method, &query, &body, &slack.socket);
            answered(200, &reply)
        }
    }
}

impl FakeSlack {
    async fn unparked(&self, method: &str, channel: &str) {
        loop {
            let changed = self.changed.notified();
            if !self
                .chats
                .lock()
                .parked
                .iter()
                .any(|(parked, chat)| *parked == method && *chat == channel)
            {
                return;
            }
            changed.await;
        }
    }

    async fn model(&self, body: &str) -> Response {
        let request: Value = serde_json::from_str(body).unwrap();
        let messages = request["messages"].as_array().unwrap().clone();
        let asks = latest(&messages);
        let turn = {
            let mut chats = self.chats.lock();
            chats.asked.push(messages);
            chats.asked.len()
        };
        self.unparked("model", "").await;
        let invited = asks.contains("follow this thread");
        let reply = if invited {
            script_call("follow stay")
        } else {
            answer(&format!("answer {turn}"))
        };
        answered(
            200,
            &json!({"choices": [{"message": reply, "finish_reason": "stop"}]}),
        )
    }

    async fn serve_sockets(self: Arc<Self>, listener: tokio::net::TcpListener) {
        while let Ok((stream, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let hello = json!({"type": "hello", "num_connections": 1}).to_string();
            socket.send(Message::text(hello)).await.unwrap();
            let (line, mut pushes) = mpsc::unbounded_channel();
            {
                let mut chats = self.chats.lock();
                chats.line = Some(line);
                chats.connections += 1;
            }
            loop {
                tokio::select! {
                    push = pushes.recv() => match push {
                        Some(Push::Frame(frame)) => {
                            if socket.send(Message::text(frame.to_string())).await.is_err() {
                                break;
                            }
                        }
                        Some(Push::Drop) | None => break,
                    },
                    frame = socket.next() => match frame {
                        Some(Ok(Message::Text(text))) => {
                            let ack: Value = serde_json::from_str(&text).unwrap();
                            let id = ack["envelope_id"].as_str().unwrap().to_owned();
                            self.chats.lock().acks.push(id);
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    },
                }
            }
        }
    }
}

fn brokered(directory: &Path) -> BrokerFixture {
    let mut run = VecDeque::new();
    BrokerFixture::scripted(directory, move |request, _| {
        let response = match &request.request {
            BrokerRequest::ObserveGeneration => ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
            },
            BrokerRequest::Capabilities { attestation, .. } => {
                let who = attestation
                    .as_ref()
                    .map(|attestation| attestation.subjects.name().to_string());
                match who {
                    Some(who) if who.contains(&STRANGER.to_ascii_lowercase()) => {
                        ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject)
                    }
                    who => ResponseEnvelope::chat_capabilities(
                        vec![capability(STAY)],
                        vec!["follow".to_owned()],
                        BTreeMap::new(),
                        None,
                        who.map(|who| {
                            let name = if who.contains(&ASKER.to_ascii_lowercase()) {
                                "alice"
                            } else {
                                "bob"
                            };
                            name.parse().unwrap()
                        }),
                    ),
                }
            }
            BrokerRequest::ManageSpools { .. } => ResponseEnvelope::error(
                dekopon_broker_protocol::ERROR_STORAGE_ABSENT,
                "no workspace is stored",
            ),
            BrokerRequest::Run { .. }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::RecordDeliveredTurn { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::WouldPass { .. } => {
                if run.is_empty() {
                    run.extend([
                        (
                            ResponseEnvelope::command_run(
                                serde_json::from_value(json!({"outcome": "proposed",
                                    "capability": STAY, "input": {}}))
                                .unwrap(),
                            ),
                            Vec::new(),
                        ),
                        (
                            ResponseEnvelope::invocation(
                                record_success(),
                                Vec::new(),
                                Vec::new(),
                                Vec::new(),
                            ),
                            Vec::new(),
                        ),
                    ]);
                }
                return dekopon_test_support::next_broker_reply(request, &mut run);
            }
        };
        Some((response, Vec::new()))
    })
}

struct Running {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), crate::GatewaydError>>,
}

impl Running {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(20), self.task)
            .await
            .expect("the gateway stops")
            .unwrap()
            .expect("the gateway ends as asked");
    }
}

struct World {
    directory: tempfile::TempDir,
    slack: Arc<FakeSlack>,
    config: Value,
    logs: CaptureLayer,
    _broker: BrokerFixture,
    _guard: tracing::subscriber::DefaultGuard,
}

impl World {
    async fn new() -> Self {
        let (logs, guard) = capture_spans();
        let directory = temporary();
        let sockets = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let slack = Arc::new(FakeSlack {
            chats: Mutex::default(),
            changed: Notify::new(),
            socket: format!("ws://{}", sockets.local_addr().unwrap()),
        });
        tokio::spawn(Arc::clone(&slack).serve_sockets(sockets));
        let service = axum::Router::new()
            .fallback(fake_http)
            .with_state(Arc::clone(&slack));
        tokio::spawn(async move { axum::serve(http, service).await.unwrap() });
        fs::write(
            directory.path().join("dekopon.yaml"),
            catalog_text(true, Some("reasoning")),
        )
        .unwrap();
        let broker = brokered(directory.path());
        let mut config = document(directory.path());
        config["broker"]["serverUid"] = json!(crate::current_uid());
        // Cargo sets both variables, so they stand in for tokens.
        config["transports"] = json!([{"name": "fixture-slack", "kind": "slackSocketMode",
            "appTokenEnv": "CARGO_PKG_NAME", "botTokenEnv": "CARGO_PKG_VERSION", "endpoint": base}]);
        config["models"][0]["endpoint"] = json!(format!("{base}/v1"));
        config["models"][0]["stream"] = json!(false);
        config["routes"][0] = json!({"transport": "fixture-slack", "conversation": {"kind": "any"},
            "agent": "reviewer", "memory": {"mode": "persistent", "summaries": "off"}});
        config["sessions"] = json!({
            "memory": {"path": directory.path().join("journal")},
            "assets": {"path": directory.path().join("assets")},
            "durable": {"path": directory.path().join("state").join("state.sqlite")}});
        config["shutdownGraceMs"] = json!(3000);
        Self {
            directory,
            slack,
            config,
            logs,
            _broker: broker,
            _guard: guard,
        }
    }

    fn see<T>(&self, look: impl FnOnce(&mut Chats) -> T) -> T {
        let seen = look(&mut self.slack.chats.lock());
        self.slack.changed.notify_waiters();
        seen
    }

    async fn until(&self, what: &str, check: impl Fn(&World) -> bool) {
        for _ in 0..2000 {
            if check(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "never happened: {what}\nasked: {:#?}\ncalls: {:#?}\n{}",
            self.asked(),
            self.see(|chats| chats.calls.clone()),
            self.logs.events_text()
        );
    }

    fn boot(&self) -> Running {
        let path = write_config(self.directory.path(), &self.config);
        let (stop, stopped) = oneshot::channel::<()>();
        let task =
            tokio::spawn(
                async move { crate::run(&path, async { stopped.await.unwrap() }, 32).await },
            );
        Running { stop, task }
    }

    async fn connected(&self, connections: usize) {
        self.until("a connection opens", |world| {
            world.see(|chats| chats.connections) >= connections
        })
        .await;
    }

    async fn start(&self) -> Running {
        let before = self.see(|chats| chats.connections);
        let running = self.boot();
        self.connected(before + 1).await;
        running
    }

    fn events(&self, name: &str) -> usize {
        self.logs
            .events_where("dekopon_gatewayd", &[("event", name)])
            .len()
    }

    fn incomplete(&self, channel: &str) -> usize {
        self.logs
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_slack_catch_up_incomplete"),
                    ("conversation.id", channel),
                ],
            )
            .len()
    }

    async fn caught_up(&self, times: usize) {
        self.until("the read is over", |world| {
            world.events("gateway_slack_caught_up") >= times
        })
        .await;
        self.settled().await;
    }

    async fn settled(&self) {
        tokio::time::sleep(Duration::from_millis(400)).await;
    }

    fn post(&self, message: &Value) {
        self.see(|chats| chats.messages.push(message.clone()));
    }

    fn deliver(&self, message: &Value) {
        let channel = message["channel"].as_str().unwrap();
        let mut event = message.clone();
        event["channel_type"] = json!(match channel {
            ROOM => "mpim",
            DIRECT => "im",
            PRIVATE => "group",
            _ => "channel",
        });
        if channel == CHANNEL && message["text"].as_str().unwrap().contains("<@U0BOTBOT>") {
            event["type"] = json!("app_mention");
            event.as_object_mut().unwrap().remove("channel_type");
        }
        let mut frame = events_envelope(ts(message), event);
        frame["payload"]["team_id"] = json!(WORKSPACE);
        self.see(|chats| {
            chats
                .line
                .as_ref()
                .expect("a connection is open")
                .send(Push::Frame(frame))
                .unwrap();
        });
    }

    async fn acknowledged(&self, message: &Value) {
        self.until("the gateway acknowledges a message", |world| {
            world.see(|chats| chats.acks.iter().any(|ack| ack == ts(message)))
        })
        .await;
    }

    fn asked(&self) -> Vec<String> {
        self.see(|chats| {
            chats
                .asked
                .iter()
                .map(|messages| latest(messages))
                .collect()
        })
    }

    async fn answers(&self, count: usize) {
        self.until("an answer is posted", |world| {
            world.see(|chats| chats.posts.len()) >= count
        })
        .await;
        self.settled().await;
        assert_eq!(
            self.see(|chats| chats.posts.len()),
            count,
            "{:#?}",
            self.asked()
        );
    }

    // The thread began before the gap, so a list that starts at the saved time leaves it out.
    async fn followed(&self, channel: &str) -> String {
        let root = said_at(channel, None, COLLEAGUE, "the release", &ago(3000));
        self.post(&root);
        let invite = said(channel, Some(ts(&root)), ASKER, INVITE);
        self.post(&invite);
        let posts = self.see(|chats| chats.posts.len());
        self.deliver(&invite);
        self.answers(posts + 1).await;
        ts(&root).to_owned()
    }

    fn direct_thread(&self) -> String {
        let root = said_at(DIRECT, None, ASKER, "the release", &ago(3000));
        self.post(&root);
        ts(&root).to_owned()
    }

    fn turns_since(&self, before: usize) -> Vec<String> {
        self.asked().split_off(before)
    }
}

fn in_order(text: &str, lines: &[&str]) {
    let mut from = 0;
    for line in lines {
        let at = text[from..]
            .find(line)
            .unwrap_or_else(|| panic!("{line} is missing or out of order in {text}"));
        from += at + line.len();
    }
}

#[tokio::test]
async fn a_reply_missed_in_a_followed_thread_is_answered_by_the_next_gateway() {
    for channel in [ROOM, CHANNEL, PRIVATE] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        world.post(&said(
            channel,
            Some(&root),
            COLLEAGUE,
            "please redo it in blue",
        ));
        let second = world.start().await;
        world.caught_up(1).await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["please redo it in blue"]);
        assert_eq!(world.see(|chats| chats.posts[1]["thread_ts"].clone()), root);
        second.stop().await;
    }
}

#[tokio::test]
async fn a_missed_direct_message_is_answered_by_the_next_gateway() {
    let world = World::new().await;
    world.start().await.stop().await;
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let running = world.start().await;
    world.answers(1).await;
    let turns = world.asked();
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["are you there"]);
    running.stop().await;
}

#[tokio::test]
async fn a_mention_slack_retries_is_answered_together_with_the_line_missed_before_it() {
    for (channel, read) in [
        (ROOM, "conversations.history"),
        (CHANNEL, "conversations.replies"),
        (DIRECT, "conversations.history"),
    ] {
        for retry in [Retry::DuringTheRead, Retry::AfterTheRead] {
            let world = World::new().await;
            let first = world.start().await;
            let root = match channel {
                DIRECT => Some(world.direct_thread()),
                _ => Some(world.followed(channel).await),
            };
            let posts = world.see(|chats| chats.posts.len());
            first.stop().await;
            let before = world.asked().len();
            world.post(&said(
                channel,
                root.as_deref(),
                ASKER,
                "please redo it in blue",
            ));
            let mention = said(
                channel,
                root.as_deref(),
                ASKER,
                "<@U0BOTBOT> see right above",
            );
            world.post(&mention);
            match retry {
                Retry::DuringTheRead => {
                    world.see(|chats| chats.parked.insert((read, channel)));
                    let running = world.start().await;
                    world.deliver(&mention);
                    world.acknowledged(&mention).await;
                    world.settled().await;
                    assert_eq!(world.asked().len(), before, "{channel} waits for its read");
                    world.see(|chats| chats.parked.clear());
                    world.answers(posts + 1).await;
                    running.stop().await;
                }
                Retry::AfterTheRead => {
                    let running = world.start().await;
                    world.caught_up(1).await;
                    world.deliver(&mention);
                    world.acknowledged(&mention).await;
                    world.answers(posts + 1).await;
                    running.stop().await;
                }
            }
            let turns = world.turns_since(before);
            assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
            in_order(&turns[0], &["please redo it in blue", "see right above"]);
        }
    }
}

enum Retry {
    DuringTheRead,
    AfterTheRead,
}

#[derive(Clone, Copy)]
enum Loss {
    Dropped,
    Refreshed,
}

impl World {
    async fn lose_connection(&self, loss: Loss, meanwhile: &[Value]) {
        let opens = |world: &World| {
            world.see(|chats| {
                let opens = |(method, _): &&(String, _)| method == "apps.connections.open";
                chats.calls.iter().filter(opens).count()
            })
        };
        let opened = opens(self);
        self.see(|chats| {
            chats.parked.insert(("apps.connections.open", ""));
            let line = chats.line.take().unwrap();
            line.send(match loss {
                Loss::Dropped => Push::Drop,
                Loss::Refreshed => {
                    Push::Frame(json!({"type": "disconnect", "reason": "refresh_requested"}))
                }
            })
            .unwrap();
        });
        self.until("the gateway asks for a connection", |world| {
            opens(world) > opened
        })
        .await;
        for message in meanwhile {
            self.post(message);
        }
        self.see(|chats| chats.parked.remove(&("apps.connections.open", "")));
    }
}

#[tokio::test]
async fn a_message_missed_while_the_connection_was_lost_is_answered_without_a_restart() {
    for (loss, stored) in [
        (Loss::Dropped, true),
        (Loss::Dropped, false),
        (Loss::Refreshed, true),
    ] {
        for channel in [ROOM, CHANNEL, DIRECT] {
            let mut world = World::new().await;
            if !stored {
                world.config["sessions"]
                    .as_object_mut()
                    .unwrap()
                    .remove("durable");
            }
            let running = world.start().await;
            let root = match channel {
                DIRECT => world.direct_thread(),
                _ => world.followed(channel).await,
            };
            let posts = world.see(|chats| chats.posts.len());
            let before = world.asked().len();
            let missed = said(channel, Some(&root), ASKER, "please redo it in blue");
            world.lose_connection(loss, &[missed]).await;
            world.caught_up(1).await;
            world.answers(posts + 1).await;
            let turns = world.turns_since(before);
            assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
            in_order(&turns[0], &["please redo it in blue"]);
            running.stop().await;
        }
    }
}

#[tokio::test]
async fn a_thread_followed_from_a_top_level_mention_is_read_after_a_lost_connection() {
    for channel in [CHANNEL, PRIVATE] {
        let mut world = World::new().await;
        world.config["transports"][0]["experience"] = json!("classic");
        let running = world.start().await;
        let invite = said(channel, None, ASKER, INVITE);
        world.post(&invite);
        world.deliver(&invite);
        world.answers(1).await;
        let before = world.asked().len();
        let missed = said(
            channel,
            Some(ts(&invite)),
            COLLEAGUE,
            "please redo it in blue",
        );
        world.lose_connection(Loss::Dropped, &[missed]).await;
        world.caught_up(1).await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["please redo it in blue"]);
        running.stop().await;
    }
}

#[tokio::test]
async fn a_new_reply_in_an_old_thread_is_read_behind_newer_posts() {
    for channel in [ROOM, DIRECT] {
        let world = World::new().await;
        let first = world.start().await;
        if channel == ROOM {
            world.followed(channel).await;
        }
        let old = said_at(channel, None, ASKER, "an older matter", &ago(3500));
        world.post(&old);
        for minutes in 1..=5 {
            let newer = said_at(channel, None, ROBOT, "chatter", &ago(60 * minutes));
            world.post(&newer);
        }
        let posts = world.see(|chats| chats.posts.len());
        first.stop().await;
        let before = world.asked().len();
        world.see(|chats| chats.page = Some(2));
        world.post(&said(
            channel,
            Some(ts(&old)),
            ASKER,
            "please redo it in blue",
        ));
        let second = world.start().await;
        world.caught_up(1).await;
        world.answers(posts + 1).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["please redo it in blue"]);
        assert_eq!(world.incomplete(channel), 0);
        second.stop().await;
    }
}

#[tokio::test]
async fn a_read_cut_off_by_another_stop_is_done_by_the_next_gateway_once() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    let before = world.asked().len();
    world.post(&said(
        ROOM,
        Some(&root),
        COLLEAGUE,
        "please redo it in blue",
    ));
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let live = said(CHANNEL, None, ASKER, "<@U0BOTBOT> one more thing");
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    let second = world.start().await;
    world.answers(2).await;
    world.post(&live);
    world.deliver(&live);
    world.answers(3).await;
    second.stop().await;

    world.see(|chats| chats.parked.clear());
    let third = world.start().await;
    world.caught_up(1).await;
    world.answers(4).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 3, "{turns:#?}");
    in_order(&turns[0], &["please redo it in blue"]);
    in_order(&turns[1], &["one more thing"]);
    in_order(&turns[2], &["are you there"]);
    third.stop().await;
}

#[tokio::test]
async fn slacks_later_try_of_a_message_that_was_read_starts_nothing() {
    for channel in [ROOM, DIRECT] {
        for retry in [LaterTry::ToTheReader, LaterTry::ToTheNextGateway] {
            let world = World::new().await;
            let first = world.start().await;
            let root = match channel {
                DIRECT => world.direct_thread(),
                _ => world.followed(channel).await,
            };
            let posts = world.see(|chats| chats.posts.len());
            first.stop().await;
            let before = world.asked().len();
            let missed = said(channel, Some(&root), ASKER, "please redo it in blue");
            world.post(&missed);
            let mut running = world.start().await;
            world.answers(posts + 1).await;
            match retry {
                LaterTry::ToTheReader => {}
                LaterTry::ToTheNextGateway => {
                    running.stop().await;
                    running = world.start().await;
                    world.caught_up(2).await;
                }
            }
            world.deliver(&missed);
            world.acknowledged(&missed).await;
            world.answers(posts + 1).await;
            assert_eq!(world.turns_since(before).len(), 1, "{channel}");
            running.stop().await;
        }
    }
}

enum LaterTry {
    ToTheReader,
    ToTheNextGateway,
}

#[tokio::test]
async fn a_line_whose_turn_the_stop_cut_off_and_one_that_joined_it_are_not_run_again() {
    for channel in [ROOM, PRIVATE] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        let before = world.asked().len();
        world.see(|chats| chats.parked.insert(("model", "")));
        let cut = said(channel, Some(&root), COLLEAGUE, "please redo it in blue");
        let joined = said(channel, Some(&root), ASKER, "and make it larger");
        world.post(&cut);
        world.deliver(&cut);
        world
            .until("the turn starts", |world| world.asked().len() > before)
            .await;
        world.post(&joined);
        world.deliver(&joined);
        world.acknowledged(&joined).await;
        world.settled().await;
        first.stop().await;
        world.see(|chats| chats.parked.clear());
        let before = world.asked().len();
        world.post(&said(DIRECT, None, ASKER, "are you there"));

        let second = world.start().await;
        world.caught_up(1).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["are you there"]);
        second.stop().await;
    }
}

#[tokio::test]
async fn strangers_bots_and_threads_nobody_follows_start_nothing() {
    let world = World::new().await;
    let first = world.start().await;
    let room = world.followed(ROOM).await;
    let thread = world.followed(CHANNEL).await;
    let unfollowed = said_at(CHANNEL, None, COLLEAGUE, "another matter", &ago(2000));
    world.post(&unfollowed);
    first.stop().await;
    let before = world.asked().len();
    let posts = world.see(|chats| chats.posts.len());
    for (channel, root) in [(ROOM, &room), (CHANNEL, &thread)] {
        world.post(&said(channel, Some(root), STRANGER, "let me in"));
        let mut robot = said(channel, Some(root), ROBOT, "build finished");
        robot["bot_id"] = json!("B0ROBOT");
        world.post(&robot);
    }
    world.post(&said(CHANNEL, Some(ts(&unfollowed)), ASKER, "what of this"));
    world.post(&said(CHANNEL, None, ASKER, "good morning"));
    let second = world.start().await;
    world.caught_up(1).await;
    world.answers(posts).await;
    assert!(world.turns_since(before).is_empty());
    second.stop().await;
}

#[tokio::test]
async fn a_refused_read_names_its_chat_and_leaves_the_others_answered() {
    for refusal in [
        Refusal::Error("missing_scope"),
        Refusal::RateLimited { seconds: 1 },
    ] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(ROOM).await;
        first.stop().await;
        let before = world.asked().len();
        world.see(|chats| {
            for method in ["conversations.history", "conversations.replies"] {
                chats.refused.insert((method, ROOM), refusal);
            }
        });
        world.post(&said(
            ROOM,
            Some(&root),
            COLLEAGUE,
            "please redo it in blue",
        ));
        world.post(&said(DIRECT, None, ASKER, "are you there"));
        let second = world.start().await;
        world.caught_up(1).await;
        assert_eq!(world.incomplete(ROOM), 1, "{}", world.logs.events_text());
        assert_eq!(world.incomplete(DIRECT), 0);
        world.answers(2).await;
        let later = said(ROOM, Some(&root), ASKER, "never mind");
        world.post(&later);
        world.deliver(&later);
        world.answers(3).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 2, "{turns:#?}");
        in_order(&turns[0], &["are you there"]);
        in_order(&turns[1], &["never mind"]);
        second.stop().await;
    }
}

#[tokio::test]
async fn a_read_that_never_ends_delays_neither_the_start_nor_a_chat_it_does_not_cover() {
    let world = World::new().await;
    let first = world.start().await;
    world.followed(ROOM).await;
    first.stop().await;
    world.see(|chats| chats.parked.insert(("conversations.history", ROOM)));
    let second = world.start().await;
    let mention = said(CHANNEL, None, ASKER, "<@U0BOTBOT> are you up");
    world.post(&mention);
    world.deliver(&mention);
    world.answers(2).await;
    assert_eq!(world.events("gateway_slack_caught_up"), 0);
    second.stop().await;
}

#[tokio::test]
async fn a_read_that_fails_once_for_a_passing_reason_is_tried_again() {
    let world = World::new().await;
    world.start().await.stop().await;
    world.see(|chats| {
        chats.refused.insert(
            ("conversations.history", DIRECT),
            Refusal::Once("internal_error"),
        )
    });
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let running = world.start().await;
    world.answers(1).await;
    in_order(&world.asked()[0], &["are you there"]);
    assert_eq!(world.incomplete(DIRECT), 0);
    running.stop().await;
}

#[tokio::test]
async fn a_paused_method_holds_up_only_the_chats_that_need_it() {
    let world = World::new().await;
    let first = world.start().await;
    world.followed(CHANNEL).await;
    world.followed(PRIVATE).await;
    first.stop().await;
    let before = world.asked().len();
    world.see(|chats| {
        for channel in [CHANNEL, PRIVATE] {
            chats.refused.insert(
                ("conversations.replies", channel),
                Refusal::RateLimited { seconds: 60 },
            );
        }
    });
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let second = world.start().await;
    world.answers(3).await;
    in_order(&world.turns_since(before)[0], &["are you there"]);
    assert_eq!(world.events("gateway_slack_caught_up"), 0);
    second.stop().await;
}

fn transport(world: &World) -> crate::transport::slack::SlackTransport {
    crate::transport::slack::SlackTransport::new(
        "fixture-slack".to_owned(),
        world.config["transports"][0]["endpoint"]
            .as_str()
            .unwrap()
            .to_owned(),
        "synthetic-app".to_owned(),
        "synthetic-bot".to_owned(),
        SlackExperience::Agent,
    )
    .unwrap()
}

async fn next_event(slack: &mut crate::transport::slack::SlackTransport) -> TransportEvent {
    tokio::time::timeout(Duration::from_secs(10), slack.next())
        .await
        .expect("an event comes")
        .unwrap()
}

fn missed_texts(event: &TransportEvent) -> Vec<&str> {
    let TransportEvent::Missed(lines) = event else {
        panic!("the lines come from the read: {event:?}");
    };
    lines.iter().map(|line| line.text.as_str()).collect()
}

#[tokio::test]
async fn nothing_older_follows_a_live_message_whose_chats_read_ran_out_of_time() {
    let world = World::new().await;
    let mut slack = transport(&world).with_read_time(Duration::from_millis(700));
    slack.connect().await.unwrap();
    world.connected(1).await;
    world.see(|chats| chats.line.take().unwrap().send(Push::Drop).unwrap());
    slack.next().await.unwrap_err();
    world.post(&said(DIRECT, None, ASKER, "the missed line"));
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    slack.connect().await.unwrap();
    world.connected(2).await;
    let live = said(DIRECT, None, ASKER, "the live line");
    world.post(&live);
    world.deliver(&live);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), slack.next())
            .await
            .is_err(),
        "the live line waits while its chat is read"
    );
    let event = next_event(&mut slack).await;
    assert!(
        matches!(&event, TransportEvent::Message(message) if message.text == "the live line"),
        "{event:?}"
    );
    assert_eq!(world.incomplete(DIRECT), 1);
    world.see(|chats| chats.parked.clear());
    assert!(
        tokio::time::timeout(Duration::from_millis(500), slack.next())
            .await
            .is_err(),
        "an older line comes after a newer one"
    );
}

#[tokio::test]
async fn a_missed_line_counts_as_read_only_once_it_was_handed_over() {
    let world = World::new().await;
    let generation = crate::gateway::CurrentGeneration::boot(Arc::default(), Arc::default());
    generation.set_store(Some(durable_store(world.directory.path())));
    let open = async || {
        let mut slack = transport(&world).with_generation(generation.clone());
        slack.connect().await.unwrap();
        slack
    };
    drop(open().await);
    world.post(&said(DIRECT, None, ASKER, "the first matter"));
    world.post(&said(DIRECT, None, ASKER, "the second matter"));

    let mut stopped = open().await;
    let event = next_event(&mut stopped).await;
    assert_eq!(missed_texts(&event), ["the first matter"]);
    // The stop comes before the gateway's queue has taken the event.
    drop(stopped);

    let mut stopped = open().await;
    let event = next_event(&mut stopped).await;
    assert_eq!(missed_texts(&event), ["the first matter"]);
    let event = next_event(&mut stopped).await;
    assert_eq!(missed_texts(&event), ["the second matter"]);
    drop(stopped);

    let mut last = open().await;
    let event = next_event(&mut last).await;
    assert_eq!(missed_texts(&event), ["the second matter"]);
}

#[tokio::test]
async fn slacks_later_try_of_a_read_message_starts_nothing_after_a_thousand_others() {
    let world = World::new().await;
    let mut slack = transport(&world);
    slack.connect().await.unwrap();
    world.connected(1).await;
    world.see(|chats| chats.line.take().unwrap().send(Push::Drop).unwrap());
    slack.next().await.unwrap_err();
    let missed = said(DIRECT, None, ASKER, "please redo it in blue");
    world.post(&missed);
    slack.connect().await.unwrap();
    world.connected(2).await;
    let event = next_event(&mut slack).await;
    assert_eq!(missed_texts(&event), ["please redo it in blue"]);
    let others = 1030;
    for other in 0..others {
        world.deliver(&said(DIRECT, None, ASKER, &format!("other {other}")));
        next_event(&mut slack).await;
    }
    world.deliver(&missed);
    world.deliver(&said(DIRECT, None, ASKER, "the last one"));
    let event = next_event(&mut slack).await;
    assert!(
        matches!(&event, TransportEvent::Message(message) if message.text == "the last one"),
        "{event:?}"
    );
}

#[tokio::test]
async fn nothing_older_than_an_hour_is_read_and_the_log_says_so() {
    let world = World::new().await;
    world.start().await.stop().await;
    durable_store(world.directory.path())
        .keep_note(
            HEARD,
            &json!({"until": ago(7200), "received": [], "read": [], "unacknowledged": []}),
        )
        .unwrap();
    world.post(&said_at(DIRECT, None, ASKER, "the stale line", &ago(5400)));
    world.post(&said_at(DIRECT, None, ASKER, "the recent line", &ago(600)));
    let running = world.start().await;
    world.answers(1).await;
    let turns = world.asked();
    in_order(&turns[0], &["the recent line"]);
    assert!(!turns[0].contains("the stale line"), "{}", turns[0]);
    assert_eq!(world.events("gateway_slack_catch_up_cut"), 1);
    running.stop().await;
}

#[tokio::test]
async fn the_page_limit_keeps_the_newest_lines_and_is_logged() {
    let mut world = World::new().await;
    world.config["transports"][0]["experience"] = json!("classic");
    world.start().await.stop().await;
    world.see(|chats| chats.page = Some(1));
    for line in 1..=12 {
        world.post(&said(DIRECT, None, ASKER, &format!("line {line:02}.")));
    }
    let running = world.start().await;
    world.answers(1).await;
    let turns = world.asked();
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["line 03.", "line 11.", "line 12."]);
    assert!(!turns[0].contains("line 02."), "{}", turns[0]);
    assert_eq!(world.incomplete(DIRECT), 1);
    running.stop().await;
}

#[tokio::test]
async fn a_first_start_reads_nothing() {
    let world = World::new().await;
    world.post(&said(DIRECT, None, ASKER, "before dekopon came"));
    let running = world.start().await;
    world.settled().await;
    assert!(world.asked().is_empty());
    assert!(!world.see(|chats| {
        chats
            .calls
            .iter()
            .any(|(method, _)| method == "conversations.history")
    }));
    running.stop().await;
}

#[tokio::test]
async fn lines_missed_from_several_people_become_one_turn_with_their_files() {
    for channel in [ROOM, CHANNEL] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        let mut sketch = said(channel, Some(&root), COLLEAGUE, "here is the sketch");
        sketch["files"] = json!([{"id": "F0SKETCH", "name": "sketch.txt", "mimetype": "text/plain",
            "size": 24, "url_private_download": "https://files.slack.com/f/F0SKETCH/sketch.txt"}]);
        world.post(&sketch);
        world.post(&said(channel, Some(&root), ASKER, "build what it shows"));
        world.post(&said(channel, Some(&root), STRANGER, "me too"));
        let second = world.start().await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["here is the sketch", "build what it shows"]);
        assert!(turns[0].contains("sketch.txt"), "{}", turns[0]);
        second.stop().await;
    }
}

fn with_sketch(mut message: Value) -> Value {
    message["files"] = json!([{"id": "F0SKETCH", "name": "sketch.txt", "mimetype": "text/plain",
        "size": 24, "url_private_download": "https://files.slack.com/f/F0SKETCH/sketch.txt"}]);
    message
}

#[tokio::test]
async fn a_strangers_file_is_not_attached_to_a_known_persons_turn() {
    for channel in [ROOM, PRIVATE, CHANNEL] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        world.post(&with_sketch(said(
            channel,
            Some(&root),
            STRANGER,
            "here is the sketch",
        )));
        world.post(&said(channel, Some(&root), ASKER, "build what it shows"));
        let second = world.start().await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(&turns[0], &["build what it shows"]);
        assert!(!turns[0].contains("chat-asset:"), "{channel}: {}", turns[0]);
        if channel != CHANNEL {
            assert!(!turns[0].contains("sketch"), "{channel}: {}", turns[0]);
        }
        second.stop().await;
    }
}

#[tokio::test]
async fn each_missed_file_is_named_only_with_its_own_line() {
    for channel in [ROOM, CHANNEL] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        world.post(&with_sketch(said(
            channel,
            Some(&root),
            COLLEAGUE,
            "here is the sketch",
        )));
        world.post(&said(channel, Some(&root), ASKER, "build what it shows"));
        world.post(&said(channel, Some(&root), COLLEAGUE, "and make it larger"));
        let second = world.start().await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(
            &turns[0],
            &[
                "[posted a file: sketch.txt",
                "here is the sketch",
                "build what it shows",
                "and make it larger",
                "chat-asset:",
            ],
        );
        assert_eq!(turns[0].matches("posted a file").count(), 1, "{}", turns[0]);
        second.stop().await;
    }
}

#[tokio::test]
async fn two_threads_missed_in_one_room_each_become_one_turn() {
    let mut world = World::new().await;
    world.config["routes"][0]["steering"] = json!("queue");
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    let other = said_at(ROOM, None, COLLEAGUE, "another matter", &ago(2000));
    world.post(&other);
    first.stop().await;
    let before = world.asked().len();
    for (thread, line) in [
        (root.as_str(), "one, first"),
        (root.as_str(), "one, second"),
        (ts(&other), "two, first"),
        (ts(&other), "two, second"),
    ] {
        world.post(&said(ROOM, Some(thread), ASKER, line));
    }
    world.see(|chats| chats.parked.insert(("model", "")));
    let second = world.start().await;
    world
        .until("both threads are taken up", |world| {
            world.asked().len() >= before + 2
        })
        .await;
    world.see(|chats| chats.parked.clear());
    world.answers(3).await;
    let mut turns = world.turns_since(before);
    turns.sort_by_key(|turn| turn.contains("two, second"));
    assert_eq!(turns.len(), 2, "{turns:#?}");
    in_order(&turns[0], &["one, first", "one, second"]);
    in_order(&turns[1], &["two, first", "two, second"]);
    second.stop().await;
}

#[tokio::test]
async fn every_missed_line_reaches_the_model_once_however_short_the_rooms_history_is() {
    for channel in [ROOM, PRIVATE] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        let lines: Vec<String> = (1..=30).map(|line| format!("line {line:02}.")).collect();
        for line in &lines {
            world.post(&said(channel, Some(&root), COLLEAGUE, line));
        }
        let second = world.start().await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        in_order(&turns[0], &lines);
        let more = said(channel, Some(&root), ASKER, "<@U0BOTBOT> and now");
        world.post(&more);
        world.deliver(&more);
        world.answers(3).await;
        for request in world.see(|chats| chats.asked.split_off(before)) {
            let request = json!(request).to_string();
            assert_eq!(request.matches("line 30.").count(), 1, "{request}");
        }
        second.stop().await;
    }
}

#[tokio::test]
async fn more_missed_lines_than_one_turn_takes_are_answered_by_a_second_turn() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    let before = world.asked().len();
    let lines: Vec<String> = (1..=130).map(|line| format!("line {line:03}.")).collect();
    for line in &lines {
        world.post(&said(ROOM, Some(&root), COLLEAGUE, line));
    }
    let second = world.start().await;
    world.answers(3).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 2, "{turns:#?}");
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    in_order(&turns[0], &lines[..100]);
    in_order(&turns[1], &lines[100..]);
    second.stop().await;
}

#[tokio::test]
async fn a_strangers_line_stays_after_the_missed_request_in_the_rooms_history() {
    for channel in [ROOM, PRIVATE] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let before = world.asked().len();
        world.post(&said(
            channel,
            Some(&root),
            COLLEAGUE,
            "please redo it in blue",
        ));
        world.post(&said(channel, Some(&root), STRANGER, "me too"));
        let second = world.start().await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        let more = said(channel, Some(&root), ASKER, "<@U0BOTBOT> and now");
        world.post(&more);
        world.deliver(&more);
        world.answers(3).await;
        let request = world.see(|chats| json!(chats.asked.last()).to_string());
        in_order(
            &request,
            &[
                "please redo it in blue",
                "[ message from unregistered user, ignore ]",
                "and now",
            ],
        );
        second.stop().await;
    }
}

#[tokio::test]
async fn a_turn_of_missed_lines_links_the_receipt_of_each_with_its_sender() {
    for channel in [ROOM, CHANNEL] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(channel).await;
        first.stop().await;
        let lines = [
            (COLLEAGUE, "please redo it in blue"),
            (ASKER, "and make it larger"),
        ]
        .map(|(who, text)| said(channel, Some(&root), who, text));
        for line in &lines {
            world.post(line);
        }
        let (exported, _exporting) = dekopon_test_support::ExportedSpans::install();
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        let turn = exported.find("gateway.message", &[]).unwrap();
        let linked: Vec<_> = turn
            .links
            .links
            .iter()
            .map(|link| link.span_context.span_id())
            .collect();
        for line in &lines {
            let subject = Subject::slack_user(WORKSPACE, line["user"].as_str().unwrap()).unwrap();
            let receipt = exported
                .find(
                    "transport.receive",
                    &[("message.id", ts(line)), ("subject", &subject.to_string())],
                )
                .unwrap_or_else(|| panic!("no receipt names the sender of {line}"));
            assert!(
                linked.contains(&receipt.span_context.span_id()),
                "{channel}: {line}"
            );
        }
    }
}

#[tokio::test]
async fn a_missed_stop_withdraws_what_its_sender_had_missed_before_it() {
    let mut world = World::new().await;
    world.config["transports"][0]["experience"] = json!("classic");
    world.start().await.stop().await;
    world.post(&said(DIRECT, None, ASKER, "delete the old drafts"));
    world.post(&said(DIRECT, None, ASKER, "stop"));
    let running = world.start().await;
    world.caught_up(1).await;
    assert!(world.asked().is_empty(), "{:#?}", world.asked());
    running.stop().await;
}

#[tokio::test]
async fn a_reply_missed_in_a_thread_its_asker_owns_is_answered() {
    let world = World::new().await;
    let first = world.start().await;
    let mut roots = Vec::new();
    for (count, text) in ["<@U0BOTBOT> one", "<@U0BOTBOT> two"].iter().enumerate() {
        let root = said_at(CHANNEL, None, ASKER, text, &ago(3000 - count as u64));
        world.post(&root);
        world.deliver(&root);
        world.answers(count + 1).await;
        roots.push(ts(&root).to_owned());
    }
    first.stop().await;
    let before = world.asked().len();
    world.post(&said(CHANNEL, Some(&roots[0]), ASKER, "and in blue"));
    world.post(&said(CHANNEL, Some(&roots[1]), COLLEAGUE, "nice work"));
    let second = world.start().await;
    world.caught_up(1).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["and in blue"]);
    second.stop().await;
}

#[tokio::test]
async fn a_follow_saved_without_its_chat_is_logged_and_the_rest_is_read() {
    let world = World::new().await;
    let first = world.start().await;
    world.followed(ROOM).await;
    first.stop().await;
    rusqlite::Connection::open(world.directory.path().join("state").join("state.sqlite"))
        .unwrap()
        .execute("DELETE FROM meta WHERE name LIKE 'follow-place-%'", [])
        .unwrap();
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let second = world.start().await;
    world.answers(2).await;
    assert_eq!(
        world
            .logs
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_slack_catch_up_incomplete"),
                    ("error.type", "place-unknown")
                ]
            )
            .len(),
        1,
        "{}",
        world.logs.events_text()
    );
    second.stop().await;
}

#[tokio::test]
async fn a_killed_gateway_runs_nothing_twice_and_misses_nothing() {
    let world = World::new().await;
    let first = world.start().await;
    let answered = said(DIRECT, None, ASKER, "this was answered");
    world.post(&answered);
    world.deliver(&answered);
    world.answers(1).await;
    let state = world.directory.path().join("state");
    let kept: Vec<(PathBuf, Vec<u8>)> = fs::read_dir(&state)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .map(|path| (path.clone(), fs::read(&path).unwrap()))
        .collect();
    first.stop().await;
    for (path, bytes) in kept {
        fs::write(path, bytes).unwrap();
    }
    let before = world.asked().len();
    world.post(&said(DIRECT, None, ASKER, "please redo it in blue"));
    let second = world.start().await;
    world.caught_up(1).await;
    world.answers(2).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["please redo it in blue"]);
    second.stop().await;
}

#[tokio::test]
async fn chats_missed_at_once_take_places_as_they_free_up() {
    let mut world = World::new().await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let first = world.start().await;
    let room = world.followed(ROOM).await;
    let thread = world.followed(CHANNEL).await;
    first.stop().await;
    let before = world.asked().len();
    world.post(&said(ROOM, Some(&room), ASKER, "in the room"));
    world.post(&said(CHANNEL, Some(&thread), ASKER, "in the thread"));
    world.post(&said(DIRECT, None, ASKER, "in private"));
    let second = world.start().await;
    world.caught_up(1).await;
    world.answers(5).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 3, "{turns:#?}");
    second.stop().await;
}
