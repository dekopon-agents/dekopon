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
use crate::transport::PendingDelivery;

#[path = "cut_turns.rs"]
mod cut_turns;

const SLACK_FOLDER: &str = "/slack/fixture-slack";
const WORKSPACE: &str = "T0123ABC";
const BOT: &str = "U0BOTBOT";
const ASKER: &str = "U9XYZ";
const COLLEAGUE: &str = "U8OTHER";
const THIRD: &str = "U7THIRD";
const STRANGER: &str = "U0STRANGER";
const ROOM: &str = "G0123ABC";
const CHANNEL: &str = "C0123ABC";
const PRIVATE: &str = "C0PRIVATE";
const DIRECT: &str = "D0123ABC";
const STAY: &str = "dekopon-provider-follow.stay";
const IMPORT: &str = "chat.slack.asset.import";
const INVITE: &str = "<@U0BOTBOT> answer in this thread";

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
    Probe(oneshot::Sender<PendingDelivery>),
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
    uploads: Vec<Value>,
    upload_url: String,
    acks: Vec<String>,
    line: Option<mpsc::UnboundedSender<Push>>,
    connections: usize,
    channel_became_private: bool,
    private_became_public: bool,
    asked: Vec<Vec<Value>>,
    scripted: VecDeque<AssistantTurn>,
    build_stdout: Option<std::os::fd::OwnedFd>,
    memory_stdout: Option<std::os::fd::OwnedFd>,
    block_unbind: Option<PathBuf>,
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
        let inclusive = query.get("inclusive").is_some_and(|value| value == "true");
        let mut rows: Vec<Value> = self
            .replies(channel, root)
            .into_iter()
            .filter(|reply| ts(reply) > oldest || (inclusive && ts(reply) == oldest))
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
                    "is_private": (channel == PRIVATE && !self.private_became_public)
                        || (channel == CHANNEL && self.channel_became_private)}})
            }
            "reactions.get" => {
                let message = self
                    .messages
                    .iter()
                    .find(|msg| msg["ts"] == query["timestamp"])
                    .unwrap();
                json!({"ok": true, "type": "message", "channel": query["channel"], "message": message})
            }
            "conversations.history" => self.history(query),
            "conversations.replies" => self.thread(query),
            "files.getUploadURLExternal" => {
                json!({"ok": true, "file_id": "F1", "upload_url": self.upload_url})
            }
            "files.completeUploadExternal" => {
                let upload: Value = serde_json::from_str(body).unwrap();
                let reply = json!({"ok": true, "files": upload["files"]});
                self.posts
                    .push(json!({"text": upload["initial_comment"].as_str().unwrap_or_default()}));
                self.uploads.push(upload);
                reply
            }
            "files.info" => {
                let share =
                    json!({"ts": ago(0), "thread_ts": self.uploads.last().unwrap()["thread_ts"]});
                json!({"ok": true, "file": {"shares": {"private": {DIRECT: [share]}}}})
            }
            "chat.update" => {
                let edit: Value = serde_json::from_str(body).unwrap();
                if let Some(message) = self.messages.iter_mut().find(|msg| msg["ts"] == edit["ts"])
                {
                    message["text"] = edit["text"].clone();
                    message["blocks"] = edit["blocks"].clone();
                }
                json!({"ok": true, "ts": edit["ts"]})
            }
            "chat.appendStream" | "chat.stopStream" => {
                let piece: Value = serde_json::from_str(body).unwrap();
                let message = self
                    .messages
                    .iter_mut()
                    .find(|msg| msg["ts"] == piece["ts"])
                    .unwrap();
                if let Some(more) = piece["markdown_text"].as_str() {
                    message["text"] = json!(format!("{}{more}", message["text"].as_str().unwrap()));
                }
                json!({"ok": true})
            }
            "chat.postMessage" | "chat.startStream" => {
                let post: Value = serde_json::from_str(body).unwrap();
                let channel = post["channel"].as_str().unwrap().to_ascii_uppercase();
                let mut message = said(
                    &channel,
                    post["thread_ts"].as_str(),
                    BOT,
                    post["text"]
                        .as_str()
                        .or_else(|| post["markdown_text"].as_str())
                        .unwrap_or_default(),
                );
                message["bot_id"] = json!("B0BOTBOT");
                message["blocks"] = post["blocks"].clone();
                let answer = json!({"ok": true, "channel": channel, "ts": message["ts"]});
                self.messages.push(message);
                if method == "chat.postMessage" {
                    self.posts.push(post);
                }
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
    let args = if method == "reactions.remove" {
        serde_json::from_str(&body).unwrap()
    } else {
        query.clone()
    };
    slack.chats.lock().calls.push((method.clone(), args));
    if let Some(csv) = method.strip_prefix("/files/") {
        return Response::new(Body::from(format!("{csv}\n")));
    }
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
            let (reply, posts) = {
                let mut chats = slack.chats.lock();
                let reply = chats.api(&method, &query, &body, &slack.socket);
                (reply, chats.posts.len())
            };
            if method == "chat.postMessage" {
                slack
                    .unparked("chat.postMessage.response", &posts.to_string())
                    .await;
            }
            answered(200, &reply)
        }
    }
}

impl FakeSlack {
    fn asset_command(
        &self,
        argv: &[dekopon_broker_protocol::Arg],
        assets: &[dekopon_broker_protocol::AssetRow],
        mut descriptors: Vec<std::os::fd::OwnedFd>,
        streams: dekopon_broker_protocol::StreamDescriptors,
    ) -> ResponseEnvelope {
        use dekopon_broker_protocol::{Arg, RunOutcome, Streams};
        use std::io::Write as _;

        let streams = Streams::split_from(&mut descriptors, streams).unwrap();
        let mut stdout = fs::File::from(streams.stdout);
        match (argv, assets) {
            ([Arg::Text(sub)], []) if sub == "ls" => invoked("asset.ls", json!({})),
            ([Arg::Text(sub), Arg::Asset(_)], [row]) if sub == "rm" => {
                let pending = self.chats.lock().block_unbind.take();
                if let Some(path) = pending {
                    fs::create_dir(path).unwrap();
                }
                let source = format!("chat-asset:{}", row.id);
                writeln!(stdout, "{}", json!({"removed": source})).unwrap();
                let mut reply = invoked("asset.rm", json!({"source": source}));
                let BrokerResponse::Ran {
                    outcome: RunOutcome::Invoked { removed, .. },
                } = &mut reply.response
                else {
                    panic!("expected an invocation")
                };
                removed.push(row.id);
                reply
            }
            ([Arg::Text(sub), Arg::Asset(_)], [row]) if sub == "cat" => {
                let mut file = fs::File::from(descriptors.pop().unwrap());
                std::io::copy(&mut file, &mut stdout).unwrap();
                invoked(
                    "asset.cat",
                    json!({"source": format!("chat-asset:{}", row.id)}),
                )
            }
            _ => panic!("unexpected asset command {argv:?}"),
        }
    }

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
        let (turn, scripted) = {
            let mut chats = self.chats.lock();
            chats.asked.push(messages);
            (chats.asked.len(), chats.scripted.pop_front())
        };
        let reply = match scripted {
            Some(reply) => {
                self.unparked("scripted", "").await;
                reply
            }
            None => {
                self.unparked("model", "").await;
                if let Some(Refusal::Once(error)) = self.chats.lock().refused.remove(&("model", ""))
                {
                    return answered(401, &json!({"error": {"message": error}}));
                }
                answer(&format!("answer {turn}"))
            }
        };
        if request["stream"] == true {
            let events = super::failover::answer_events(reply.content.as_deref().unwrap());
            let partial = futures_util::stream::once(async { Ok::<_, std::io::Error>(events) });
            return Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(
                    partial.chain(futures_util::stream::pending()),
                ))
                .unwrap();
        }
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
            let mut probe: Option<oneshot::Sender<PendingDelivery>> = None;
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
                        Some(Push::Probe(reply)) => {
                            probe = Some(reply);
                            socket.send(Message::text(crate::transport::slack::DELIVERY_PROBE)).await.unwrap();
                        }
                        Some(Push::Drop) | None => break,
                    },
                    frame = socket.next() => match frame {
                        Some(Ok(Message::Text(text))) => {
                            let ack: Value = serde_json::from_str(&text).unwrap();
                            let id = ack["envelope_id"].as_str().unwrap().to_owned();
                            self.chats.lock().acks.push(id);
                        }
                        Some(Ok(Message::Binary(bytes))) => {
                            let pending = serde_json::from_slice(&bytes).unwrap();
                            probe.take().unwrap().send(pending).unwrap();
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    },
                }
            }
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Grant {
    Nothing,
    Memory,
    Assets,
    Follow,
    Repeat,
    PicturesWithPost,
    PicturesOnly,
}

impl Grant {
    fn words(self) -> Vec<String> {
        match self {
            Self::Nothing | Self::Repeat => Vec::new(),
            Self::Memory => vec!["memory".to_owned()],
            Self::Assets => vec!["asset".to_owned(), "chat".to_owned()],
            Self::Follow => vec!["follow".to_owned()],
            Self::PicturesOnly => vec!["gpt-image".to_owned()],
            Self::PicturesWithPost => {
                vec!["gpt-image".to_owned(), "chat".to_owned()]
            }
        }
    }

    fn memories(self) -> Vec<dekopon_broker_protocol::OpenMemory> {
        if self == Self::Memory {
            vec![dekopon_broker_protocol::OpenMemory {
                name: "house".parse().unwrap(),
                about: "house notes".to_owned(),
                access: dekopon_broker_protocol::StorageAccess::ReadOnly,
            }]
        } else {
            Vec::new()
        }
    }
}

fn import_proposal(argv: &[dekopon_broker_protocol::Arg]) -> ResponseEnvelope {
    use dekopon_broker_protocol::Arg::Text;
    let [Text(service), Text(action), Text(timestamp), Text(file)] = argv else {
        panic!("unexpected chat command {argv:?}");
    };
    assert_eq!((service.as_str(), action.as_str()), ("slack", "import"));
    invoked(IMPORT, json!({"message_ts": timestamp, "file_id": file}))
}

fn brokered(directory: &Path, grant: Grant, slack: Arc<FakeSlack>) -> BrokerFixture {
    let mut run = VecDeque::new();
    let pictures = grant == Grant::PicturesWithPost || grant == Grant::PicturesOnly;
    BrokerFixture::scripted(directory, move |request, mut descriptors| {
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
                        match grant {
                            Grant::Nothing => vec![capability("cli-probe.upper")],
                            Grant::Memory => vec![capability("memory.read")],
                            Grant::Assets => vec![
                                capability("asset.ls"),
                                capability("asset.rm"),
                                capability("asset.cat"),
                                capability(IMPORT),
                            ],
                            Grant::Follow => vec![capability(STAY)],
                            Grant::Repeat => vec![
                                capability("gateway-actions.repeat"),
                                capability("gateway-actions.schedule-wake"),
                                capability(crate::wake::DELIVER_WAKE_CAPABILITY),
                            ],
                            Grant::PicturesOnly => {
                                vec![capability("gpt-image.edit"), capability("gpt-image.send")]
                            }
                            Grant::PicturesWithPost => vec![
                                capability("gpt-image.edit"),
                                capability("gpt-image.send"),
                                capability("chat.slack.message.post"),
                            ],
                        },
                        grant.words(),
                        BTreeMap::new(),
                        who.map(|who| {
                            let name = if who.contains(&ASKER.to_ascii_lowercase()) {
                                "alice"
                            } else if who.contains(&THIRD.to_ascii_lowercase()) {
                                "carol"
                            } else {
                                "bob"
                            };
                            name.parse().unwrap()
                        }),
                    )
                    .with_memories(grant.memories()),
                }
            }
            BrokerRequest::ManageSpools { .. } => ResponseEnvelope::error(
                dekopon_broker_protocol::ERROR_STORAGE_ABSENT,
                "no workspace is stored",
            ),
            BrokerRequest::Invoke { invocation, .. }
                if grant == Grant::Repeat
                    && matches!(
                        invocation.capability.as_str(),
                        "gateway-actions.repeat"
                            | "gateway-actions.schedule-wake"
                            | crate::wake::DELIVER_WAKE_CAPABILITY
                    ) =>
            {
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new())
            }
            BrokerRequest::Run { word, streams, .. } if word == "build" || word == "memory" => {
                let streams =
                    dekopon_broker_protocol::Streams::split_from(&mut descriptors, *streams)
                        .unwrap();
                let mut chats = slack.chats.lock();
                if word == "build" {
                    chats.build_stdout = Some(streams.stdout);
                } else if chats.parked.contains(&("memory", "")) {
                    chats.memory_stdout = Some(streams.stdout);
                }
                rendered("", "", 0)
            }
            BrokerRequest::Run {
                word,
                argv,
                streams,
                assets,
                ..
            } if grant == Grant::Assets && word == "asset" => {
                slack.asset_command(argv, assets, descriptors, *streams)
            }
            BrokerRequest::Run { word, argv, .. } if grant == Grant::Assets && word == "chat" => {
                import_proposal(argv)
            }
            BrokerRequest::Run { word, .. }
                if grant == Grant::PicturesWithPost && word == "chat" =>
            {
                super::reply_attachments::post_proposal("bars")
            }
            BrokerRequest::Run { argv, .. }
                if pictures
                    && argv.contains(&dekopon_broker_protocol::Arg::Text("send".into())) =>
            {
                run.extend([
                    plain_response(invoked("gpt-image.send", json!({}))),
                    queued_response(1),
                ]);
                return dekopon_test_support::next_broker_reply(request, &mut run);
            }
            BrokerRequest::Run { .. }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::WouldPass { .. } => {
                if run.is_empty() && pictures {
                    run.extend([
                        plain_response(invoked("gpt-image.edit", json!({}))),
                        asset_response(b"\x89PNG\r\n\x1a\nbars", "image/png"),
                    ]);
                } else if run.is_empty() {
                    run.extend([
                        (invoked(STAY, json!({})), Vec::new()),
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
        stopped(self.task).await;
    }
}

#[derive(Clone, Copy, Debug)]
enum End {
    Kill,
    Stop,
}

enum Gateway {
    Child(GatewayChild),
    Here(Running),
}

impl Gateway {
    async fn end(self) {
        match self {
            Self::Here(running) => running.stop().await,
            Self::Child(child) => {
                use std::os::unix::process::ExitStatusExt as _;
                assert_eq!(child.terminate().unwrap().signal(), Some(9));
            }
        }
    }
}

async fn stopped(task: tokio::task::JoinHandle<Result<(), crate::GatewaydError>>) {
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the gateway stops")
        .unwrap()
        .expect("the gateway ends as asked");
}

struct World {
    directory: tempfile::TempDir,
    slack: Arc<FakeSlack>,
    config: Value,
    logs: CaptureLayer,
    broker: BrokerFixture,
    _guard: tracing::subscriber::DefaultGuard,
}

impl World {
    async fn new() -> Self {
        Self::granted(Grant::Follow).await
    }

    async fn granted(grant: Grant) -> Self {
        let (logs, guard) = capture_spans();
        let directory = catalog_root();
        let sockets = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let slack = Arc::new(FakeSlack {
            chats: Mutex::new(Chats {
                upload_url: format!("{base}/upload"),
                ..Default::default()
            }),
            changed: Notify::new(),
            socket: format!("ws://{}", sockets.local_addr().unwrap()),
        });
        tokio::spawn(Arc::clone(&slack).serve_sockets(sockets));
        let service = axum::Router::new()
            .fallback(fake_http)
            .with_state(Arc::clone(&slack));
        tokio::spawn(async move { axum::serve(http, service).await.unwrap() });
        let broker = brokered(directory.path(), grant, Arc::clone(&slack));
        let mut config = document(directory.path());
        config["broker"]["serverUid"] = json!(crate::current_uid());
        config["transports"] = json!([{"name": "fixture-slack", "kind": "slackSocketMode",
            "appTokenEnv": "CARGO_PKG_NAME", "botTokenEnv": "CARGO_PKG_VERSION", "endpoint": base}]);
        config["models"]["local-qwen"]["endpoint"] = json!(format!("{base}/v1"));
        config["models"]["local-qwen"]["stream"] = json!(false);
        config["routes"] = json!({(SLACK_FOLDER): {
            "agent": "reviewer", "memory": {"mode": "persistent", "summaries": "off"}
        }});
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
            broker,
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
        self.boot_waiting_for(Duration::ZERO)
    }

    fn boot_waiting_for(&self, quiet_wait: Duration) -> Running {
        self.boot_with_pause(quiet_wait, None)
    }

    fn boot_with_pause(&self, quiet_wait: Duration, pause: Option<Arc<ResumePause>>) -> Running {
        let path = write_config(self.directory.path(), &self.config);
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let stop = futures_util::stream::once(async { stopped.await.unwrap() });
            let run = crate::run(&path, stop, quiet_wait, 32);
            match pause {
                Some(pause) => BEFORE_RESUME.scope(pause, run).await,
                None => run.await,
            }
        });
        Running { stop, task }
    }

    async fn start_child(&self) -> GatewayChild {
        let before = self.see(|chats| chats.connections);
        let path = write_config(self.directory.path(), &self.config);
        let child = GatewayChild::start(path);
        self.connected(before + 1).await;
        child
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

    async fn begin(&self, how: End) -> Gateway {
        match how {
            End::Kill => Gateway::Child(self.start_child().await),
            End::Stop => Gateway::Here(self.start().await),
        }
    }

    fn events(&self, name: &str) -> usize {
        self.logs
            .events_where("dekopon_gatewayd", &[("message", name)])
            .len()
    }

    fn incomplete(&self, channel: &str) -> usize {
        self.logs
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("message", "gateway.slack.catchup.read.failed"),
                    ("channel", channel),
                ],
            )
            .len()
    }

    async fn wait_for_catchup_reports(&self, times: usize) {
        self.until("the read is over", |world| {
            world.events("gateway.slack.catchup") >= times
        })
        .await;
    }

    async fn caught_up(&self, times: usize) {
        self.wait_for_catchup_reports(times).await;
        self.settled().await;
    }

    async fn dispatched_while_parked(&self, times: usize) {
        self.wait_for_catchup_reports(times).await;
        self.wait_for_delivery(|pending| pending.chats == 0).await;
    }

    async fn settled(&self) {
        self.wait_for_delivery(|pending| *pending == PendingDelivery::default())
            .await;
    }

    async fn wait_for_delivery(&self, done: impl Fn(&PendingDelivery) -> bool) {
        let mut last = None;
        let wait = async {
            loop {
                // A probe follows earlier frames and released chats through the same dispatch queue.
                let (reply, probe) = oneshot::channel();
                self.see(|chats| {
                    chats
                        .line
                        .as_ref()
                        .unwrap()
                        .send(Push::Probe(reply))
                        .unwrap()
                });
                let pending = probe.await.expect("the gateway answers the probe");
                if done(&pending) {
                    return;
                }
                last = Some(pending);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        if let Err(error) = tokio::time::timeout(Duration::from_secs(20), wait).await {
            panic!(
                "delivery stalled ({error}): {last:?}, parked: {:?}, posts: {:#?}\n{}",
                self.see(|chats| chats.parked.clone()),
                self.see(|chats| chats.posts.clone()),
                self.logs.events_text()
            );
        }
    }

    async fn observation_window(&self) {
        tokio::time::sleep(Duration::from_millis(400)).await;
    }

    fn post(&self, message: &Value) {
        self.see(|chats| chats.messages.push(message.clone()));
    }

    fn deliver(&self, message: &Value) {
        let channel = message["channel"].as_str().unwrap();
        let mut event = message.clone();
        if event["channel_type"].is_null() {
            event["channel_type"] = json!(match channel {
                ROOM => "mpim",
                DIRECT => "im",
                PRIVATE => "group",
                _ => "channel",
            });
        }
        if channel == CHANNEL && message["text"].as_str().unwrap().contains("<@U0BOTBOT>") {
            event["type"] = json!("app_mention");
            event.as_object_mut().unwrap().remove("channel_type");
        }
        self.send_event(ts(message), event);
    }

    fn send_event(&self, id: &str, event: Value) {
        let mut frame = events_envelope(id, event);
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
        self.wait_for_posts(count).await;
        self.settled().await;
        self.assert_answers(count);
    }

    async fn answers_during_work(&self, count: usize) {
        self.wait_for_posts(count).await;
        self.observation_window().await;
        self.assert_answers(count);
    }

    async fn wait_for_posts(&self, count: usize) {
        self.until(&format!("{count} answers are posted"), |world| {
            world.see(|chats| chats.posts.len()) >= count
        })
        .await;
    }

    fn assert_answers(&self, count: usize) {
        assert_eq!(
            self.see(|chats| chats.posts.len()),
            count,
            "unexpected number of Slack posts: {:#?}\n{:#?}",
            self.asked(),
            self.see(|chats| chats.posts.clone())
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

    async fn seed_direct(&self) -> String {
        let root = said_at(DIRECT, None, ASKER, "the release", &ago(3000));
        let posts = self.see(|chats| chats.posts.len());
        self.post(&root);
        self.deliver(&root);
        self.answers(posts + 1).await;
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
        world.wait_for_catchup_reports(2).await;
        world.answers(2).await;
        let turns = world.turns_since(before);
        assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
        in_order(
            &turns[0],
            &[
                "[gateway: Slack couldn't reach me until",
                " UTC]",
                "please redo it in blue",
            ],
        );
        assert_eq!(world.see(|chats| chats.posts[1]["thread_ts"].clone()), root);
        second.stop().await;
    }
}

#[tokio::test]
async fn slack_shutdown_releases_the_store_when_a_progress_post_outlasts_grace() {
    let mut world = World::new().await;
    world.config["shutdownGraceMs"] = json!(250);
    let first = world.start().await;
    world.seed_direct().await;
    world.see(|chats| chats.parked.insert(("chat.postMessage", "")));
    let request = said(DIRECT, None, ASKER, "hold this answer");
    world.post(&request);
    world.deliver(&request);
    world
        .until("the second post is in flight", |world| {
            world.see(|chats| {
                chats
                    .calls
                    .iter()
                    .filter(|(method, _)| method == "chat.postMessage")
                    .count()
                    == 2
            })
        })
        .await;
    first.stop().await;
    assert_eq!(world.events("gateway.turns.abandoned"), 1);
    let mut next = world.boot();
    tokio::select! {
        result = &mut next.task => panic!("gateway stopped before Slack connected: {result:?}"),
        () = world.connected(2) => {}
    }
    world.see(|chats| chats.parked.clear());
    world.caught_up(2).await;
    let restored = world.see(|chats| json!(chats.asked.last().unwrap()).to_string());
    in_order(
        &restored,
        &["hold this answer", "go on with the request above"],
    );
    next.stop().await;
}

#[tokio::test]
async fn a_missed_direct_message_is_answered_by_the_next_gateway() {
    let world = World::new().await;
    let first = world.start().await;
    world.seed_direct().await;
    first.stop().await;
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    let running = world.start().await;
    world.answers(2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["are you there"]);
    running.stop().await;
}

#[derive(Clone, Copy)]
enum Loss {
    Dropped,
    Refreshed,
}

impl World {
    async fn lose_connection(&self, loss: Loss, meanwhile: &[Value]) {
        self.disconnect(loss).await;
        for message in meanwhile {
            self.post(message);
        }
        self.see(|chats| chats.parked.remove(&("apps.connections.open", "")));
    }

    async fn disconnect(&self, loss: Loss) {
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
    }
}

#[tokio::test]
async fn a_message_missed_while_the_connection_was_lost_is_answered_without_a_restart() {
    for (loss, stored) in [
        (Loss::Dropped, true),
        (Loss::Dropped, false),
        (Loss::Refreshed, true),
        (Loss::Refreshed, false),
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
                DIRECT => world.seed_direct().await,
                _ => world.followed(channel).await,
            };
            let posts = world.see(|chats| chats.posts.len());
            let before = world.asked().len();
            let missed = said(channel, Some(&root), ASKER, "please redo it in blue");
            world.lose_connection(loss, &[missed]).await;
            world.wait_for_catchup_reports(2).await;
            world.answers(posts + 1).await;
            let turns = world.turns_since(before);
            assert_eq!(turns.len(), 1, "{channel}: {turns:#?}");
            in_order(&turns[0], &["please redo it in blue"]);
            running.stop().await;
        }
    }
}

#[tokio::test]
async fn a_first_start_reads_nothing() {
    let world = World::new().await;
    world.post(&said(DIRECT, None, ASKER, "before dekopon came"));
    let running = world.start().await;
    world.settled().await;
    assert!(world.asked().is_empty());
    assert!(!world.see(|chats| {
        chats.calls.iter().any(|(method, _)| {
            matches!(
                method.as_str(),
                "conversations.history" | "conversations.replies"
            )
        })
    }));
    assert_eq!(world.events("gateway.slack.catchup"), 1);
    running.stop().await;
}

#[tokio::test]
async fn a_missed_stop_withdraws_what_its_sender_had_missed_before_it() {
    let world = World::new().await;
    let first = world.start().await;
    world.seed_direct().await;
    first.stop().await;
    world.post(&said(DIRECT, None, ASKER, "delete the old drafts"));
    world.post(&said(DIRECT, None, ASKER, "stop"));
    let running = world.start().await;
    world.caught_up(2).await;
    assert!(world.turns_since(1).is_empty(), "{:#?}", world.asked());
    running.stop().await;
}

#[tokio::test]
async fn a_reply_missed_in_a_thread_its_asker_owns_is_answered() {
    let world = World::granted(Grant::Nothing).await;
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
    world.caught_up(2).await;
    world.assert_answers(3);
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["and in blue"]);
    second.stop().await;
}

#[tokio::test]
async fn a_held_live_tag_leads_the_readback_in_one_turn_and_a_late_retry_is_ignored() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(CHANNEL).await;
    first.stop().await;
    let missed = said(CHANNEL, Some(&root), COLLEAGUE, "use the blue version");
    let other = said(CHANNEL, Some(&root), THIRD, "keep the heading");
    world.post(&missed);
    world.post(&other);
    world.see(|chats| chats.parked.insert(("conversations.replies", CHANNEL)));
    let second = world.start().await;
    let live = said(CHANNEL, Some(&root), ASKER, "<@U0BOTBOT> apply those edits");
    world.post(&live);
    world.deliver(&live);
    world.acknowledged(&live).await;
    assert_eq!(world.asked().len(), 1);
    world.see(|chats| chats.parked.clear());
    world.answers(2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 1);
    in_order(
        &turns[0],
        &[
            "Slack couldn't reach me until",
            "use the blue version",
            "keep the heading",
            "apply those edits",
        ],
    );
    assert_eq!(turns[0].matches("Slack couldn't reach me until").count(), 1);
    world.deliver(&missed);
    world.acknowledged(&missed).await;
    world.answers(2).await;
    second.stop().await;
    let third = world.start().await;
    world.caught_up(3).await;
    world.deliver(&missed);
    world.answers(2).await;
    assert_eq!(world.turns_since(1).len(), 1);
    third.stop().await;
}

#[tokio::test]
async fn a_missed_request_leads_over_earlier_lines_from_two_other_speakers() {
    let mut world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    drop(world.broker.recorded());

    for (who, text) in [
        (ASKER, "use the blue version"),
        (COLLEAGUE, "keep the heading"),
        (THIRD, "<@U0BOTBOT> apply those edits"),
    ] {
        world.post(&said(ROOM, Some(&root), who, text));
    }
    let second = world.start().await;
    world.answers(2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].matches(" UTC]").count(), 3);
    in_order(
        &turns[0],
        &[
            "Slack couldn't reach me until",
            "use the blue version",
            "keep the heading",
            "apply those edits",
        ],
    );
    let requester = world.broker.recorded().into_iter().find_map(|request| {
        let BrokerRequest::Capabilities { attestation, .. } = request.request else {
            return None;
        };
        attestation.map(|attestation| attestation.subjects.name().canonical())
    });
    assert_eq!(
        requester.as_deref(),
        Some("drn:slack:user:t0123abc:u7third")
    );
    second.stop().await;
}

#[tokio::test]
async fn an_old_direct_thread_is_read_behind_newer_posts() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.seed_direct().await;
    let newer = said(DIRECT, None, ASKER, "a second subject");
    world.post(&newer);
    world.deliver(&newer);
    world.answers(2).await;
    first.stop().await;
    world.post(&said(
        DIRECT,
        Some(&root),
        ASKER,
        "return to the first subject",
    ));
    let second = world.start().await;
    world.answers(3).await;
    let request = world.turns_since(2);
    assert_eq!(request.len(), 1);
    in_order(
        &request[0],
        &[
            "Slack couldn't reach me until",
            "return to the first subject",
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn a_live_stop_withdraws_the_senders_request_still_in_the_read() {
    let world = World::new().await;
    let first = world.start().await;
    world.seed_direct().await;
    first.stop().await;
    world.post(&said(DIRECT, None, ASKER, "cancel this operation"));
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    let running = world.start().await;
    let stop = said(DIRECT, None, ASKER, "stop");
    world.post(&stop);
    world.deliver(&stop);
    world.acknowledged(&stop).await;
    world.see(|chats| chats.parked.clear());
    world.caught_up(2).await;
    assert!(world.turns_since(1).is_empty(), "{:#?}", world.asked());
    running.stop().await;
}

#[tokio::test]
async fn a_dm_stop_withdrawing_a_message_names_running_work_only_when_live() {
    for (live, working) in [(false, true), (true, false), (true, true)] {
        let world = World::new().await;
        let running = world.start().await;
        let root = world.seed_direct().await;
        if working {
            world.see(|chats| chats.parked.insert(("model", "")));
            let work = said(DIRECT, Some(&root), ASKER, "review the draft");
            world.post(&work);
            world.deliver(&work);
            world
                .until("the turn is running", |world| world.asked().len() == 2)
                .await;
        }
        world.disconnect(Loss::Dropped).await;
        world.post(&said(DIRECT, None, ASKER, "send the draft"));
        let stop = said(DIRECT, None, ASKER, "stop");
        world.post(&stop);
        world.see(|chats| {
            chats.parked.insert(("conversations.history", DIRECT));
            chats.parked.remove(&("apps.connections.open", ""));
        });
        world.connected(2).await;
        if live {
            world.deliver(&stop);
            world.acknowledged(&stop).await;
        }
        world.see(|chats| chats.parked.remove(&("conversations.history", DIRECT)));
        world.caught_up(2).await;
        assert_eq!(world.asked().len(), 1 + usize::from(working));
        assert_eq!(
            world.events("gateway.turn.stop.requested"),
            usize::from(working)
        );
        world.see(|chats| {
            let replies: Vec<_> = chats
                .posts
                .iter()
                .filter(|post| post["thread_ts"] == ts(&stop))
                .map(|post| post["text"].as_str().unwrap())
                .collect();
            if live && working {
                assert_eq!(
                    replies,
                    ["Stopped 1 answer:\n• \"review the draft\"\nAnything I already did was not undone."]
                );
            } else {
                assert!(replies.is_empty(), "{replies:?}");
            }
        });
        running.stop().await;
    }
}

#[tokio::test]
async fn two_marked_group_threads_each_get_a_turn() {
    let world = World::new().await;
    let first = world.start().await;
    let one = world.followed(ROOM).await;
    let two = said_at(ROOM, None, ASKER, "other draft", &ago(2000));
    world.post(&two);
    let tag = said(ROOM, Some(ts(&two)), ASKER, INVITE);
    world.post(&tag);
    world.deliver(&tag);
    world.answers(2).await;
    first.stop().await;
    world.post(&said(ROOM, Some(&one), COLLEAGUE, "one distinct question"));
    world.post(&said(
        ROOM,
        Some(ts(&two)),
        COLLEAGUE,
        "two distinct question",
    ));
    let second = world.start().await;
    world.answers(4).await;
    let mut turns = world.turns_since(2);
    assert_eq!(turns.len(), 2);
    turns.sort_by_key(|turn| turn.contains("two distinct question"));
    in_order(&turns[0], &["one distinct question"]);
    in_order(&turns[1], &["two distinct question"]);
    second.stop().await;
}

#[tokio::test]
async fn a_long_readback_reaches_the_model_once_per_line_in_shared_history() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["memory"]["maxTurns"] = json!(2);
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    let lines: Vec<_> = (1..=30)
        .map(|line| format!("draft detail {line:02}."))
        .collect();
    for line in &lines {
        world.post(&said(ROOM, Some(&root), COLLEAGUE, line));
    }
    let second = world.start().await;
    world.answers(2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 1);
    in_order(
        &turns[0],
        &lines.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    for line in &lines {
        assert_eq!(turns[0].matches(line).count(), 1, "{line}");
    }
    second.stop().await;
}

#[tokio::test]
async fn refused_slack_reads_are_retried_per_chat_and_do_not_block_live_messages() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(CHANNEL).await;
    world.seed_direct().await;
    first.stop().await;
    world.see(|chats| {
        chats.refused.insert(
            ("conversations.replies", CHANNEL),
            Refusal::Error("missing_scope"),
        );
        chats.refused.insert(
            ("conversations.history", DIRECT),
            Refusal::Once("internal_error"),
        );
    });
    world.post(&said(
        CHANNEL,
        Some(&root),
        COLLEAGUE,
        "read access refused",
    ));
    world.post(&said(DIRECT, None, ASKER, "read access recovered"));
    let second = world.start().await;
    let live = said(
        CHANNEL,
        Some(&root),
        ASKER,
        "<@U0BOTBOT> live after refusal",
    );
    world.deliver(&live);
    world.caught_up(2).await;
    assert_eq!(world.incomplete(CHANNEL), 1);
    assert_eq!(world.incomplete(DIRECT), 0);
    world.answers(4).await;
    let turns = world.turns_since(2).join("\n");
    assert!(turns.contains("read access recovered") && turns.contains("live after refusal"));
    assert!(!turns.contains("read access refused"));
    for (method, channel) in [
        ("conversations.history", DIRECT),
        ("conversations.replies", CHANNEL),
    ] {
        assert_eq!(
            world.see(|chat| chat
                .calls
                .iter()
                .filter(|(name, query)| name == method && query["channel"] == channel)
                .count()),
            2
        );
    }
    second.stop().await;
}

#[tokio::test]
async fn a_paused_replies_method_leaves_history_free_to_finish_another_chat() {
    let world = World::new().await;
    let first = world.start().await;
    let direct = world.seed_direct().await;
    let root = world.followed(CHANNEL).await;
    first.stop().await;
    world.see(|chats| {
        chats
            .messages
            .retain(|message| message["thread_ts"] != direct);
        chats.refused.insert(
            ("conversations.replies", CHANNEL),
            Refusal::RateLimited { seconds: 2 },
        )
    });
    world.post(&said(
        CHANNEL,
        Some(&root),
        COLLEAGUE,
        "read this thread after the pause",
    ));
    world.post(&said(DIRECT, None, ASKER, "read this meanwhile"));
    let second = world.start().await;
    world.answers_during_work(3).await;
    assert!(world.turns_since(2)[0].contains("read this meanwhile"));
    world.see(|chats| chats.refused.clear());
    world.answers(4).await;
    assert!(world.turns_since(3)[0].contains("read this thread after the pause"));
    assert_eq!(world.incomplete(CHANNEL), 0);
    second.stop().await;
}

#[tokio::test]
async fn a_stopped_look_leaves_its_mark_for_the_next_gateway() {
    let world = World::new().await;
    let first = world.start().await;
    world.seed_direct().await;
    first.stop().await;
    world.post(&said(DIRECT, None, ASKER, "still waiting to be read"));
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    let second = world.start().await;
    world
        .until("catch-up reaches the parked read", |world| {
            world.see(|chats| {
                chats
                    .calls
                    .iter()
                    .any(|(method, _)| method == "conversations.history")
            })
        })
        .await;
    second.stop().await;
    world.see(|chats| chats.parked.clear());
    let third = world.start().await;
    world.answers(2).await;
    assert_eq!(world.turns_since(1).len(), 1);
    in_order(
        &world.turns_since(1)[0],
        &["Slack couldn't reach me until", "still waiting to be read"],
    );
    third.stop().await;
}

#[tokio::test]
async fn a_waiting_slack_request_and_followed_line_survive_shutdown_and_sigkill() {
    for how in [End::Stop, End::Kill] {
        let mut world = World::new().await;
        world.config["routes"][SLACK_FOLDER]["steering"] = json!("queue");
        let first = world.begin(how).await;
        let root = world.followed(ROOM).await;
        world.see(|chat| chat.parked.insert(("model", "")));
        let cut = said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> this turn may be cut");
        world.post(&cut);
        world.deliver(&cut);
        world
            .until("the first model call is parked", |world| {
                world.asked().len() == 2
            })
            .await;
        let waiting = said(
            ROOM,
            Some(&root),
            COLLEAGUE,
            "<@U0BOTBOT> answer what was queued",
        );
        let followed = said(ROOM, Some(&root), ASKER, "carry this detail too");
        for line in [&waiting, &followed] {
            world.post(line);
            world.deliver(line);
            world.acknowledged(line).await;
        }
        world.observation_window().await;
        first.end().await;
        world.see(|chat| chat.parked.clear());
        let second = world.start().await;
        world.answers(4).await;
        let turns = world.turns_since(2);
        assert_eq!(turns.len(), 2, "{turns:#?}");
        assert!(turns[0].contains("[gateway: go on with the request above."));
        assert!(!turns[0].contains("answer what was queued"));
        assert!(turns[1].contains("answer what was queued"));
        assert_eq!(turns.concat().matches("carry this detail too").count(), 1);
        let posts = world.see(|chats| chats.posts.clone());
        assert!(
            posts
                .iter()
                .all(|post| !post["text"].as_str().unwrap().starts_with("Stopped."))
        );
        second.stop().await;
    }
}

#[tokio::test]
async fn old_marks_are_removed_without_changing_the_store_schema() {
    let world = World::new().await;
    let first = world.start().await;
    let stale = said_at(DIRECT, None, ASKER, "initial request", &ago(25 * 60 * 60));
    world.post(&stale);
    world.deliver(&stale);
    world.answers(1).await;
    first.stop().await;
    let store = durable_store(world.directory.path());
    let saved: Value = store
        .read_meta("slack-marks/fixture-slack")
        .unwrap()
        .unwrap();
    assert!(saved["chats"].get(DIRECT).is_some());
    drop(store);
    let path = world.directory.path().join("state").join("state.sqlite");
    let prior = crate::store::testing::acquire_with(
        &crate::store::DurableSettings {
            path,
            sync: crate::store::SyncMode::Normal,
        },
        crate::store::testing::STEPS,
    )
    .expect("the same schema opens the catch-up store");
    assert!(prior.report.migration.is_none());
    assert_eq!(prior.report.schema, crate::store::SchemaVersion::CURRENT);
    prior.store.restore(SystemTime::now()).unwrap();
    drop(prior);
    world.post(&said(DIRECT, None, ASKER, "outside any mark"));
    let second = world.start().await;
    world.caught_up(2).await;
    assert!(world.turns_since(1).is_empty());
    second.stop().await;
    let store = durable_store(world.directory.path());
    let saved: Value = store
        .read_meta("slack-marks/fixture-slack")
        .unwrap()
        .unwrap();
    assert!(saved["chats"].get(DIRECT).is_none());
}

impl World {
    async fn restart_parked(
        &self,
        method: &'static str,
        channel: &'static str,
        root: &str,
    ) -> Running {
        let before = self.see(|chats| {
            chats.parked.insert((method, channel));
            chats.calls.len()
        });
        // The HTTP timeout and the live wait must start at the same instant.
        tokio::time::pause();
        let running = self.boot();
        yield_until("catch-up reaches the parked read", || {
            self.see(|chats| {
                chats.calls[before..]
                    .iter()
                    .any(|(name, query)| name == method && query["channel"] == channel)
            })
        })
        .await;
        assert!(
            self.see(|chats| chats.calls[before..].iter().any(|(name, query)| {
                name == "conversations.replies"
                    && query["channel"] == channel
                    && query["ts"] == root
            }))
        );
        running
    }

    async fn await_ack(&self, id: &str) {
        yield_until("the gateway acknowledges the envelope", || {
            self.see(|chats| chats.acks.iter().any(|ack| ack == id))
        })
        .await;
    }

    async fn socket_round_trip(&self, id: &str) {
        self.send_event(id, json!({"type": "user_typing"}));
        self.await_ack(id).await;
    }

    async fn wait_out_live_deadline(&self, answered: usize) {
        // The Slack reader acknowledges before admission, but reads the next frame only after it.
        self.socket_round_trip("admitted").await;
        let tick = Duration::from_millis(1);
        tokio::time::advance(Duration::from_secs(30) - tick).await;
        self.socket_round_trip("still-held").await;
        assert_eq!(self.events("gateway.slack.catchup.abandoned"), 0);
        assert_eq!(self.events("gateway.slack.catchup"), 1);
        assert_eq!(self.asked().len(), answered);
        assert_eq!(self.see(|chats| chats.posts.len()), answered);

        tokio::time::advance(2 * tick).await;
        tokio::time::resume();
        let posted = self.until("the live message is answered", |world| {
            world.see(|chats| chats.posts.len() > answered)
        });
        tokio::time::timeout(Duration::from_secs(5), posted)
            .await
            .expect("the live message runs after the wait expires");
        self.see(|chats| chats.parked.clear());
        self.answers(answered + 1).await;
        assert_eq!(self.events("gateway.slack.catchup.abandoned"), 1);
        assert_eq!(self.events("gateway.slack.catchup.retry"), 0);
        assert_eq!(self.events("gateway.slack.catchup.read.failed"), 0);
        assert_eq!(self.see(|chats| chats.connections), 2);
    }
}

#[tokio::test]
async fn a_live_message_waits_thirty_seconds_for_a_stuck_look_then_opens_the_chat() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(CHANNEL).await;
    first.stop().await;
    world.post(&said(
        CHANNEL,
        Some(&root),
        COLLEAGUE,
        "an older question still in Slack",
    ));
    let second = world
        .restart_parked("conversations.replies", CHANNEL, &root)
        .await;
    let live = said(
        CHANNEL,
        Some(&root),
        ASKER,
        "<@U0BOTBOT> proceed from this live request",
    );
    let since = Instant::now();
    world.deliver(&live);
    world.await_ack(ts(&live)).await;
    assert!(since.elapsed() < Duration::from_secs(5));
    let unrelated = said(CHANNEL, None, ASKER, "<@U0BOTBOT> a different thread");
    world.deliver(&unrelated);
    yield_until("the other thread is answered", || {
        world.see(|chats| chats.posts.len() >= 2)
    })
    .await;
    assert!(world.turns_since(1)[0].contains("a different thread"));
    world.wait_out_live_deadline(2).await;
    let turns = world.turns_since(1).join("\n");
    assert!(turns.contains("proceed from this live request"));
    assert!(!turns.contains("an older question still in Slack"));
    second.stop().await;
}

#[tokio::test]
async fn queued_tags_survive_restart_in_an_old_channel_thread() {
    queued_tags_in_an_old_thread(CHANNEL, Delivery::InOrder).await;
}

#[tokio::test]
async fn queued_tags_survive_restart_under_a_root_outside_direct_history() {
    queued_tags_in_an_old_thread(DIRECT, Delivery::InOrder).await;
}

#[tokio::test]
async fn restart_does_not_revive_a_tag_cancelled_by_its_sender() {
    queued_tags_in_an_old_thread(CHANNEL, Delivery::StopSecond).await;
}

#[tokio::test]
async fn restart_recovers_an_earlier_tag_delivered_after_reconnect() {
    for channel in [CHANNEL, DIRECT] {
        queued_tags_in_an_old_thread(channel, Delivery::Reversed).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    InOrder,
    Reversed,
    StopSecond,
}

async fn queued_tags_in_an_old_thread(channel: &str, delivery: Delivery) {
    let mut world = World::new().await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let first = world.start().await;
    let idle = said_at(channel, None, ASKER, INVITE, &ago(90_001));
    let old = said_at(
        channel,
        None,
        ASKER,
        "<@U0BOTBOT> yesterday's request",
        &ago(90_000),
    );
    for (count, root) in [(1, &idle), (2, &old)] {
        world.post(root);
        world.deliver(root);
        world.answers(count).await;
    }

    world.see(|chats| chats.parked.insert(("model", "")));
    let working = said(PRIVATE, None, ASKER, "<@U0BOTBOT> hold the only place");
    world.post(&working);
    world.deliver(&working);
    world
        .until("the only place is taken", |world| world.asked().len() == 3)
        .await;
    let question =
        |user, text, seconds| said_at(channel, Some(ts(&old)), user, text, &ago(seconds));
    let earlier = question(ASKER, "<@U0BOTBOT> first question", 2);
    let sender = if delivery == Delivery::StopSecond {
        COLLEAGUE
    } else {
        ASKER
    };
    let later = question(sender, "<@U0BOTBOT> second question", 1);
    let queue = async |tag: &Value, count| {
        world.post(tag);
        world.deliver(tag);
        world.acknowledged(tag).await;
        world
            .until("the tag waits for a place", |world| {
                world
                    .logs
                    .events_where(
                        "dekopon_gatewayd::audit",
                        &[("audit.event", "gateway.admission"), ("outcome", "queued")],
                    )
                    .len()
                    == count
            })
            .await;
    };
    match delivery {
        Delivery::InOrder | Delivery::StopSecond => {
            queue(&earlier, 1).await;
            queue(&later, 2).await;
        }
        Delivery::Reversed => {
            queue(&later, 1).await;
            world.lose_connection(Loss::Refreshed, &[]).await;
            world.dispatched_while_parked(2).await;
            queue(&earlier, 2).await;
        }
    }
    if delivery == Delivery::StopSecond {
        let stop = json!({"type": "agent_session_stopped", "channel": channel,
            "thread_ts": ts(&old), "user": COLLEAGUE, "ts": ago(0), "text": ""});
        world.deliver(&stop);
        world.acknowledged(&stop).await;
        world.answers_during_work(3).await;
        assert_eq!(
            world.see(|chats| chats.posts[2]["text"].clone()),
            crate::session::STOPPED_REPLY
        );
    }
    first.stop().await;
    assert_eq!(world.asked().len(), 3);
    let saved = || {
        durable_store(world.directory.path())
            .read_meta::<Value>("slack-marks/fixture-slack")
            .unwrap()
            .unwrap()
    };
    let before = saved();
    assert!(!before.to_string().contains("question"));
    assert_eq!(
        before["chats"][channel]["threads"].get(ts(&idle)).is_some(),
        delivery != Delivery::Reversed
    );
    let posts = world.see(|chats| {
        chats.calls.clear();
        chats.parked.clear();
        chats.posts.len()
    });

    let looks = world.events("gateway.slack.catchup");
    let second = world.start().await;
    world.caught_up(looks + 1).await;
    world.see(|chats| {
        let roots: Vec<_> = chats
            .calls
            .iter()
            .filter(|(method, query)| {
                method == "conversations.replies"
                    && query["channel"] == channel
                    && query.contains_key("oldest")
            })
            .map(|(_, query)| query["ts"].as_str())
            .collect();
        assert_eq!(roots, [ts(&old)]);
    });
    world.answers(posts + 2).await;
    second.stop().await;
    let after = saved();
    let chat = &after["chats"][channel];
    assert!(chat["threads"].get(ts(&idle)).is_none());
    assert_eq!(chat["threads"][ts(&old)], ts(&later));
    assert!(chat.get("slack_waiting").is_none());
    let turns = world.turns_since(3);
    assert_eq!(turns.len(), 2, "{turns:#?}");
    let fresh = turns
        .iter()
        .find(|turn| turn.contains("Slack couldn't reach me until"))
        .unwrap();
    match delivery {
        Delivery::InOrder | Delivery::Reversed => {
            in_order(fresh, &["first question", "second question"]);
            assert_eq!(fresh.matches("question").count(), 2);
        }
        Delivery::StopSecond => {
            assert!(fresh.contains("first question"));
            assert!(!turns.concat().contains("second question"), "{turns:#?}");
        }
    }
    assert!(!turns.concat().contains("yesterday's request"));
    world.see(|chats| {
        assert!(
            chats
                .posts
                .iter()
                .all(|post| post["text"] != crate::session::RESTARTING_REPLY)
        );
    });
}

#[tokio::test]
async fn the_first_tag_waiting_for_a_place_is_read_back_after_shutdown() {
    let mut world = World::new().await;
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let first = world.start().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    let working = said(DIRECT, None, ASKER, "hold the only place");
    world.post(&working);
    world.deliver(&working);
    world
        .until("the only place is taken", |world| world.asked().len() == 1)
        .await;
    let first_tag = said(
        PRIVATE,
        None,
        COLLEAGUE,
        "<@U0BOTBOT> the first thing in this thread",
    );
    world.post(&first_tag);
    world.deliver(&first_tag);
    world.acknowledged(&first_tag).await;
    world.observation_window().await;
    assert_eq!(world.asked().len(), 1);
    first.stop().await;
    assert!(!world.see(|chats| chats.posts.iter().any(|post| post["channel"] == PRIVATE)));
    let posts = world.see(|chats| chats.posts.len());
    world.see(|chats| chats.parked.clear());
    let second = world.start().await;
    world.answers(posts + 2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 2, "{turns:#?}");
    in_order(
        &turns[1],
        &[
            "Slack couldn't reach me until",
            "the first thing in this thread",
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn a_cut_turn_and_the_steer_it_took_go_on_as_one_turn() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["steering"] = json!("abort");
    let first = world.start().await;
    let root = world.seed_direct().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    for (n, words) in ["cut the long turn", "add this to the long turn"]
        .into_iter()
        .enumerate()
    {
        let message = said(DIRECT, Some(&root), ASKER, words);
        world.post(&message);
        world.deliver(&message);
        world
            .until("the running turn reads this line", |world| {
                world.asked().len() >= n + 2
            })
            .await;
    }
    assert!(
        world
            .asked()
            .last()
            .unwrap()
            .contains("add this to the long turn")
    );
    first.stop().await;
    let before = world.asked().len();
    world.see(|chats| chats.parked.clear());
    let second = world.start().await;
    world.caught_up(2).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    assert!(turns[0].contains("[gateway: go on with the request above."));
    let request = world.see(|chats| json!(chats.asked.last().unwrap()).to_string());
    in_order(
        &request,
        &[
            "cut the long turn",
            "add this to the long turn",
            "[gateway: go on",
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn reconnect_during_a_turn_puts_the_older_line_before_the_new_live_line() {
    let world = World::new().await;
    let running = world.start().await;
    let root = world.seed_direct().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    let work = said(DIRECT, Some(&root), ASKER, "finish this long turn");
    world.post(&work);
    world.deliver(&work);
    world
        .until("the turn is running", |world| world.asked().len() == 2)
        .await;
    let missed = said(DIRECT, Some(&root), ASKER, "use the older edit first");
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    world.lose_connection(Loss::Dropped, &[missed]).await;
    world.connected(2).await;
    let live = said(DIRECT, Some(&root), ASKER, "then use my live edit");
    world.post(&live);
    world.deliver(&live);
    world.acknowledged(&live).await;
    world.see(|chats| chats.parked.remove(&("conversations.history", DIRECT)));
    world.dispatched_while_parked(2).await;
    assert_eq!(world.asked().len(), 2);
    world.see(|chats| chats.parked.clear());
    world.answers(2).await;
    let turns = world.turns_since(2).join("\n");
    in_order(
        &turns,
        &[
            "Slack couldn't reach me until",
            "use the older edit first",
            "then use my live edit",
        ],
    );
    running.stop().await;
}

#[tokio::test]
async fn catchup_uses_current_admission_for_strangers_bots_and_unfollowed_threads() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(CHANNEL).await;
    let unfollowed = said_at(CHANNEL, None, COLLEAGUE, "a separate thread", &ago(2000));
    world.post(&unfollowed);
    first.stop().await;
    let stranger = said(
        CHANNEL,
        Some(&root),
        STRANGER,
        "<@U0BOTBOT> a stranger's question",
    );
    let mut bot = said(
        CHANNEL,
        Some(&root),
        "U0ROBOT",
        "<@U0BOTBOT> a robot question",
    );
    bot["bot_id"] = json!("B0ROBOT");
    let own = said(CHANNEL, Some(&root), BOT, "<@U0BOTBOT> our own post");
    let unrelated = said(
        CHANNEL,
        Some(ts(&unfollowed)),
        COLLEAGUE,
        "a question nobody follows",
    );
    for line in [stranger, bot, own, unrelated] {
        world.post(&line);
    }
    let second = world.start().await;
    world.wait_for_catchup_reports(2).await;
    world.answers(2).await;
    assert!(world.turns_since(1).is_empty(), "{:#?}", world.asked());
    assert!(world.see(|chats| {
        chats.posts[1]["text"]
            .as_str()
            .unwrap()
            .contains("operator")
    }));
    second.stop().await;
}

#[tokio::test]
async fn a_turn_ending_during_shutdown_cannot_start_the_waiting_request() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["steering"] = json!("queue");
    let first = world.boot_waiting_for(Duration::from_millis(50));
    world.connected(1).await;
    let root = world.seed_direct().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    let ending = said(DIRECT, Some(&root), ASKER, "finish this on shutdown");
    world.post(&ending);
    world.deliver(&ending);
    world
        .until("the model has taken the opening line", |world| {
            world.asked().len() == 2
        })
        .await;
    let waiting = said(DIRECT, Some(&root), ASKER, "defer this until next start");
    world.post(&waiting);
    world.deliver(&waiting);
    world.acknowledged(&waiting).await;
    world.observation_window().await;
    first.stop.send(()).unwrap();
    world
        .until("gateway begins draining", |world| {
            world.events("gateway.stop.begun") == 1
        })
        .await;
    world.see(|chats| chats.parked.clear());
    stopped(first.task).await;
    assert_eq!(world.asked().len(), 2, "{:#?}", world.asked());
    world.assert_answers(2);
    let second = world.start().await;
    world.answers(3).await;
    in_order(
        &world.turns_since(2)[0],
        &[
            "Slack couldn't reach me until",
            "defer this until next start",
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn an_old_group_stop_does_not_end_a_follow_that_started_after_it() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    let stop = said(ROOM, Some(&root), ASKER, "stop");
    world.post(&stop);
    world.deliver(&stop);
    world.acknowledged(&stop).await;
    world.settled().await;
    let renew = said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> begin again");
    world.post(&renew);
    world.deliver(&renew);
    world.answers(2).await;
    first.stop().await;
    world.post(&said(
        ROOM,
        Some(&root),
        COLLEAGUE,
        "the newer follow is still active",
    ));
    let second = world.start().await;
    world.answers(3).await;
    in_order(
        &world.turns_since(2)[0],
        &[
            "Slack couldn't reach me until",
            "the newer follow is still active",
        ],
    );
    second.stop().await;
}

#[derive(Clone, Copy, Debug)]
enum Gap {
    LostConnection,
    Restart,
}

impl World {
    async fn follow_ends_by_a_stop_missed_during_a_turn(gap: Gap, renewed: bool) {
        let world = Self::new().await;
        let first = world.boot_waiting_for(Duration::from_millis(50));
        world.connected(1).await;
        let root = if renewed {
            world.followed(ROOM).await
        } else {
            let root = said_at(ROOM, None, COLLEAGUE, "the release", &ago(3000));
            world.post(&root);
            ts(&root).to_owned()
        };
        let (asked, posts) = world.see(|chats| (chats.asked.len(), chats.posts.len()));
        world.see(|chats| chats.parked.insert(("model", "")));
        if renewed {
            let untagged = said(ROOM, Some(&root), ASKER, "take your time");
            world.lose_connection(Loss::Dropped, &[untagged]).await;
        } else {
            let tag = said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> take your time");
            world.post(&tag);
            world.deliver(&tag);
        }
        world
            .until("the turn is running", |world| {
                world.asked().len() == asked + 1
            })
            .await;
        let looks = world.events("gateway.slack.catchup");
        let stop_then_answer = async || {
            world.observation_window().await;
            world.post(&said(ROOM, Some(&root), ASKER, "stop"));
            world.observation_window().await;
            world.see(|chats| chats.parked.remove(&("model", "")));
            world.answers_during_work(posts + 1).await;
            let operation = if renewed { "refreshed" } else { "invited" };
            assert!(
                !world
                    .logs
                    .events_where("dekopon_gatewayd", &[("operation", operation)])
                    .is_empty()
            );
        };
        let running = match gap {
            Gap::LostConnection => {
                world.disconnect(Loss::Dropped).await;
                stop_then_answer().await;
                world.see(|chats| chats.parked.clear());
                first
            }
            Gap::Restart => {
                first.stop.send(()).unwrap();
                world
                    .until("gateway begins draining", |world| {
                        world.events("gateway.stop.begun") == 1
                    })
                    .await;
                stop_then_answer().await;
                stopped(first.task).await;
                world.start().await
            }
        };
        world.caught_up(looks + 1).await;
        running.stop().await;
        let store = durable_store(world.directory.path());
        assert!(
            store.restore(SystemTime::now()).unwrap().follows.is_empty(),
            "{gap:?}, renewed: {renewed}"
        );
    }
}

#[tokio::test]
async fn a_stop_missed_over_a_lost_connection_ends_the_follow_the_answer_began_or_renewed() {
    for renewed in [false, true] {
        World::follow_ends_by_a_stop_missed_during_a_turn(Gap::LostConnection, renewed).await;
    }
}

#[tokio::test]
async fn a_stop_missed_over_a_restart_ends_the_follow_the_answer_began_or_renewed() {
    for renewed in [false, true] {
        World::follow_ends_by_a_stop_missed_during_a_turn(Gap::Restart, renewed).await;
    }
}

#[tokio::test]
async fn an_older_stop_read_late_does_not_end_a_newer_follow() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    world.post(&said(ROOM, Some(&root), ASKER, "stop"));
    world.see(|chats| {
        chats.refused.insert(
            ("conversations.history", ROOM),
            Refusal::Error("internal_error"),
        )
    });
    let second = world.start().await;
    world.caught_up(2).await;
    assert_eq!(world.incomplete(ROOM), 1);
    let other = world.followed(ROOM).await;
    let ended = said(ROOM, Some(&other), ASKER, "stop");
    world.post(&ended);
    world.deliver(&ended);
    world
        .until("the first follow ends", |world| {
            !world
                .logs
                .events_where(
                    "dekopon_gatewayd",
                    &[("audit.event", "gateway.follow"), ("cause", "stop-word")],
                )
                .is_empty()
        })
        .await;
    world.settled().await;
    world.followed(ROOM).await;
    world.see(|chats| chats.refused.clear());
    world.lose_connection(Loss::Dropped, &[]).await;
    world.caught_up(3).await;
    assert!(world.see(|chats| {
        chats.calls.iter().any(|(method, query)| {
            method == "conversations.replies" && query["channel"] == ROOM && query["ts"] == root
        })
    }));
    second.stop().await;
    let store = durable_store(world.directory.path());
    assert_eq!(
        store.restore(SystemTime::now()).unwrap().follows.len(),
        1,
        "{}",
        world.logs.events_text()
    );
}

#[tokio::test]
async fn a_live_reply_held_in_an_old_direct_thread_survives_a_shutdown() {
    let world = World::new().await;
    let first = world.start().await;
    world.seed_direct().await;
    first.stop().await;
    let old = said_at(DIRECT, None, ASKER, "last week's subject", &ago(90_000));
    world.post(&old);
    let unread = said(DIRECT, Some(ts(&old)), ASKER, "missed in the old thread");
    world.post(&unread);
    world.see(|chats| chats.parked.insert(("conversations.history", DIRECT)));
    let second = world.start().await;
    let held = said(DIRECT, Some(ts(&old)), ASKER, "held behind the look");
    world.post(&held);
    world.deliver(&held);
    world.acknowledged(&held).await;
    world.observation_window().await;
    second.stop().await;
    assert_eq!(world.asked().len(), 1);
    world.see(|chats| chats.parked.clear());
    let third = world.start().await;
    world.answers(2).await;
    let turns = world.turns_since(1);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(
        &turns[0],
        &[
            "Slack couldn't reach me until",
            "missed in the old thread",
            "held behind the look",
        ],
    );
    third.stop().await;
}

#[tokio::test]
async fn a_recovered_line_uses_the_channels_current_privacy() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(CHANNEL).await;
    first.stop().await;
    world.see(|chats| chats.channel_became_private = true);
    world.post(&said(
        CHANNEL,
        Some(&root),
        COLLEAGUE,
        "read after the channel became private",
    ));
    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let store = durable_store(world.directory.path());
    let marks: Value = store
        .read_meta("slack-marks/fixture-slack")
        .unwrap()
        .unwrap();
    assert_eq!(marks["chats"][CHANNEL]["kind"], "PrivateChannel");
}

#[tokio::test]
async fn a_deleted_post_costs_its_chat_nothing_and_is_asked_for_once() {
    let world = World::new().await;
    let first = world.start().await;
    let direct = world.seed_direct().await;
    let thread = world.followed(CHANNEL).await;
    first.stop().await;
    let deleted = [(DIRECT, direct), (CHANNEL, thread)];
    world.see(|chats| {
        chats.messages.retain(|message| {
            !deleted.iter().any(|(channel, root)| {
                message["channel"] == *channel
                    && (message["ts"] == root.as_str() || message["thread_ts"] == root.as_str())
            })
        });
    });
    world.post(&said(DIRECT, None, ASKER, "are you there"));
    for (catchups, start) in [(2, "the restart"), (3, "the next connect")] {
        let running = world.start().await;
        world.wait_for_catchup_reports(catchups).await;
        world.answers(3).await;
        for (channel, root) in &deleted {
            let asked = world.see(|chats| {
                chats
                    .calls
                    .iter()
                    .filter(|(method, query)| {
                        method == "conversations.replies"
                            && query["channel"] == *channel
                            && query["ts"] == *root
                    })
                    .count()
            });
            assert_eq!(asked, 1, "{channel} after {start}");
        }
        running.stop().await;
    }
    let turns = world.turns_since(2);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    in_order(&turns[0], &["are you there"]);
    assert_eq!(world.events("gateway.slack.catchup.read.failed"), 0);
}

#[tokio::test]
async fn the_late_note_leaves_the_posts_and_a_jobs_notice_in_place_in_shared_history() {
    dekopon_test_support::supply_worker();
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(ROOM).await;
    first.stop().await;
    let mut missed = said(ROOM, Some(&root), ASKER, "summarize this quote");
    missed["attachments"] = json!([{"is_msg_unfurl": true, "is_share": true,
        "author_id": "UORIGINAL", "channel_id": "CORIGINAL", "ts": "1700000000.000100",
        "text": "PRIVATE-TITLE"}]);
    world.post(&missed);
    let before = world.asked().len();
    world.see(|chats| {
        chats.scripted.push_back(script_call("echo finished &"));
        chats.parked.insert(("model", ""));
    });
    let second = world.start().await;
    world
        .until("the job ends while the turn runs", |world| {
            world.asked().len() == before + 2 && world.events("gateway.job.finished") == 1
        })
        .await;
    world.observation_window().await;
    world.see(|chats| chats.parked.clear());
    world.answers(2).await;
    let recovered = world.turns_since(before);
    in_order(
        &recovered[0],
        &["Slack couldn't reach me until", "PRIVATE-TITLE"],
    );
    assert!(
        recovered
            .last()
            .unwrap()
            .contains("[gateway: job 1 finished"),
        "{recovered:#?}"
    );
    let next = said(
        ROOM,
        Some(&root),
        COLLEAGUE,
        "<@U0BOTBOT> what came of that",
    );
    world.post(&next);
    world.deliver(&next);
    world.answers(3).await;
    let replay = world.see(|chats| json!(chats.asked.last().unwrap()).to_string());
    in_order(
        &replay,
        &[
            "Slack supplied a link preview",
            "summarize this quote",
            "[gateway: job 1 finished",
            "what came of that",
        ],
    );
    assert!(!replay.contains("PRIVATE-TITLE"), "{replay}");
    second.stop().await;
}

async fn a_live_stop_leaves_the_notices_of_jobs_cut_by_a_restart(jobs: usize) {
    dekopon_test_support::supply_worker();
    let world = World::new().await;
    let first = world.start().await;
    let root = world.seed_direct().await;
    let stop = said(DIRECT, None, ASKER, "stop");
    world.post(&stop);
    world.deliver(&stop);
    world.acknowledged(&stop).await;
    world.settled().await;
    world.see(|chats| {
        chats
            .scripted
            .extend((0..jobs).map(|_| script_call("sleep 60 &")));
    });
    let posts = world.see(|chats| chats.posts.len());
    let work = said(DIRECT, Some(&root), ASKER, "start the long work");
    world.post(&work);
    world.deliver(&work);
    world.answers(posts + 1).await;
    let before = world.asked().len();
    world.see(|chats| {
        chats.parked.insert(("model", ""));
        chats.parked.insert(("apps.connections.open", ""));
    });
    first.stop().await;
    let second = world.boot();
    world
        .until("the turn of a job's notice begins", |world| {
            world.asked().len() > before
        })
        .await;
    world.see(|chats| chats.parked.remove(&("apps.connections.open", "")));
    world.dispatched_while_parked(2).await;
    world.see(|chats| chats.parked.clear());
    world.answers(posts + 2).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    for job in 1..=jobs {
        let notice = format!("job {job}, cut after");
        assert!(
            turns.iter().any(|turn| turn.contains(&notice)),
            "{turns:#?}"
        );
    }
    for post in world.see(|chats| chats.posts.split_off(posts + 1)) {
        assert_eq!(post["thread_ts"], root);
        assert!(
            post["text"].as_str().unwrap().starts_with("answer "),
            "{post}"
        );
    }
    second.stop().await;
}

#[tokio::test]
async fn a_live_stop_in_a_direct_message_is_not_carried_out_again_on_a_jobs_notice() {
    a_live_stop_leaves_the_notices_of_jobs_cut_by_a_restart(1).await;
}

#[tokio::test]
async fn a_live_stop_in_a_direct_message_is_not_carried_out_again_on_two_jobs_notices() {
    a_live_stop_leaves_the_notices_of_jobs_cut_by_a_restart(2).await;
}

async fn a_live_stop_is_carried_out_once_over_a_restart(channel: &str) {
    let world = World::new().await;
    let first = world.start().await;
    match channel {
        DIRECT => world.seed_direct().await,
        _ => world.followed(channel).await,
    };
    let stop = said(channel, None, ASKER, "stop");
    world.post(&stop);
    world.deliver(&stop);
    world
        .until("the stop is carried out", |world| {
            world.events("gateway.turn.stop.ignored") == 1
        })
        .await;
    world.settled().await;
    first.stop().await;
    let second = world.start().await;
    world.caught_up(2).await;
    assert_eq!(world.events("gateway.turn.stop.ignored"), 1);
    second.stop().await;
}

#[tokio::test]
async fn a_live_stop_in_a_direct_message_is_carried_out_once_over_a_restart() {
    a_live_stop_is_carried_out_once_over_a_restart(DIRECT).await;
}

#[tokio::test]
async fn a_live_stop_in_a_group_direct_message_is_carried_out_once_over_a_restart() {
    a_live_stop_is_carried_out_once_over_a_restart(ROOM).await;
}

fn files_containing(directory: &Path, words: &str) -> usize {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            if path.is_dir() {
                files_containing(&path, words)
            } else {
                let bytes = fs::read(&path).unwrap();
                usize::from(String::from_utf8_lossy(&bytes).contains(words))
            }
        })
        .sum()
}

#[tokio::test]
async fn rows_of_a_channel_whose_kind_was_never_confirmed_are_not_released() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.followed(PRIVATE).await;
    first.stop().await;
    let before = world.asked().len();
    world.post(&said(
        PRIVATE,
        Some(&root),
        COLLEAGUE,
        "written while the channel was private",
    ));
    world.see(|chats| chats.private_became_public = true);
    let second = world
        .restart_parked("conversations.info", PRIVATE, &root)
        .await;
    let mut live = said(
        PRIVATE,
        Some(&root),
        ASKER,
        "<@U0BOTBOT> proceed from this live request",
    );
    live["channel_type"] = json!("channel");
    world.deliver(&live);
    world.wait_out_live_deadline(1).await;
    let turns = world.turns_since(before);
    assert_eq!(turns.len(), 1, "{turns:#?}");
    assert!(turns[0].contains("proceed from this live request"));
    let prompts = world.see(|chats| json!(chats.asked).to_string());
    assert!(!prompts.contains("written while the channel was private"));
    second.stop().await;
    let journal = world.directory.path().join("journal");
    assert_ne!(
        files_containing(&journal, "proceed from this live request"),
        0
    );
    assert_eq!(
        files_containing(&journal, "written while the channel was private"),
        0
    );
}
