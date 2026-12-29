#![cfg(test)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

#[path = "../../dekopon-brokerd/tests/fixture/spawn_component.rs"]
pub mod spawn_component;

use parking_lot::{Condvar, Mutex};
use std::{
    fs,
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    os::unix::{fs::PermissionsExt as _, net::UnixStream},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use dekopon_test_support::{CaptureLayer, Record};
use serde_json::{Value, json};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, oneshot};
use tracing_subscriber::layer::SubscriberExt as _;

const MAPPED_SUBJECT: &str = "drn:fauxlack:user:acme:ualice";
const OTHER_MAPPED_SUBJECT: &str = "drn:fauxlack:user:acme:ubob";
const UNMAPPED_SUBJECT: &str = "drn:fauxlack:user:acme:ucarol";
const MAPPED_PRINCIPAL: &str = "alice";
const OTHER_MAPPED_PRINCIPAL: &str = "bob";
const GATEWAY_PRINCIPAL: &str = "dekopon-gatewayd";
const AGENT: &str = "chat-agent";
const SOCKET: &str = "chat.sock";
const FIDELITY_NOTICE: &str = "[gateway: memory]\nReplayed turns keep the request and your final reply; bash exchanges, reasoning and other tool calls are not kept.\nA tool call missing from replayed turns is not evidence it did not run; your earlier replies record what you reported, so answer from them rather than retracting.\n";

fn provider(name: &str) -> PathBuf {
    dekopon_test_support::provider_fixture(&format!("{name}-provider.wasm"))
}

fn temporary() -> tempfile::TempDir {
    let parent = std::env::temp_dir()
        .canonicalize()
        .expect("canonical temporary parent");
    let directory = tempfile::Builder::new()
        .tempdir_in(parent)
        .expect("temporary directory");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private temporary directory");
    directory
}

fn write_owner_only(path: &Path, contents: &[u8]) {
    fs::write(path, contents).expect("fixture writes");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("fixture is owner-only");
}

fn broker_policies() -> String {
    [
        (MAPPED_PRINCIPAL, "first"),
        (OTHER_MAPPED_PRINCIPAL, "second"),
    ]
    .into_iter()
    .map(|(principal, suffix)| {
        format!(
            r#"
@id("chat-agent-session-{suffix}")
permit(principal == Dekopon::Principal::"{principal}",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"{AGENT}")
when {{ context.via == "{GATEWAY_PRINCIPAL}" }};

@id("chat-agent-probe-{suffix}")
permit(principal == Dekopon::Principal::"{principal}",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when {{ context.via == "{GATEWAY_PRINCIPAL}"
     && context.agent == "{AGENT}" }};

"#
        )
    })
    .collect()
}

fn broker_config(directory: &Path, uid: u32) -> Value {
    dekopon_brokerd::enable_test_component_memoization();
    json!({
        "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
        "socketPath": directory.join("broker.sock"),
        "policiesPath": directory.join("policies.cedar"),
        "providers": [provider("cli-probe")],
        "identities": [{
            "uid": uid,
            "principal": GATEWAY_PRINCIPAL,
            "actor": {"type": "service", "principal": GATEWAY_PRINCIPAL},
            "attestor": {"namespaces": ["drn:fauxlack:*:acme:*"]}
        }],
        "principals": {
            MAPPED_PRINCIPAL: {"subjects": [MAPPED_SUBJECT]},
            OTHER_MAPPED_PRINCIPAL: {"subjects": [OTHER_MAPPED_SUBJECT]}
        },
        "capabilities": {
            "cli-probe": {
                "constraints": {"timeoutMs": 30_000},
                "capabilities": {"cli-probe.upper": {}}
            }
        }
    })
}

fn catalog_text() -> String {
    format!(
        "apiVersion: dekopon.dev/v1alpha1\n\
         kind: Agent\n\
         metadata:\n  name: {AGENT}\n\
         spec:\n  \
         description: Answers chat questions under broker authority\n  \
         enabled: true\n  \
         instructions: Answer in one short sentence. You have no authority of your own.\n  \
         modelClass: reasoning\n"
    )
}

fn gateway_config_with(
    directory: &Path,
    uid: u32,
    model_endpoint: &str,
    progress_detail: &str,
    stream: bool,
) -> Value {
    let team: Value = serde_yaml::from_str(include_str!("gateway/team.yaml")).expect("a manifest");
    json!({
        "apiVersion": dekopon_gatewayd::CONFIG_API_VERSION,
        "catalogPath": directory.join("dekopon.yaml"),
        "broker": {
            "socketPath": directory.join("broker.sock"),
            "serverUid": uid
        },
        "transports": [
            {
                "name": "dev",
                "kind": "fauxlack",
                "server": "acme",
                "bot": "udekopon",
                "indicators": {
                    "mode": "native",
                    "reaction": {"working": "on", "seen": "on"},
                    "progress": "message",
                    "stream": stream,
                    "cancelButton": progress_detail != "off" || stream,
                    "keepAlive": {"atSeconds": [15, 45], "everySeconds": 60, "max": 10}
                }
            }
        ],
        "fauxlack": {"socketPath": directory.join(SOCKET), "servers": team["servers"]},
        "stopWords": ["stop", "cancel"],
        "models": [{
            "name": "mock",
            "kind": "openaiCompatible",
            "endpoint": model_endpoint,
            "model": "test-model",
            "timeoutMs": 30_000,
            "classes": ["reasoning"]
        }],
        "routes": [{
            "transport": "dev",
            "conversation": {"kind": ["directMessage"]},
            "agent": AGENT,
            "limits": {"maxSteps": 4, "maxCapabilityCalls": 4},
            "progressDetail": progress_detail,
            "memory": {"mode": "persistent"}
        }],
        "sessions": {"maxConcurrent": 2},
        "shutdownGraceMs": 30_000
    })
}

fn bash_tool_call(id: &str, script: &str) -> Value {
    json!({
        "choices": [{
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": id,
                    "type": "function",
                    "function": {
                        "name": "bash",
                        "arguments": json!({ "command": script }).to_string()
                    }
                }]
            }
        }]
    })
}

fn final_answer(text: &str) -> Value {
    json!({
        "choices": [{
            "message": { "role": "assistant", "content": text, "tool_calls": [] }
        }]
    })
}

struct SpawnedModel {
    endpoint: String,
    requests: Arc<AtomicUsize>,
    prompts: Arc<Mutex<Vec<Value>>>,
    authorizations: Arc<Mutex<Vec<Option<String>>>>,
    worker: ModelWorker,
}

struct ModelWorker {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
    holds: Vec<ModelHold>,
}

impl Drop for ModelWorker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for hold in &self.holds {
            hold.release();
        }
        if let Some(worker) = self.thread.take() {
            worker.join().expect("model worker joins");
        }
    }
}

fn spawn_model(
    responses: Vec<Value>,
    first_answer_delay: Duration,
    first_answer_hold: Option<ModelHold>,
    first_delta_hold: Option<ModelHold>,
) -> SpawnedModel {
    let listener = TcpListener::bind("127.0.0.1:0").expect("mock model binds");
    let address = listener.local_addr().expect("mock model address");
    listener
        .set_nonblocking(true)
        .expect("model listener is cancellable");
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&stop);
    let holds = first_answer_hold
        .iter()
        .chain(first_delta_hold.iter())
        .cloned()
        .collect();
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&requests);
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&bodies);
    let authorizations = Arc::new(Mutex::new(Vec::new()));
    let authorized = Arc::clone(&authorizations);
    let worker = thread::spawn(move || {
        for (index, response) in responses.into_iter().enumerate() {
            let mut stream = loop {
                if stopped.load(Ordering::SeqCst) {
                    return;
                }
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(error) => panic!("model accept: {error}"),
                }
            };
            // Some kernels inherit the listener's nonblocking flag across accept.
            stream
                .set_nonblocking(false)
                .expect("model request reads block");
            counted.fetch_add(1, Ordering::SeqCst);
            let Some((request, authorization)) = read_request(&mut stream) else {
                return;
            };
            recorded.lock().push(request);
            authorized.lock().push(authorization);
            if index == 0 {
                thread::sleep(first_answer_delay);
                if let Some(hold) = &first_answer_hold {
                    hold.wait();
                }
            }
            if let Err(error) = respond(stream, &response, first_delta_hold.as_ref()) {
                assert!(
                    index == 0
                        && (first_answer_hold.is_some() || first_delta_hold.is_some())
                        && matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                        ),
                    "only an interrupted held response may disconnect: {error}"
                );
            }
        }
    });
    SpawnedModel {
        endpoint: format!("http://{address}/v1"),
        requests,
        prompts: bodies,
        authorizations,
        worker: ModelWorker {
            stop,
            thread: Some(worker),
            holds,
        },
    }
}

fn read_request(stream: &mut TcpStream) -> Option<(Value, Option<String>)> {
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("mock read timeout configures");
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 1024];
    let header_end = loop {
        let count = stream.read(&mut buffer).ok()?;
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8(bytes[..header_end].to_vec()).ok()?;
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let authorization = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_owned())
    });
    while bytes.len() - header_end < content_length {
        let count = stream.read(&mut buffer).ok()?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    Some((
        serde_json::from_slice(&bytes[header_end..]).ok()?,
        authorization,
    ))
}

fn respond(
    mut stream: TcpStream,
    body: &Value,
    mut first_delta_hold: Option<&ModelHold>,
) -> std::io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
    )?;
    for chunk in chunks(body) {
        write!(stream, "data: {chunk}\n\n")?;
        stream.flush()?;
        if carries_text(&chunk)
            && let Some(hold) = first_delta_hold.take()
        {
            hold.wait();
        }
    }
    stream.write_all(b"data: [DONE]\n\n")?;
    stream.flush()
}

fn chunks(body: &Value) -> Vec<Value> {
    let message = &body["choices"][0]["message"];
    // The initial role chunk carries content null, which an accumulator must not treat as an empty
    // answer; usage stays null on every chunk too.
    let mut chunks = vec![delta_chunk(
        json!({"role": "assistant", "content": null}),
        None,
    )];
    if let Some(text) = message["content"].as_str() {
        let split = text
            .char_indices()
            .nth(text.chars().count() / 2)
            .map_or(text.len(), |(index, _)| index);
        chunks.push(delta_chunk(json!({"content": &text[..split]}), None));
        chunks.push(delta_chunk(json!({"content": &text[split..]}), None));
        chunks.push(delta_chunk(json!({}), Some("stop")));
    }
    for (index, call) in message["tool_calls"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .enumerate()
    {
        chunks.push(delta_chunk(
            json!({"tool_calls": [{
                "index": index,
                "id": call["id"],
                "type": "function",
                "function": {"name": call["function"]["name"], "arguments": ""}
            }]}),
            None,
        ));
        chunks.push(delta_chunk(
            json!({"tool_calls": [{
                "index": index,
                "function": {"arguments": call["function"]["arguments"]}
            }]}),
            None,
        ));
        chunks.push(delta_chunk(json!({}), Some("tool_calls")));
    }
    chunks.push(json!({
        "id": "chatcmpl-gateway",
        "object": "chat.completion.chunk",
        "choices": [],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
    }));
    chunks
}

fn delta_chunk(delta: Value, finish_reason: Option<&str>) -> Value {
    json!({
        "id": "chatcmpl-gateway",
        "object": "chat.completion.chunk",
        "model": "test-model",
        "usage": null,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}]
    })
}

async fn wait_for_socket<T: std::fmt::Debug>(path: &Path, task: &mut tokio::task::JoinHandle<T>) {
    for _ in 0..3_000 {
        if fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.permissions().mode() & 0o077 == 0)
        {
            return;
        }
        if task.is_finished() {
            panic!(
                "fixture exited before binding {}: {:?}",
                path.display(),
                task.await
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("socket at {} did not become owner-only", path.display());
}

fn post(socket: &Path, person: &str, place: &str, thread: Option<&str>, text: &str) -> Vec<Value> {
    let stream = UnixStream::connect(socket).expect("the pretend chat accepts a caller");
    post_on(stream, person, place, thread, text)
}

fn post_on(
    mut stream: UnixStream,
    person: &str,
    place: &str,
    thread: Option<&str>,
    text: &str,
) -> Vec<Value> {
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("read timeout configures");
    let request = json!({"post": {
        "from": person,
        "place": {"server": null, "id": place, "thread": thread},
        "text": text,
        "files": [],
        "contents": false
    }});
    writeln!(stream, "{request}").expect("the post is written");
    BufReader::new(stream)
        .lines()
        .map(|line| {
            serde_json::from_str(&line.expect("a line arrives")).expect("every line is JSON")
        })
        .collect()
}

fn answer(lines: &[Value]) -> &str {
    let answers = lines
        .iter()
        .filter_map(|line| line["message"]["text"].as_str())
        .collect::<Vec<_>>();
    let [answer] = answers.as_slice() else {
        panic!("one answer: {lines:?}");
    };
    answer
}

fn ask(socket: &Path, text: &str) -> String {
    answer(&post(socket, "alice", "dalice", None, text)).to_owned()
}

static AUDITED: RwLock<()> = RwLock::const_new(());

struct Audit {
    capture: &'static CaptureLayer,
    _exclusive: RwLockWriteGuard<'static, ()>,
}

impl Audit {
    // For a test that never reads the capture: its records must still stay out of a test that does.
    async fn unread() -> RwLockReadGuard<'static, ()> {
        AUDITED.read().await
    }

    async fn exclusive() -> Self {
        static CAPTURE: OnceLock<CaptureLayer> = OnceLock::new();
        let exclusive = AUDITED.write().await;
        let capture = CAPTURE.get_or_init(|| {
            let capture = CaptureLayer::workspace();
            tracing::subscriber::set_global_default(
                tracing_subscriber::registry().with(capture.clone()),
            )
            .expect("this test binary installs its dispatcher once");
            capture
        });
        capture.clear();
        Self {
            capture,
            _exclusive: exclusive,
        }
    }

    fn records(&self) -> Vec<String> {
        self.capture
            .events()
            .into_iter()
            .map(|(fields, _)| fields)
            .collect()
    }

    fn agent_turns(&self) -> usize {
        self.capture
            .spans()
            .iter()
            .filter(|(name, fields)| {
                *name == "gateway.session"
                    && fields.contains("gen_ai.operation.name=\"invoke_agent\"")
            })
            .count()
    }

    fn broker_records(&self) -> Vec<String> {
        self.capture
            .records()
            .into_iter()
            .filter_map(|record| match record {
                Record::Event { target, fields, .. } if target.starts_with("dekopon_broker") => {
                    Some(fields.to_string())
                }
                Record::Event { .. } | Record::Span { .. } => None,
            })
            .collect()
    }

    fn progress_records(&self) -> Vec<(String, Vec<&'static str>)> {
        self.capture
            .records()
            .into_iter()
            .filter_map(|record| match record {
                Record::Event { fields, scope, .. }
                    if fields.get("audit.event") == Some("gateway.progress") =>
                {
                    Some((fields.to_string(), scope))
                }
                Record::Event { .. } | Record::Span { .. } => None,
            })
            .collect()
    }

    fn find(&self, event: &str, fields: &[(&str, &str)]) -> Option<String> {
        let event = format!("\"{event}\"");
        self.records().into_iter().find(|record| {
            has(record, "audit.event", &event)
                && fields
                    .iter()
                    .all(|(field, value)| has(record, field, value))
        })
    }

    async fn wait_for_gateway_event(&self, event: &str) -> bool {
        let rendered = format!("\"{event}\"");
        for _ in 0..3_000 {
            if self
                .records()
                .iter()
                .any(|record| has(record, "event", &rendered))
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }
}

fn has(record: &str, field: &str, value: &str) -> bool {
    let rendered = format!(" {field}={value}");
    record.match_indices(&rendered).any(|(start, _)| {
        record[start + rendered.len()..]
            .chars()
            .next()
            .is_none_or(|next| next == ' ')
    })
}

fn field<'a>(record: &'a str, name: &str) -> Option<&'a str> {
    let rendered = format!(" {name}=");
    let start = record.find(&rendered)? + rendered.len();
    let rest = &record[start..];
    let end = rest.find(' ').unwrap_or(rest.len());
    Some(rest[..end].trim_matches('"'))
}

fn carries_text(chunk: &Value) -> bool {
    chunk["choices"][0]["delta"]["content"]
        .as_str()
        .is_some_and(|text| !text.is_empty())
}

fn scripted_deltas(responses: &[Value]) -> usize {
    responses
        .iter()
        .flat_map(chunks)
        .filter(carries_text)
        .count()
}

struct Fixture {
    model: ModelWorker,
    directory: tempfile::TempDir,
    broker: tokio::task::JoinHandle<Result<(), dekopon_brokerd::BrokerdError>>,
    stop_broker: oneshot::Sender<()>,
    gateway: tokio::task::JoinHandle<Result<(), dekopon_gatewayd::GatewaydError>>,
    stop_gateway: oneshot::Sender<()>,
    model_requests: Arc<AtomicUsize>,
    model_prompts: Arc<Mutex<Vec<Value>>>,
    model_authorizations: Arc<Mutex<Vec<Option<String>>>>,
}

impl Fixture {
    fn socket(&self) -> PathBuf {
        self.directory.path().join(SOCKET)
    }

    fn prompt(&self, index: usize) -> Vec<(String, String)> {
        let prompts = self.model_prompts.lock();
        let request = prompts
            .get(index)
            .unwrap_or_else(|| panic!("the model received at least {} requests", index + 1));
        request["messages"]
            .as_array()
            .expect("a chat-completions request carries messages")
            .iter()
            .map(|message| {
                (
                    message["role"].as_str().unwrap_or_default().to_owned(),
                    message["content"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect()
    }

    fn tool_result(&self, call_id: &str) -> String {
        let prompts = self.model_prompts.lock();
        let results = prompts
            .iter()
            .flat_map(|request| request["messages"].as_array().expect("messages"))
            .filter(|message| message["role"] == "tool" && message["tool_call_id"] == call_id)
            .map(|message| {
                message["content"]
                    .as_str()
                    .expect("tool content")
                    .to_owned()
            })
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            results.len(),
            1,
            "one distinct tool result for {call_id}: {results:?}"
        );
        results.into_iter().next().expect("one result")
    }

    #[allow(
        clippy::let_underscore_must_use,
        reason = "a shutdown oneshot fails only when the daemon already exited, and the join \
                  below is what decides whether it exited cleanly"
    )]
    async fn shutdown(self) -> tempfile::TempDir {
        let _ = self.stop_gateway.send(());
        self.gateway
            .await
            .expect("gateway task exits")
            .expect("gateway stops cleanly");
        let _ = self.stop_broker.send(());
        self.broker
            .await
            .expect("broker task exits")
            .expect("broker stops cleanly");
        self.directory
    }
}

async fn boot(responses: Vec<Value>) -> Fixture {
    boot_in(temporary(), responses, "plain", true).await
}

async fn boot_held(responses: Vec<Value>, hold: &ModelHold) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        true,
        &Timing {
            model_hold: Some(hold.clone()),
            ..Timing::default()
        },
    )
    .await
}

async fn boot_any_kind(responses: Vec<Value>) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        true,
        &Timing {
            route_conversation: Some(json!({"kind": "any"})),
            ..Timing::default()
        },
    )
    .await
}

#[derive(Clone)]
struct ModelHold(Arc<(Mutex<bool>, Condvar, tokio::sync::Notify)>);

impl ModelHold {
    fn new() -> Self {
        Self(Arc::new((
            Mutex::new(false),
            Condvar::new(),
            tokio::sync::Notify::new(),
        )))
    }

    fn wait(&self) {
        let (released, ready, entered) = &*self.0;
        entered.notify_one();
        let mut released = released.lock();
        while !*released {
            ready.wait(&mut released);
        }
    }

    async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.0.2.notified())
            .await
            .expect("model entered");
    }

    fn release(&self) {
        let (released, ready, _) = &*self.0;
        *released.lock() = true;
        ready.notify_all();
    }
}

#[derive(Default)]
struct Timing {
    subscriptions: Option<subscriptions::Settings>,
    wakes: Option<Vec<Value>>,
    digest_api: Option<String>,
    fauxlack: Option<dekopon_gatewayd::fauxlack::Fauxlack>,
    fauxlack_servers: Vec<String>,
    fauxlack_memory: bool,
    asset_grant: Option<dekopon_capability::AssetConstraints>,
    jobs: bool,
    spawn_provider: Option<PathBuf>,
    route_conversation: Option<Value>,
    grant_progress: Option<bool>,
    fetch_host: Option<String>,
    script_timeout_ms: Option<u64>,
    steering: Option<&'static str>,
    shutdown_grace_ms: Option<u64>,
    max_concurrent_sessions: Option<usize>,
    token_budget: Option<u64>,
    max_duration_ms: Option<u64>,
    model_delay: Duration,
    model_hold: Option<ModelHold>,
    first_delta_hold: Option<ModelHold>,
}

async fn boot_in(
    directory: tempfile::TempDir,
    responses: Vec<Value>,
    progress_detail: &str,
    stream: bool,
) -> Fixture {
    boot_with(
        directory,
        responses,
        progress_detail,
        stream,
        &Timing::default(),
    )
    .await
}

fn configure_gh(config: &mut Value, policies: &mut String, api: &str, capabilities: &[&str]) {
    config["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!(provider("gh")));
    config["providerSettings"]["gh"] = json!({"baseUrl":format!("{api}/api/v3")});
    let authority = reqwest::Url::parse(api).unwrap().authority().to_owned();
    config["capabilities"]["gh"] = json!({
        "constraints":{"timeoutMs":30000,"http":{"allowedHosts":[authority],"allowedMethods":["GET"],"maxRequests":1,"maxRequestBytes":16384,"maxResponseBytes":65536,"allowPlaintextLoopback":true}},
        "capabilities": {}
    });
    for capability in capabilities {
        config["capabilities"]["gh"]["capabilities"][*capability] = json!({});
        for principal in ["alice", "team"] {
            policies.push_str(&format!(r#"
@id("{capability}-{principal}")
permit(principal == Dekopon::Principal::"{principal}", action == Dekopon::Action::"{capability}", resource == Dekopon::Provider::"gh") when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" }};
"#));
        }
    }
}

fn configure_gateway_actions(broker: &mut Value, policies: &mut String, timing: &Timing) {
    let mut actions = Vec::new();
    let progress = timing.grant_progress;
    if timing.wakes.is_some() || timing.subscriptions.is_some() {
        actions.extend([
            "schedule-wake",
            "watch",
            "repeat",
            "schedule-digest",
            "list-wakes",
            "cancel-wake",
            "subscribe",
            "follow",
            "follow-comments",
            "list-subscriptions",
            "cancel-subscription",
            "check-watch",
            "deliver-wake",
        ]);
    }
    if progress.is_some() {
        actions.push("progress");
    }
    if actions.is_empty() {
        return;
    }
    broker["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!(provider("gateway-actions")));
    let mut capabilities = serde_json::Map::new();
    for name in actions {
        let condition = match (&timing.subscriptions, name) {
            (Some(settings), "subscribe") => settings.subscribe,
            (Some(settings), "follow") => settings.follow,
            (Some(settings), "deliver-wake") => settings.deliver,
            _ => "true",
        };
        let id = format!("gateway-actions.{name}");
        capabilities.insert(id.clone(), json!({}));
        use std::fmt::Write as _;
        writeln!(policies, r#"
@id("fixture-{name}")
permit(principal, action == Dekopon::Action::"{id}", resource == Dekopon::Provider::"gateway-actions")
when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" && ({condition}) }};
"#).unwrap();
    }
    if let Some(settings) = &timing.subscriptions {
        if settings.route_events.is_some() {
            broker["identities"][0]["attestor"]["namespaces"]
                .as_array_mut()
                .unwrap()
                .extend([
                    json!("drn:github:repo:acme:*"),
                    json!("drn:github:repo-id::*"),
                ]);
            broker["principals"]["widget"] =
                json!({"subjects":["drn:github:repo:acme:widget"],"use":["triage"]});
            broker["toolSets"]["triage"] =
                json!({"agents":["triage"],"actions":["cli-probe.upper"]});
            policies.push_str(r#"
@id("widget-triage")
permit(principal == Dekopon::Principal::"widget", action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"triage");
@id("widget-read")
permit(principal == Dekopon::Principal::"widget", action == Dekopon::Action::"cli-probe.upper", resource == Dekopon::Provider::"cli-probe") when { context.agent == "triage" };
"#);
        }
        broker["identities"][0]["attestor"]["namespaces"]
            .as_array_mut()
            .unwrap()
            .extend([json!("drn:github:user::*"), json!("drn:github:user-id::*")]);
        if settings.register_visitor {
            broker["principals"]["bob"]["subjects"]
                .as_array_mut()
                .unwrap()
                .push(json!("drn:github:user-id::923"));
        }
        broker["principals"][settings.writer]["use"] = broker["principals"]["bob"]["use"].clone();
        broker["principals"][settings.writer]["subjects"]
            .as_array_mut()
            .unwrap()
            .push(json!("drn:github:user-id::42424242"));
        broker["principals"]["bob"]["subjects"]
            .as_array_mut()
            .unwrap()
            .push(json!("drn:github:user::oldname"));
        broker["principals"]["alice"]["subjects"]
            .as_array_mut()
            .unwrap()
            .extend([
                json!("drn:github:user::alice"),
                json!("drn:github:user-id::12121212"),
            ]);
        policies.push_str(settings.policy);
        if let Some(api) = &settings.github_api {
            configure_gh(
                broker,
                policies,
                api,
                &["gh.branch.read", "gh.content.read"],
            );
        }
    }
    if progress == Some(false) {
        policies.push_str(
            r#"
@id("fixture-deny-progress")
forbid(principal, action == Dekopon::Action::"gateway-actions.progress", resource);
"#,
        );
    }
    broker["capabilities"]["gateway-actions"] =
        json!({"constraints": {"timeoutMs": 2_000}, "capabilities": capabilities});
}

fn fixture_broker(directory: &Path, uid: u32, timing: &Timing) -> (Value, String) {
    let mut policies = broker_policies();
    let mut broker_document = broker_config(directory, uid);
    if let Some(component) = &timing.spawn_provider {
        broker_document["providers"][0] = json!(component);
        broker_document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.write"] = json!({});
        policies = policies.replace("cli-probe.upper", "cli-probe.write");
    }
    if !timing.fauxlack_servers.is_empty() {
        fauxlack::configure_broker(
            &mut broker_document,
            &mut policies,
            &timing.fauxlack_servers,
        );
        if let Some(grant) = &timing.asset_grant {
            broker_document["capabilities"]["http-probe"]["constraints"]["asset"] = json!(grant);
        }
    }
    if timing.wakes.is_some() && timing.fauxlack.is_some() {
        digests::configure_broker(
            &mut broker_document,
            &mut policies,
            timing.digest_api.as_deref(),
        );
    }
    if let Some(host) = &timing.fetch_host {
        broker_document["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!(provider("http-probe")));
        broker_document["capabilities"]["http-probe"] = json!({
            "constraints": {"timeoutMs": 30_000, "http": {
                "allowedHosts": [host], "allowedMethods": ["GET"], "maxRequests": 1,
                "maxRequestBytes": 16_384, "maxResponseBytes": 65_536, "allowPlaintextLoopback": true
            }},
            "capabilities": {"http-probe.fetch": {}}
        });
        policies.push_str(&format!(r#"
@id("fixture-fetch")
permit(principal, action == Dekopon::Action::"http-probe.fetch", resource == Dekopon::Provider::"http-probe")
when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" }};
"#));
    }
    configure_gateway_actions(&mut broker_document, &mut policies, timing);
    if timing.fauxlack.is_some() {
        for entry in broker_document["providers"].as_array_mut().unwrap() {
            let source = Path::new(entry.as_str().unwrap());
            let private = directory.join(source.file_name().unwrap());
            write_owner_only(&private, &fs::read(source).expect("provider fixture"));
            *entry = json!(private);
        }
    }
    (broker_document, policies)
}

fn fixture_catalog(timing: &Timing) -> String {
    let catalog = catalog_text();
    if timing.subscriptions.is_some() {
        return subscriptions::with_route_agent(catalog);
    }
    catalog
}

fn undeclare_fauxlack(config: &mut Value) {
    config.as_object_mut().expect("settings").remove("fauxlack");
}

fn configure_limits(route: &mut Value, timing: &Timing) {
    if let Some(max_duration) = timing.max_duration_ms {
        route["limits"]["maxDurationMs"] = json!(max_duration);
    }
    if timing.spawn_provider.is_some() {
        route["limits"]["maxCapabilityCalls"] = json!(16);
    }
    if let Some(timeout) = timing.script_timeout_ms {
        route["limits"]["scriptTimeoutMs"] = json!(timeout);
    }
    if timing.jobs {
        route["limits"]["backgroundJobMaxRuntimeMs"] = json!(20_000);
    }
}

async fn boot_with(
    directory: tempfile::TempDir,
    responses: Vec<Value>,
    progress_detail: &str,
    stream: bool,
    timing: &Timing,
) -> Fixture {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-gatewayd").into());
    let uid = dekopon_brokerd::current_uid();

    let broker_path = directory.path().join("broker.json");
    let (broker_document, policies) = fixture_broker(directory.path(), uid, timing);
    write_owner_only(
        &directory.path().join("policies.cedar"),
        policies.as_bytes(),
    );
    write_owner_only(
        &broker_path,
        &serde_json::to_vec(&broker_document).expect("broker config serializes"),
    );
    let (stop_broker, broker_stopped) = oneshot::channel::<()>();
    let mut broker = tokio::spawn(dekopon_brokerd::run(
        broker_path,
        async move {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "a dropped sender means the fixture went away, which is the same instruction \
                      to shut down as a delivered one"
            )]
            let _ = broker_stopped.await;
        },
        dekopon_brokerd::ShutdownDeadline::default(),
    ));
    wait_for_socket(&directory.path().join("broker.sock"), &mut broker).await;

    write_owner_only(
        &directory.path().join("dekopon.yaml"),
        fixture_catalog(timing).as_bytes(),
    );
    let SpawnedModel {
        endpoint,
        requests: model_requests,
        prompts: model_prompts,
        authorizations: model_authorizations,
        worker: model,
    } = spawn_model(
        responses,
        timing.model_delay,
        timing.model_hold.clone(),
        timing.first_delta_hold.clone(),
    );
    let gateway_path = directory.path().join("dekopon-gatewayd.json");
    let mut config = gateway_config_with(directory.path(), uid, &endpoint, progress_detail, stream);
    if let Some(steering) = timing.steering {
        config["routes"][0]["steering"] = json!(steering);
    }
    if let Some(grace) = timing.shutdown_grace_ms {
        config["shutdownGraceMs"] = json!(grace);
    }
    if let Some(conversation) = &timing.route_conversation {
        config["routes"][0]["conversation"] = conversation.clone();
    }
    if let Some(max_concurrent) = timing.max_concurrent_sessions {
        config["sessions"]["maxConcurrent"] = json!(max_concurrent);
    }
    if let Some(limit) = timing.token_budget {
        config["sessions"]["durable"] = json!({"path": directory.path().join("state.sqlite")});
        config["metering"] = json!({"budgets": {AGENT: {
            "meters": [{"kind": "rolling", "limit": limit, "period": "5h"}]
        }}});
    }
    if timing.fauxlack.is_some() {
        undeclare_fauxlack(&mut config);
    }
    if !timing.fauxlack_servers.is_empty() {
        fauxlack::configure_gateway(&mut config, &timing.fauxlack_servers);
        if timing.fauxlack_memory {
            for route in config["routes"].as_array_mut().unwrap() {
                route["memory"] = json!({"mode":"persistent"});
            }
        }
    }
    if let Some(settings) = &timing.subscriptions {
        settings.configure_gateway(directory.path(), &mut config);
    }
    if let Some(rows) = &timing.wakes {
        configure_wakes(directory.path(), rows, &mut config);
        if timing.fauxlack.is_none() {
            config["sessions"]["wakes"]["minWatchIntervalMs"] = json!(4_000);
        }
    }
    if progress_detail == "off" {
        config["transports"][0]["indicators"]["progress"] = json!("off");
    }
    configure_limits(&mut config["routes"][0], timing);
    write_owner_only(
        &gateway_path,
        &serde_json::to_vec(&config).expect("gateway config serializes"),
    );
    let (stop_gateway, gateway_stopped) = oneshot::channel::<()>();
    let service = timing.fauxlack.clone();
    let mut gateway = tokio::spawn(async move {
        let shutdown = async move {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "dropping the fixture also requests shutdown"
            )]
            let _ = gateway_stopped.await;
        };
        if let Some(service) = service {
            return dekopon_gatewayd::run_fauxlack(gateway_path, shutdown, service, 32).await;
        }
        dekopon_gatewayd::run(
            gateway_path,
            futures_util::stream::once(shutdown),
            Duration::ZERO,
            32,
        )
        .await
    });
    if timing.fauxlack.is_none() {
        wait_for_socket(&directory.path().join(SOCKET), &mut gateway).await;
    }
    if let Some(chat) = &timing.fauxlack {
        for server in &timing.fauxlack_servers {
            chat.server(server)
                .attached("udekopon")
                .await
                .expect("fauxlack bot attached");
        }
    }

    Fixture {
        model,
        directory,
        broker,
        stop_broker,
        gateway,
        stop_gateway,
        model_requests,
        model_prompts,
        model_authorizations,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unbounded_jq_allocation_does_not_stop_the_next_gateway_message() {
    let _audit = Audit::unread().await;
    let fixture = boot(vec![
        bash_tool_call("call-1", "echo '{}' | jq '[range(0;1000000000)]'"),
        final_answer("The filter failed."),
        final_answer("Still here."),
    ])
    .await;
    let socket = fixture.socket();
    let first = tokio::task::spawn_blocking(move || ask(&socket, "run filter"))
        .await
        .expect("first reply");
    assert_eq!(first, "The filter failed.");
    let tool = fixture
        .prompt(1)
        .into_iter()
        .find_map(|(role, content)| (role == "tool").then_some(content))
        .expect("tool response");
    assert!(
        tool.contains("the script needed more than 256 MiB of memory"),
        "{tool}"
    );
    let socket = fixture.socket();
    let second = tokio::task::spawn_blocking(move || ask(&socket, "still there?"))
        .await
        .expect("second reply");
    assert_eq!(second, "Still here.");
    let _directory = fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn direct_and_provider_spawned_scripts_join_checks_by_job_number() {
    let audit = Audit::exclusive().await;
    let collect = r#"
sleep 2 && echo green &
first=$!
sleep 1 && echo red && false &
second=$!
checks=$(jq -nc --arg id "$first" '{($id): "build"}')
checks=$(echo "$checks" | jq -c --arg id "$second" '. + {($id): "lint"}')
wait
combined=$({ jobs --result "$first"; jobs --result "$second"; } | jq -rs --arg checks "$checks" 'map([($checks | fromjson)[.id | tostring], .output, .exit] | join("=")) | join(",")')
echo "$combined"
test "$combined" = "build=green=0,lint=red=1"
"#;
    let directory = temporary();
    let component = directory.path().join("spawn.wasm");
    write_owner_only(
        &component,
        &fs::read(spawn_component::component_for(collect).path()).unwrap(),
    );
    let fixture = boot_with(
        directory,
        vec![
            bash_tool_call("direct", collect),
            bash_tool_call("spawn", "probe"),
            final_answer("done"),
        ],
        "off",
        false,
        &Timing {
            jobs: true,
            spawn_provider: Some(component),
            ..Timing::default()
        },
    )
    .await;
    let socket = fixture.socket();
    let reply = tokio::task::spawn_blocking(move || ask(&socket, "check both"))
        .await
        .unwrap();
    assert_eq!(reply, "done");
    let direct = fixture.tool_result("direct");
    assert!(direct.contains("build=green=0,lint=red=1"), "{direct}");
    let spawned = fixture.tool_result("spawn");
    assert!(spawned.contains("[exit code: 0]"), "{spawned}");
    let records = audit
        .capture
        .events_where("job", &[("message", "job.finished")]);
    let finished = records
        .iter()
        .map(|record| {
            (
                record.field("job.id").unwrap(),
                record.field("job.outcome").unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        finished,
        [
            ("2", "failed"),
            ("1", "succeeded"),
            ("4", "failed"),
            ("3", "succeeded")
        ]
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsent_gateway_job_leg_survives_a_broker_restart_and_a_fresh_connection_succeeds() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![
            bash_tool_call("job-1", "probe upper --text restarted & wait"),
            final_answer("The job finished."),
            final_answer("Fresh connection succeeded."),
        ],
        "plain",
        true,
        &Timing {
            model_hold: Some(hold.clone()),
            jobs: true,
            ..Timing::default()
        },
    )
    .await;
    let Fixture {
        model,
        directory,
        broker,
        stop_broker,
        gateway,
        stop_gateway,
        model_requests,
        model_prompts,
        model_authorizations: _,
    } = fixture;
    let socket = directory.path().join(SOCKET);
    let asking = tokio::task::spawn_blocking({
        let socket = socket.clone();
        move || ask(&socket, "run the job")
    });
    hold.wait_until_entered().await;
    stop_broker.send(()).expect("old broker is serving");
    broker
        .await
        .expect("old broker joins")
        .expect("old broker drains");
    assert!(!directory.path().join("broker.sock").exists());
    hold.release();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!directory.path().join("broker.sock").exists());
    let (stop_new, stopped_new) = oneshot::channel::<()>();
    let path = directory.path().join("broker.json");
    let mut new_broker = tokio::spawn(dekopon_brokerd::run(
        path,
        async move {
            stopped_new.await.expect("replacement shutdown requested");
        },
        dekopon_brokerd::ShutdownDeadline::default(),
    ));
    wait_for_socket(&directory.path().join("broker.sock"), &mut new_broker).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), asking)
            .await
            .expect("job reply deadline")
            .expect("job reply task"),
        "The job finished."
    );
    let tool = model_prompts.lock()[1]["messages"]
        .as_array()
        .expect("second model request")
        .iter()
        .find(|message| message["role"] == "tool")
        .expect("job result delivered")["content"]
        .as_str()
        .expect("tool text")
        .to_owned();
    assert!(tool.contains("[exit code: 0]"), "job completed: {tool}");
    assert_eq!(model_requests.load(Ordering::SeqCst), 2);
    assert!(
        audit
            .find(
                "broker.execution",
                &[
                    ("capability.id", "cli-probe.upper"),
                    ("outcome", "Succeeded")
                ]
            )
            .is_some(),
        "job executed against the replacement broker"
    );
    let fresh = tokio::task::spawn_blocking(move || ask(&socket, "fresh turn"));
    assert_eq!(
        fresh.await.expect("fresh reply"),
        "Fresh connection succeeded."
    );
    stop_gateway.send(()).expect("gateway serving");
    gateway
        .await
        .expect("gateway joins")
        .expect("gateway drains");
    stop_new.send(()).expect("replacement broker serving");
    new_broker
        .await
        .expect("replacement joins")
        .expect("replacement drains");
    drop(model);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chat_message_reaches_a_provider_under_the_senders_own_principal() {
    let audit = Audit::exclusive().await;
    let fixture = boot(vec![
        bash_tool_call("call-1", "probe upper --text hi | jq -r .text"),
        final_answer("The capability upper-cased hi."),
    ])
    .await;

    let socket = fixture.socket();
    let reply = tokio::task::spawn_blocking(move || ask(&socket, "say hi"))
        .await
        .expect("the request completes");
    assert_eq!(reply, "The capability upper-cased hi.");
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 2);
    let tool_output = fixture
        .prompt(1)
        .into_iter()
        .find_map(|(role, content)| (role == "tool").then_some(content))
        .expect("second model turn carries the command output");
    assert!(
        tool_output.lines().any(|line| line == "HI"),
        "the provider ran and upper-cased its text: {tool_output}"
    );

    let _directory = fixture.shutdown().await;

    let principal = format!("{MAPPED_PRINCIPAL:?}");
    let via = format!("{GATEWAY_PRINCIPAL:?}");
    let subject = format!("{MAPPED_SUBJECT:?}");
    let agent = format!("{AGENT:?}");
    audit
        .find(
            "broker.execution",
            &[
                ("capability.id", "cli-probe.upper"),
                ("principal", &principal),
                ("via", &via),
                ("subject", &subject),
                ("actor.kind", "\"agent\""),
                ("actor.id", &agent),
                ("outcome", "Succeeded"),
            ],
        )
        .unwrap_or_else(|| {
            panic!(
                "an execution record names the sender: {:#?}",
                audit.records()
            )
        });

    audit
        .find(
            "broker.decision",
            &[
                ("decision.allowed", "true"),
                ("principal", &principal),
                ("via", &via),
            ],
        )
        .unwrap_or_else(|| panic!("a decision record exists: {:#?}", audit.records()));
    let records = audit.broker_records().concat();
    assert!(!records.contains("say hi"), "{records}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_replays_attributed_history_across_two_principals() {
    let audit = Audit::exclusive().await;
    let fixture = boot_any_kind(vec![
        final_answer("Two things broke."),
        bash_tool_call(
            "shared-participant-probe",
            "probe upper --text second-participant | jq -r .text",
        ),
        final_answer("The second one was the database."),
    ])
    .await;

    let socket = fixture.socket();
    let (first, second) = tokio::task::spawn_blocking(move || {
        let first = post(&socket, "alice", "team", None, "@dekopon what broke?");
        let thread = first[0]["posted"]["thread"].as_str();
        let second = post(
            &socket,
            "bob",
            "team",
            thread,
            "@dekopon and the second one?",
        );
        (first, second)
    })
    .await
    .expect("both participants' requests complete");
    assert_eq!(answer(&first), "Two things broke.");
    assert_eq!(answer(&second), "The second one was the database.");

    let first_prompt =
        format!("[gateway: authenticated participant: {MAPPED_PRINCIPAL}]\n@dekopon what broke?");
    let second_prompt = format!(
        "[gateway: authenticated participant: {OTHER_MAPPED_PRINCIPAL}]\n@dekopon and the second one?"
    );
    let mut follow_up = fixture.prompt(1);
    let (_, current) = follow_up.last_mut().expect("current user context");
    let (payload, sample) = current
        .rsplit_once("\n\n[gateway: time ")
        .expect("gateway time reference follows the current payload");
    assert!(sample.ends_with("Z]") && !sample.contains('\n'));
    *current = payload.to_owned();
    assert_eq!(
        follow_up,
        vec![
            (
                "system".to_owned(),
                "Answer in one short sentence. You have no authority of your own.".to_owned(),
            ),
            ("user".to_owned(), first_prompt),
            ("assistant".to_owned(), "Two things broke.".to_owned()),
            ("system".to_owned(), FIDELITY_NOTICE.to_owned()),
            ("user".to_owned(), second_prompt),
        ],
        "the second authenticated principal receives one shared, provenance-labelled transcript"
    );
    assert!(
        fixture
            .prompt(1)
            .iter()
            .all(|(_, content)| !content.contains(MAPPED_SUBJECT)
                && !content.contains(OTHER_MAPPED_SUBJECT)),
        "the label names the broker principal, never the platform id"
    );
    let tool_output = fixture
        .prompt(2)
        .into_iter()
        .find_map(|(role, content)| (role == "tool").then_some(content))
        .expect("the second participant's follow-up turn carries the command output");
    assert!(
        tool_output.lines().any(|line| line == "SECOND-PARTICIPANT"),
        "the second participant's command ran and upper-cased its text: {tool_output}"
    );

    let _directory = fixture.shutdown().await;
    assert!(
        audit
            .find(
                "broker.decision",
                &[("principal", &format!("{OTHER_MAPPED_PRINCIPAL:?}"))]
            )
            .is_some(),
        "the second participant still receives an independent broker decision: {:#?}",
        audit.records()
    );
    let records = audit.broker_records().concat();
    assert!(!records.contains("what broke"), "{records}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unmapped_subject_is_refused_before_a_model_is_ever_asked() {
    let audit = Audit::exclusive().await;
    let fixture = boot(vec![final_answer("this must never be reached")]).await;

    let socket = fixture.socket();
    let lines =
        tokio::task::spawn_blocking(move || post(&socket, "carol", "dcarol", None, "say hi"))
            .await
            .expect("the request completes");
    assert_eq!(
        answer(&lines),
        "I only answer people my operator has let in. You're not on the list, so I'll pass."
    );
    assert_eq!(
        fixture.model_requests.load(Ordering::SeqCst),
        0,
        "an unauthorized subject must not cost a model call"
    );

    let _directory = fixture.shutdown().await;
    let subject = format!("{UNMAPPED_SUBJECT:?}");
    let proposed = audit
        .records()
        .into_iter()
        .filter(|record| {
            has(record, "subject", &subject)
                && (has(record, "audit.event", "\"broker.decision\"")
                    || has(record, "audit.event", "\"broker.execution\""))
        })
        .collect::<Vec<_>>();
    assert!(proposed.is_empty(), "{proposed:#?}");
}

fn tool_run() -> Vec<Value> {
    vec![
        bash_tool_call("call-1", "probe upper --text hi | jq -r .text"),
        final_answer("The capability upper-cased hi."),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_cancels_the_session_running_in_that_conversation() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_held(tool_run(), &hold).await;
    let socket = fixture.socket();

    let asking = tokio::task::spawn_blocking({
        let socket = socket.clone();
        move || post(&socket, "alice", "dalice", None, "say hi")
    });
    for _ in 0..6_000 {
        if fixture.model_requests.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        fixture.model_requests.load(Ordering::SeqCst) > 0,
        "the session never reached the model, so there was nothing to stop"
    );
    let stopping =
        tokio::task::spawn_blocking(move || post(&socket, "alice", "dalice", None, "stop"));
    let cancelled = audit
        .wait_for_gateway_event("gateway_session_stop_requested")
        .await;
    assert!(
        cancelled,
        "the word reached the gateway but stopped no session: {:?}",
        audit.records()
    );
    let requested = audit
        .records()
        .into_iter()
        .find(|record| has(record, "event", "\"gateway_session_stop_requested\""))
        .unwrap_or_else(|| panic!("the recorded stop is readable: {:?}", audit.records()));
    assert!(
        has(&requested, "via", "\"stop-reply\""),
        "the stop record names the affordance that stopped the session: {requested}"
    );
    let lines = asking.await.expect("the cancelled request answers");
    hold.release();

    assert_eq!(
        answer(&lines),
        "Stopped. Anything I already did was not undone.",
        "the policy is the only terminal writer on a cancel: {lines:?}"
    );
    stopping.await.expect("the stop word is delivered");
    fixture.shutdown().await;
}

struct GatewayChild(std::process::Child);

impl GatewayChild {
    fn spawn(config: &Path, log: &Path) -> Self {
        Self(
            std::process::Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
                .arg("--config")
                .arg(config)
                .stdout(fs::File::create(log).expect("log file"))
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("gateway subprocess"),
        )
    }
}

impl Drop for GatewayChild {
    fn drop(&mut self) {
        if let Err(error) = self.0.kill() {
            eprintln!("test gateway kill: {error}");
        }
        if let Err(error) = self.0.wait() {
            eprintln!("test gateway wait: {error}");
        }
    }
}

async fn slack_that_refuses(refusing: Arc<AtomicBool>) -> impl Fn(&str) -> Value {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the Slack stand-in binds");
    let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
    let answers = axum::Router::new().fallback(move || {
        let error = if refusing.load(Ordering::SeqCst) {
            "invalid_auth"
        } else {
            "internal_error"
        };
        async move { json!({"ok": false, "error": error}).to_string() }
    });
    tokio::spawn(axum::serve(listener, answers).into_future());
    move |name| {
        json!({
            "name": name, "kind": "slackSocketMode", "endpoint": endpoint,
            "appTokenEnv": "PATH", "botTokenEnv": "PATH"
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_healthy_chat_outlives_a_refused_peer_and_a_refused_chat_alone_exits_nonzero() {
    let fixture = boot(vec![
        final_answer("Healthy transport answered."),
        final_answer("Still answering."),
    ])
    .await;
    let directory = fixture.directory.path();
    let mut config: Value = serde_json::from_slice(
        &fs::read(directory.join("dekopon-gatewayd.json")).expect("gateway config"),
    )
    .expect("config JSON");
    let healthy = directory.join("second.sock");
    let refusing = Arc::new(AtomicBool::new(false));
    let slack = slack_that_refuses(Arc::clone(&refusing)).await;
    config["fauxlack"]["socketPath"] = json!(healthy);
    config["transports"]
        .as_array_mut()
        .expect("transports")
        .push(slack("recovering"));
    config["shutdownGraceMs"] = json!(100);
    let path = directory.join("recovery.json");
    write_owner_only(
        &path,
        &serde_json::to_vec(&config).expect("config serializes"),
    );
    let log_path = directory.join("child.log");
    let mut child = GatewayChild::spawn(&path, &log_path);
    let logged = |event: &str| {
        fs::read_to_string(&log_path)
            .expect("subprocess logs")
            .contains(event)
    };
    tokio::time::timeout(Duration::from_secs(60), async {
        while !logged("gateway_transport_connected") || UnixStream::connect(&healthy).is_err() {
            assert!(
                child.0.try_wait().expect("child status").is_none(),
                "gateway must stay alive during recovery"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("healthy listener starts independently");
    let socket = healthy.clone();
    let reply = tokio::task::spawn_blocking(move || ask(&socket, "answer while the peer retries"))
        .await
        .expect("healthy request");
    assert_eq!(reply, "Healthy transport answered.");

    tokio::time::timeout(Duration::from_secs(60), async {
        while !logged("gateway_transport_recovering") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the peer reports that it is recovering");
    refusing.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(60), async {
        while !logged("gateway_transport_down") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the refused peer is reported down");
    let reply =
        tokio::task::spawn_blocking(move || ask(&healthy, "answer after the peer was refused"))
            .await
            .expect("healthy request");
    assert_eq!(reply, "Still answering.");
    assert!(
        child.0.try_wait().expect("child status").is_none(),
        "a refused peer does not stop the gateway"
    );
    drop(child);

    config["transports"] = json!([slack("dev")]);
    write_owner_only(
        &path,
        &serde_json::to_vec(&config).expect("config serializes"),
    );
    let log_path = directory.join("alone.log");
    let mut child = GatewayChild::spawn(&path, &log_path);
    let status = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(status) = child.0.try_wait().expect("child status") {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a refused chat with no peer exits promptly");
    assert_eq!(status.code(), Some(1));
    let logs = fs::read_to_string(log_path).expect("subprocess logs");
    for event in ["gateway_stopped", "gateway_exit", "transport-failed"] {
        assert!(logs.contains(event), "missing {event}: {logs}");
    }
    fixture.shutdown().await;
}

#[path = "gateway/budgets.rs"]
mod budgets;

#[path = "gateway/env_file.rs"]
mod env_file;

#[path = "gateway/fauxlack.rs"]
mod fauxlack;

#[path = "gateway/progress.rs"]
mod progress;

#[path = "gateway/pretend.rs"]
mod pretend;

#[path = "gateway/script_process.rs"]
mod script_process;

#[path = "gateway/subscriptions.rs"]
mod subscriptions;

fn configure_store(directory: &Path, config: &mut Value) {
    let state = directory.join("state");
    config["sessions"]["wakes"] = json!({});
    config["sessions"]["durable"] = json!({"path": state.join("state.sqlite")});
    config["sessions"]["memory"] = json!({"path": directory.join("journal")});
    config["sessions"]["assets"] = json!({"path": directory.join("assets")});
    for route in config["routes"].as_array_mut().unwrap() {
        route["memory"] = json!({"mode": "persistent", "summaries": "off"});
    }
    fs::create_dir_all(&state).unwrap();
}

fn configure_wakes(directory: &Path, rows: &[Value], config: &mut Value) {
    configure_store(directory, config);
    let state = directory.join("state");
    for name in ["state.sqlite", "state.sqlite-wal", "state.sqlite-shm"] {
        match fs::remove_file(state.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("reset {name}: {error}"),
        }
    }
    if !rows.is_empty() {
        seed_wakes(&state.join("state.sqlite"), rows);
    }
}

fn seed_wakes(path: &Path, rows: &[Value]) {
    let mut chats = std::collections::BTreeMap::<String, Vec<&Value>>::new();
    for row in rows {
        let chat = &row["anchor"]["conversation"];
        let key = json!([chat["container"], chat["id"], chat["thread"]]);
        let transport = row["anchor"]["transport"].as_str().unwrap();
        chats
            .entry(format!("{transport}:{key}"))
            .or_default()
            .push(row);
    }
    let connection = rusqlite::Connection::open(path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE conversations (
                key TEXT PRIMARY KEY NOT NULL,
                version INTEGER NOT NULL,
                snapshot TEXT NOT NULL,
                updated_ms INTEGER NOT NULL
            ) STRICT;
            CREATE TABLE retained_follows (
                key TEXT PRIMARY KEY NOT NULL,
                marker TEXT NOT NULL
            ) STRICT;
            CREATE TABLE meta (
                name TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            ) STRICT;
            PRAGMA user_version = 1;",
        )
        .unwrap();
    for (key, wakes) in chats {
        connection
            .execute(
                "INSERT INTO conversations VALUES (?1, 1, ?2, 0)",
                [key, json!({"wakes": wakes}).to_string()],
            )
            .unwrap();
    }
}

fn stored_wakes(directory: &Path) -> Vec<Value> {
    let path = directory.join("state").join("state.sqlite");
    let connection = rusqlite::Connection::open(&path).expect("the stopped gateway's store opens");
    let mut statement = connection
        .prepare("SELECT snapshot FROM conversations ORDER BY key")
        .unwrap();
    let snapshots: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut rows: Vec<Value> = snapshots
        .iter()
        .flat_map(|snapshot| {
            serde_json::from_str::<Value>(snapshot).unwrap()["wakes"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .collect();
    rows.sort_by_key(|row| row["id"].as_u64());
    rows
}

#[path = "gateway/digests.rs"]
mod digests;
