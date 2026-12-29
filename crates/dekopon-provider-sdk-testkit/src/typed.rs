use std::{
    any::TypeId,
    collections::{HashMap, VecDeque},
    io::Read as _,
    marker::PhantomData,
    net::SocketAddr,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerInvocationFailure, BrokerProviderRegistry,
    HostCallRejection, ScriptRequest, TestImports, TestWorkspace, TestWorkspaceSession,
    UpcallStdin,
};
use dekopon_broker_protocol::{ChildUsage, UpcallExit};
use dekopon_capability::{
    AssetConstraints, ChatSlot, ChatSlotValues, ExecutionConstraints, HttpConstraints,
    ProposedInvocation, RequestTemplate, StorageAccess, broker::AuthorizationGate,
};
use dekopon_concurrency::offload;
use dekopon_core::{Actor, AgentId, InvocationId, TraceId};
use dekopon_http_host::{LoopbackHttpsPin, PolicyViolation, test_transport::Transport};
use dekopon_provider_sdk::provider::{
    self, Exit, Header, HttpError, HttpErrorCode, NativeChild, NativeChildStdin, NativeExit,
    NativeStdio, NativeWorkspace, Port, Provider, Request, Response, StreamedRequest,
    StreamedResponse,
};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    assets::{Fixtures, InputAsset},
    web_socket::SocketScript,
};
use dekopon_provider_sdk::web_socket as ws;

type RuntimeSlot = OnceLock<std::io::Result<tokio::runtime::Runtime>>;
static RUNTIME: RuntimeSlot = OnceLock::new();
type CacheKey = (TypeId, PathBuf);
type ComponentCache =
    Mutex<HashMap<CacheKey, Vec<(BrokerHostLimits, Arc<BrokerProviderRegistry>)>>>;
static COMPONENTS: OnceLock<ComponentCache> = OnceLock::new();

pub(crate) fn cached_registry<P: Provider>(
    runtime: &tokio::runtime::Runtime,
    component: PathBuf,
    limits: BrokerHostLimits,
) -> Result<Arc<BrokerProviderRegistry>, dekopon_broker_host::BrokerHostError> {
    let key = (TypeId::of::<P>(), component.clone());
    let cache = COMPONENTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut entries = cache.lock();
    let configurations = entries.entry(key).or_default();
    if let Some((_, cached)) = configurations.iter().find(|(cached, _)| *cached == limits) {
        return Ok(Arc::clone(cached));
    }
    let loaded =
        Arc::new(runtime.block_on(BrokerProviderRegistry::load([component], limits.clone()))?);
    configurations.push((limits, Arc::clone(&loaded)));
    Ok(loaded)
}

pub(crate) fn runtime() -> std::io::Result<&'static tokio::runtime::Runtime> {
    cached_runtime(&RUNTIME)
}

#[test]
fn runtime_startup_failure_keeps_the_io_cause() {
    static FAILED: RuntimeSlot = OnceLock::new();
    let kind = std::io::ErrorKind::PermissionDenied;
    FAILED.set(Err(kind.into())).unwrap();
    let error = cached_runtime(&FAILED).unwrap_err();
    assert_eq!(error.kind(), kind);
    assert!(error.get_ref().is_some());
}

#[expect(
    clippy::disallowed_methods,
    reason = "owner: the testkit's process-wide OnceLock; bound: one runtime per test process, ended with it"
)]
fn cached_runtime(slot: &'static RuntimeSlot) -> std::io::Result<&'static tokio::runtime::Runtime> {
    slot.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
    })
    .as_ref()
    .map_err(|error| std::io::Error::new(error.kind(), error))
}

#[derive(Clone, Debug)]
pub struct HttpScript {
    pub hostname: String,
    pub method: String,
    pub response: Response,
}

impl HttpScript {
    #[must_use]
    pub fn new(hostname: impl Into<String>, method: impl Into<String>, response: Response) -> Self {
        Self {
            hostname: hostname.into(),
            method: method.into(),
            response,
        }
    }
}

impl IntoIterator for HttpScript {
    type Item = Self;
    type IntoIter = std::iter::Once<Self>;

    fn into_iter(self) -> Self::IntoIter {
        std::iter::once(self)
    }
}

const UNEXPECTED_CHILD: &str = "unexpected child script";
const CHILD_INPUT_LIMIT: u64 = 1024 * 1024;
pub(crate) const HTTP_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ChildScript {
    pub script: String,
    pub status: u8,
    pub stdout: Vec<u8>,
    pub stderr: String,
    pub runs_for: Duration,
    pub fuel: u64,
    pub peak_memory_bytes: u64,
    pub calls: u32,
}

impl ChildScript {
    fn wall_micros(&self) -> u64 {
        u64::try_from(self.runs_for.as_micros()).unwrap_or(u64::MAX)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildRun {
    pub script: String,
    pub stdin: ChildInput,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChildInput {
    None,
    Inherit(Vec<u8>),
    Reader(Vec<u8>),
}

enum HttpFixture {
    Single(ScriptServer),
    Signed(crate::signed_download::Scenario),
    Ordered(Exchanges),
}

impl HttpFixture {
    fn configure(
        &self,
        imports: &mut TestImports,
        templates: Vec<RequestTemplate>,
    ) -> Result<Option<HttpConstraints>, HarnessError> {
        Ok(match self {
            Self::Single(server) => {
                imports.loopback_https_pin = Some(server.pin.clone());
                let mut http = http_constraints(
                    server.authority.clone(),
                    vec![server.method.clone()],
                    1,
                    templates,
                );
                http.web_socket = server.web_socket;
                Some(http)
            }
            Self::Signed(signed) => {
                signed.validate()?;
                imports.credential = Some(signed.credential()?);
                imports.http_transport = Some(signed.transport.clone());
                Some(signed.constraints(templates))
            }
            Self::Ordered(ordered) => {
                imports.http_transport = Some(ordered.transport.clone());
                ordered.constraints(templates)
            }
        })
    }
}

pub struct Run<P: Provider> {
    component: PathBuf,
    limits: BrokerHostLimits,
    clock: Option<SystemTime>,
    settings: Option<Value>,
    slots: ChatSlotValues,
    templates: Vec<RequestTemplate>,
    http: Option<Result<HttpFixture, HarnessError>>,
    assets: Option<AssetConstraints>,
    input_assets: Vec<InputAsset>,
    stdin: Option<Vec<u8>>,
    close_stdout_after: Option<usize>,
    children: VecDeque<ChildScript>,
    _provider: PhantomData<P>,
}

pub struct Harness<P: Provider>(PhantomData<P>);

impl<P: Provider> Harness<P> {
    #[must_use]
    pub fn get(component: impl AsRef<Path>) -> Run<P> {
        Run {
            component: component.as_ref().to_path_buf(),
            limits: BrokerHostLimits::default(),
            clock: None,
            settings: None,
            slots: ChatSlotValues::default(),
            templates: Vec::new(),
            http: None,
            assets: None,
            input_assets: Vec::new(),
            stdin: None,
            close_stdout_after: None,
            children: VecDeque::new(),
            _provider: PhantomData,
        }
    }

    #[must_use]
    pub fn compiled_identities() -> usize {
        COMPONENTS.get().map_or(0, |cache| {
            cache
                .lock()
                .keys()
                .filter(|key| key.0 == TypeId::of::<P>())
                .count()
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HttpMismatch {
    #[error("missing request")]
    Missing,
    #[error("extra request")]
    Extra,
    #[error("request differs from script")]
    Changed,
}

#[derive(Debug, thiserror::Error)]
pub enum HarnessError {
    #[error("HTTP step {step}: {problem}")]
    HttpExchange {
        step: usize,
        problem: HttpMismatch,
        #[source]
        failure: Option<Box<BrokerInvocationFailure>>,
    },
    #[error("component host failed: {0}")]
    Host(#[from] BrokerHostError),
    #[error("invocation failed: {0}")]
    Invocation(#[from] Box<BrokerInvocationFailure>),
    #[error("invalid fixture: {0}")]
    Fixture(&'static str),
    #[error("authorization failed: {0}")]
    Authorization(#[from] dekopon_capability::AuthorizationError),
    #[error("invalid identifier: {0}")]
    Identifier(#[from] dekopon_core::IdentifierError),
    #[error("asset fixture: {0}")]
    Asset(#[from] dekopon_http_host::asset::AssetIoError),
    #[error("HTTPS fixture TLS configuration: {0}")]
    Tls(#[from] rustls::Error),
    #[error("fixture I/O: {0}")]
    Io(#[from] std::io::Error),
}

impl<P: Provider> Run<P> {
    #[must_use]
    pub fn template(mut self, template: RequestTemplate) -> Self {
        self.templates.push(template);
        self
    }

    #[must_use]
    pub fn chat_slot(mut self, slot: ChatSlot, value: impl Into<String>) -> Self {
        self.slots.insert(slot, value.into());
        self
    }

    #[must_use]
    pub fn asset(
        mut self,
        id: u64,
        content_type: impl Into<String>,
        bytes: impl Into<Vec<u8>>,
    ) -> Self {
        self.input_assets.push(InputAsset {
            id,
            content_type: content_type.into(),
            bytes: bytes.into(),
        });
        self
    }

    #[must_use]
    pub fn assets(mut self, grant: AssetConstraints) -> Self {
        self.assets = Some(grant);
        self
    }

    #[must_use]
    pub fn host_limits(mut self, limits: BrokerHostLimits) -> Self {
        self.limits = limits;
        self
    }

    #[must_use]
    pub fn clock(mut self, instant: SystemTime) -> Self {
        self.clock = Some(instant);
        self
    }

    #[must_use]
    pub fn settings(mut self, settings: Value) -> Self {
        self.settings = Some(settings);
        self
    }

    #[must_use]
    pub fn signed_download(
        mut self,
        api: impl IntoIterator<Item = HttpScript>,
        storage: HttpScript,
        max_requests: u32,
    ) -> Self {
        self.http = Some(Ok(HttpFixture::Signed(
            crate::signed_download::Scenario::new(api.into_iter().collect(), storage, max_requests),
        )));
        self
    }

    #[must_use]
    pub fn web_socket(mut self, script: SocketScript) -> Self {
        self.http = Some(Reply::opening(script.answer.open()).and_then(|reply| {
            let mut server = serve_https(script.hostname, "GET".into(), reply)?;
            server.web_socket = Some(Default::default());
            Ok(HttpFixture::Single(server))
        }));
        self
    }

    #[must_use]
    pub fn http(mut self, script: HttpScript) -> Self {
        self.http = Some(
            serve_https(script.hostname, script.method, Reply::Http(script.response))
                .map(HttpFixture::Single),
        );
        self
    }

    #[must_use]
    pub fn http_sequence(
        mut self,
        hostname: impl Into<String>,
        exchanges: impl IntoIterator<Item = (Request, Response)>,
    ) -> Self {
        self.http = Some(Exchanges::new(hostname.into(), exchanges).map(HttpFixture::Ordered));
        self
    }

    #[must_use]
    pub fn child(mut self, script: ChildScript) -> Self {
        self.children.push_back(script);
        self
    }

    #[must_use]
    pub fn stdin(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.stdin = Some(bytes.into());
        self
    }

    #[must_use]
    pub fn close_stdout_after(mut self, bytes: usize) -> Self {
        self.close_stdout_after = Some(bytes);
        self
    }

    pub fn requests(&self) -> impl Fn() -> Vec<crate::ObservedRequest> + use<P> {
        let transport = match self.http.as_ref().and_then(|script| script.as_ref().ok()) {
            Some(HttpFixture::Signed(signed)) => Some(signed.transport.clone()),
            Some(HttpFixture::Ordered(ordered)) => Some(ordered.transport.clone()),
            Some(HttpFixture::Single(_)) | None => None,
        };
        move || {
            transport
                .as_ref()
                .map_or_else(Vec::new, |transport| transport.requests())
        }
    }

    #[must_use]
    pub fn origin(&self) -> Option<&str> {
        match self.http.as_ref()?.as_ref().ok()? {
            HttpFixture::Signed(signed) => Some(&signed.origin),
            HttpFixture::Ordered(ordered) => Some(&ordered.origin),
            HttpFixture::Single(server) => Some(&server.origin),
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only a guest exit is a captured result; every present and future host error remains a refusal"
    )]
    pub fn call(self, capability: &str, input: Value) -> Result<ComponentOutput, HarnessError> {
        let component = self.component.canonicalize()?;
        let runtime = runtime()?;
        let registry = cached_registry::<P>(runtime, component, self.limits.clone())?;
        let mut fixture = self.http.transpose()?;
        let signed_assets = match &fixture {
            Some(HttpFixture::Signed(_)) => Some(AssetConstraints::default()),
            Some(HttpFixture::Single(_) | HttpFixture::Ordered(_)) | None => None,
        };
        let fixtures = Fixtures::new(
            self.assets.as_ref().or(signed_assets.as_ref()),
            self.input_assets,
        )?;
        let mut assets = fixtures
            .as_ref()
            .map(|fixtures| fixtures.inputs(&input))
            .transpose()?
            .unwrap_or_default();
        let mut imports = TestImports {
            assets: fixtures.as_ref().map(|fixtures| fixtures.directory.clone()),
            clock: self.clock,
            settings: self.settings.as_ref().map(Value::to_string),
            ..TestImports::default()
        };
        let http = fixture
            .as_ref()
            .map(|fixture| fixture.configure(&mut imports, self.templates))
            .transpose()?
            .flatten();
        let proposal = ProposedInvocation::new(
            "typed-testkit-call".parse::<InvocationId>()?,
            capability.parse()?,
            Actor::Agent {
                agent: "typed-testkit".parse::<AgentId>()?,
            },
            TraceId::new(*b"dekopon-testkit!")
                .map_err(|_error| HarnessError::Fixture("trace ID"))?,
            input,
        );
        let authorized = AuthorizationGate::new().authorize(
            proposal,
            P::ID.parse()?,
            ExecutionConstraints {
                asset: self.assets,
                timeout_ms: self
                    .limits
                    .max_timeout
                    .as_millis()
                    .try_into()
                    .unwrap_or(u64::MAX),
                http,
                storage: None,
                secret_use: None,
            },
        )?;
        let (host_end, stdout) = std::os::unix::net::UnixStream::pair()?;
        let stdin = self
            .stdin
            .map(|bytes| {
                let (host, mut feeder) = std::os::unix::net::UnixStream::pair()?;
                Ok::<_, std::io::Error>((host, move || {
                    use std::io::Write;
                    drop(feeder.write_all(&bytes));
                }))
            })
            .transpose()?;
        let (stdin_end, feeder) = match stdin {
            Some((end, feeder)) => (Some(end.into()), Some(feeder)),
            None => (None, None),
        };
        let (upcalls, answers) = dekopon_concurrency::Queue::backpressure("testkit.upcalls", 1);
        assets.streams = Some(dekopon_broker_host::Streams {
            stdin: stdin_end,
            stdout: host_end.into(),
        });
        assets.upcalls = Some(upcalls);
        let children = self.children;
        let (result, captured, fed, answered) = runtime.block_on(async {
            let (capture, ready) = capture_stdout(stdout, self.close_stdout_after);
            ready
                .await
                .map_err(|_closed| HarnessError::Fixture("stdout reader startup"))?;
            let invoke =
                registry.invoke_with_test_imports(authorized, self.slots, assets, Some(&imports));
            let feed = feeder.map(offload);
            let (result, captured, answered) =
                tokio::join!(invoke, capture, answer_upcalls(answers, children));
            let fed = match feed {
                Some(task) => Some(task.await),
                None => None,
            };
            Ok::<_, HarnessError>((result, captured, fed, answered))
        })?;
        let http_request = match &mut fixture {
            Some(HttpFixture::Single(server)) => server.finish(self.limits.max_timeout),
            Some(HttpFixture::Ordered(ordered)) => {
                if let Some((step, problem)) = ordered.mismatch(result.as_ref().err()) {
                    return Err(HarnessError::HttpExchange {
                        step,
                        problem,
                        failure: result.err().map(Box::new),
                    });
                }
                Ok(None)
            }
            Some(HttpFixture::Signed(_)) | None => Ok(None),
        };
        if fed.is_some_and(|result| result.is_err()) {
            return Err(HarnessError::Fixture("stdin feeder"));
        }
        let children = answered?;
        let stdout = captured.map_err(|_error| HarnessError::Fixture("stdout capture"))??;
        if stdout.len() > 16 * 1024 * 1024 {
            return Err(HarnessError::Fixture("stdout exceeds capture limit"));
        }
        let (status, stderr, http_calls, assets) = match result {
            Ok(output) => (0, output.stderr, output.http_calls, output.assets),
            Err(failure) => match *failure.error {
                BrokerHostError::ProviderFailure { status, stderr, .. } => {
                    (status, stderr, failure.http_calls, Default::default())
                }
                error => {
                    return Err(Box::new(BrokerInvocationFailure {
                        error: Box::new(error),
                        ..failure
                    })
                    .into());
                }
            },
        };
        Ok(ComponentOutput {
            status,
            stdout,
            stderr,
            http_calls,
            http_request: http_request?,
            assets,
            children,
        })
    }
}

fn capture_stdout(
    stdout: std::os::unix::net::UnixStream,
    close_after: Option<usize>,
) -> (
    dekopon_concurrency::Offload<std::io::Result<Vec<u8>>>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (closed, ready) = tokio::sync::oneshot::channel();
    let capture = offload(move || {
        use std::io::Read;
        if close_after == Some(0) {
            drop(stdout);
            closed
                .send(())
                .map_err(|_cancelled| std::io::Error::other("stdout reader startup cancelled"))?;
            return Ok::<_, std::io::Error>(Vec::new());
        }
        closed
            .send(())
            .map_err(|_cancelled| std::io::Error::other("stdout reader startup cancelled"))?;
        let mut bytes = Vec::new();
        let limit = close_after
            .unwrap_or(16 * 1024 * 1024 + 1)
            .min(16 * 1024 * 1024 + 1);
        stdout.take(limit as u64).read_to_end(&mut bytes)?;
        Ok::<_, std::io::Error>(bytes)
    });
    (capture, ready)
}

async fn answer_upcalls(
    mut upcalls: dekopon_concurrency::Receiver<ScriptRequest>,
    mut scripts: VecDeque<ChildScript>,
) -> Result<Vec<ChildRun>, HarnessError> {
    let mut children = Vec::new();
    while let Some(request) = upcalls.recv().await {
        let ScriptRequest {
            script,
            stdin,
            streams,
            reply,
        } = request;
        let Some(expected) = scripts.pop_front().filter(|next| next.script == script) else {
            return Err(HarnessError::Fixture(UNEXPECTED_CHILD));
        };
        let mut input = Vec::new();
        if let Some(fd) = streams.stdin {
            let mut stream = async_stream(fd)?;
            let mut chunk = [0; 8192];
            loop {
                let size = stream.read(&mut chunk).await?;
                if size == 0 {
                    break;
                }
                let remaining = (CHILD_INPUT_LIMIT as usize).saturating_sub(input.len());
                input.extend_from_slice(&chunk[..size.min(remaining)]);
            }
        }
        children.push(ChildRun {
            script,
            stdin: match stdin {
                UpcallStdin::None => ChildInput::None,
                UpcallStdin::Inherit => ChildInput::Inherit(input),
                UpcallStdin::Reader => ChildInput::Reader(input),
            },
        });
        tokio::time::sleep(expected.runs_for).await;
        let mut stdout = async_stream(streams.stdout)?;
        drop(stdout.write_all(&expected.stdout).await);
        drop(stdout);
        drop(reply.send(UpcallExit {
            status: expected.status,
            usage: ChildUsage {
                wall_micros: expected.wall_micros(),
                fuel: expected.fuel,
                peak_memory_bytes: expected.peak_memory_bytes,
                calls: expected.calls,
            },
            stderr: expected.stderr,
        }));
    }
    if !scripts.is_empty() {
        return Err(HarnessError::Fixture("expected child not run"));
    }
    Ok(children)
}

fn async_stream(fd: OwnedFd) -> std::io::Result<tokio::net::UnixStream> {
    let stream = std::os::unix::net::UnixStream::from(fd);
    stream.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(stream)
}

#[derive(Debug)]
pub struct ComponentOutput {
    pub status: u8,
    pub stdout: Vec<u8>,
    pub stderr: String,
    pub http_calls: Vec<dekopon_http_host::HttpCallEvidence>,
    pub http_request: Option<Request>,
    pub assets: dekopon_broker_host::asset::AssetOutputs,
    pub children: Vec<ChildRun>,
}

struct Exchanges {
    origin: String,
    hostname: String,
    expected: Vec<dekopon_http_host::Request>,
    transport: Transport,
    maximum: u32,
}

impl Exchanges {
    fn new(
        hostname: String,
        exchanges: impl IntoIterator<Item = (Request, Response)>,
    ) -> Result<Self, HarnessError> {
        let origin = format!("https://{hostname}");
        let mut expected = Vec::new();
        let mut replies = Vec::new();
        for (mut request, response) in exchanges {
            validate_response(&response)?;
            if !request.uri.starts_with('/') {
                return Err(HarnessError::Fixture(
                    "expected a request path starting with /",
                ));
            }
            request.uri.insert_str(0, &origin);
            expected.push(crate::signed_download::host_request(request));
            replies.push(crate::signed_download::native_response(&response));
        }
        let maximum = u32::try_from(expected.len())
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        let transport = Transport::api_only((hostname.clone(), replies), maximum);
        Ok(Self {
            origin,
            hostname,
            expected,
            transport,
            maximum,
        })
    }

    fn constraints(&self, templates: Vec<RequestTemplate>) -> Option<HttpConstraints> {
        let mut methods = Vec::new();
        for request in &self.expected {
            if !methods.contains(&request.method) {
                methods.push(request.method.clone());
            }
        }
        (!methods.is_empty())
            .then(|| http_constraints(self.hostname.clone(), methods, self.maximum, templates))
    }

    fn mismatch(&self, failure: Option<&BrokerInvocationFailure>) -> Option<(usize, HttpMismatch)> {
        let requests = self.transport.requests();
        if let Some(index) = self
            .expected
            .iter()
            .zip(&requests)
            .position(|(expected, actual)| expected != &actual.guest)
        {
            return Some((index + 1, HttpMismatch::Changed));
        }
        let rejection = if let Some(BrokerHostError::HostCallRejected {
            reason: HostCallRejection::Http(reason),
            ..
        }) = failure.map(|failure| failure.error.as_ref())
        {
            Some(reason)
        } else {
            None
        };
        let problem = if requests.len() < self.expected.len() {
            match rejection {
                Some(_) => HttpMismatch::Changed,
                None => HttpMismatch::Missing,
            }
        } else if matches!(rejection, Some(PolicyViolation::HostCallLimit { .. }))
            || (self.expected.is_empty() && matches!(rejection, Some(PolicyViolation::Denied(_))))
        {
            HttpMismatch::Extra
        } else {
            return None;
        };
        Some((requests.len() + 1, problem))
    }
}

enum Reply {
    Http(Response),
    Socket(ws::NativeSocket),
}

impl Reply {
    fn opening(answer: Result<ws::NativeSocket, ws::OpenError>) -> Result<Self, HarnessError> {
        Ok(match answer {
            Ok(peer) => Self::Socket(peer),
            Err(ws::OpenError::Refused(r)) => Self::Http(Response {
                status: r.status,
                headers: vec![],
                body: r.body,
            }),
            Err(ws::OpenError::NotUpgraded(status)) => Self::Http(Response {
                status,
                headers: vec![],
                body: vec![],
            }),
            Err(ws::OpenError::WrongSubprotocol(wrong)) => Self::Socket(ws::NativeSocket {
                subprotocol: wrong.chosen,
                steps: Default::default(),
                heard: None,
            }),
            Err(ws::OpenError::Busy | ws::OpenError::Failed(_)) => {
                return Err(HarnessError::Fixture(
                    "a scripted peer can only return a handshake response",
                ));
            }
        })
    }
}

struct ScriptServer {
    web_socket: Option<dekopon_capability::WebSocketLimits>,
    authority: String,
    origin: String,
    method: String,
    pin: LoopbackHttpsPin,
    request: Arc<Mutex<Option<Request>>>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl ScriptServer {
    fn finish(&mut self, timeout: Duration) -> Result<Option<Request>, HarnessError> {
        let request = self.request.lock().take();
        if request.is_some() || self.task.is_finished() {
            runtime()?.block_on(async {
                tokio::time::timeout(timeout, &mut self.task)
                    .await
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::TimedOut, error))?
                    .map_err(|error| {
                        std::io::Error::other(dekopon_core::TaskOutcome::from_join_error(error))
                    })?
            })?;
        }
        Ok(request)
    }
}

fn http_constraints(
    authority: String,
    allowed_methods: Vec<String>,
    max_requests: u32,
    templates: Vec<RequestTemplate>,
) -> HttpConstraints {
    HttpConstraints {
        allowed_hosts: vec![authority],
        allowed_methods,
        max_requests,
        max_request_bytes: HTTP_BYTES as u64,
        max_response_bytes: HTTP_BYTES as u64,
        allow_plaintext_loopback: false,
        propagate_trace: false,
        web_socket: None,
        signed_download: None,
        request_templates: templates,
    }
}

impl Drop for ScriptServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn validate_response(response: &Response) -> Result<(), HarnessError> {
    hyper::StatusCode::from_u16(response.status)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let expected_length = response.body.len().to_string();
    let mut has_length = false;
    for header in &response.headers {
        Header::new(header.name.as_str(), header.value.as_slice())
            .map_err(|_error| HarnessError::Fixture("invalid scripted response header"))?;
        let name = header.name.to_ascii_lowercase();
        if matches!(
            name.as_str(),
            "connection"
                | "transfer-encoding"
                | "trailer"
                | "upgrade"
                | "proxy-connection"
                | "keep-alive"
        ) {
            return Err(HarnessError::Fixture(
                "scripted response cannot set hop-by-hop headers",
            ));
        }
        if name == "content-length" {
            if has_length || header.value != expected_length.as_bytes() {
                return Err(HarnessError::Fixture(
                    "scripted content length must match the body",
                ));
            }
            has_length = true;
        }
    }
    Ok(())
}

fn serve_https(
    hostname: String,
    method: String,
    reply: Reply,
) -> Result<ScriptServer, HarnessError> {
    if let Reply::Http(response) = &reply {
        validate_response(response)?;
    }
    if hostname.is_empty()
        || !hostname
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
    {
        return Err(HarnessError::Fixture("HTTPS hostname must be a DNS name"));
    }
    let certified = rcgen::generate_simple_self_signed(vec![hostname.clone()])
        .map_err(|_error| HarnessError::Fixture("certificate generation"))?;
    let config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![certified.cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der())
                .into(),
        )?;
    let listener = runtime()?.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let address: SocketAddr = listener.local_addr()?;
    let authority = format!("{}:{}", hostname, address.port());
    let pin = LoopbackHttpsPin::new(&authority, address, certified.cert.pem().into_bytes())
        .map_err(HarnessError::Fixture)?;
    let origin = format!("https://{authority}");
    let request = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&request);
    let request_origin = origin.clone();
    let task = runtime()?.spawn(async move {
        let (stream, _) = listener.accept().await?;
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let tls = acceptor.accept(stream).await?;
        let response = match reply {
            Reply::Http(response) => response,
            Reply::Socket(answer) => {
                return crate::web_socket::serve(tls, answer, &request_origin, &captured).await;
            }
        };
        let service =
            hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let captured = Arc::clone(&captured);
                let origin = request_origin.clone();
                let response = response.clone();
                async move {
                    let (head, body) = request.into_parts();
                    let body = axum::body::to_bytes(axum::body::Body::new(body), HTTP_BYTES)
                        .await
                        .map_err(std::io::Error::other)?;
                    *captured.lock() = Some(Request {
                        method: head.method.to_string(),
                        uri: format!("{origin}{}", head.uri),
                        headers: head
                            .headers
                            .iter()
                            .map(|(name, value)| Header {
                                name: name.to_string(),
                                value: value.as_bytes().to_vec(),
                            })
                            .collect(),
                        body: body.to_vec(),
                    });
                    let mut reply = hyper::Response::builder().status(response.status);
                    for header in response.headers {
                        reply = reply.header(header.name, header.value);
                    }
                    reply
                        .header("connection", "close")
                        .body(axum::body::Body::from(response.body))
                        .map_err(std::io::Error::other)
                }
            });
        hyper::server::conn::http1::Builder::new()
            .keep_alive(false)
            .auto_date_header(false)
            .serve_connection(hyper_util::rt::TokioIo::new(tls), service)
            .await
            .map_err(std::io::Error::other)
    });
    Ok(ScriptServer {
        web_socket: None,
        authority,
        origin,
        method,
        pin,
        request,
        task,
    })
}

#[derive(Clone)]
pub struct Workspace(Arc<WorkspaceRoot>);

struct WorkspaceRoot {
    handle: tokio::runtime::Handle,
    pool: TestWorkspace,
    _directory: tempfile::TempDir,
}

impl Workspace {
    pub fn new() -> Result<Self, HarnessError> {
        Self::open(TestWorkspace::open)
    }

    pub fn with_call_limit(bytes: u64) -> Result<Self, HarnessError> {
        Self::open(|root| TestWorkspace::with_call_limit(root, bytes))
    }

    fn open(
        open: impl FnOnce(
            &std::path::Path,
        ) -> Result<TestWorkspace, dekopon_broker_host::BrokerHostError>,
    ) -> Result<Self, HarnessError> {
        let directory = tempfile::tempdir()?;
        let pool = open(&directory.path().canonicalize()?.join("storage"))?;
        Ok(Self(Arc::new(WorkspaceRoot {
            handle: runtime()?.handle().clone(),
            pool,
            _directory: directory,
        })))
    }

    fn begin<P: Provider>(
        &self,
        capability: &str,
        access: StorageAccess,
    ) -> Result<TestWorkspaceSession, HarnessError> {
        Ok(self.0.pool.begin(
            &P::ID.parse()?,
            &capability.parse()?,
            access,
            self.0.handle.clone(),
        )?)
    }
}

pub struct Native<P: Provider> {
    clock: Option<SystemTime>,
    settings: Option<Value>,
    monotonic: u64,
    entropy: Option<Vec<u8>>,
    http: Option<HttpScript>,
    socket: Option<SocketScript>,
    signed: Option<crate::signed_download::Scenario>,
    stdin: Option<Vec<u8>>,
    requests: Arc<Mutex<Vec<Request>>>,
    scripts: VecDeque<ChildScript>,
    children: Arc<Mutex<Vec<ChildRun>>>,
    workspace: Option<(Workspace, StorageAccess)>,
    _provider: PhantomData<P>,
}

impl<P: Provider> Default for Native<P> {
    fn default() -> Self {
        Self {
            clock: None,
            settings: None,
            monotonic: 0,
            entropy: None,
            http: None,
            socket: None,
            signed: None,
            stdin: None,
            requests: Arc::new(Mutex::new(Vec::new())),
            scripts: VecDeque::new(),
            children: Arc::new(Mutex::new(Vec::new())),
            workspace: None,
            _provider: PhantomData,
        }
    }
}

impl<P: Provider> Native<P> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn clock(mut self, instant: SystemTime) -> Self {
        self.clock = Some(instant);
        self
    }
    #[must_use]
    pub fn settings(mut self, settings: Value) -> Self {
        self.settings = Some(settings);
        self
    }
    #[must_use]
    pub fn signed_download(
        mut self,
        api: impl IntoIterator<Item = HttpScript>,
        storage: HttpScript,
        max_requests: u32,
    ) -> Self {
        self.http = None;
        self.signed = Some(crate::signed_download::Scenario::new(
            api.into_iter().collect(),
            storage,
            max_requests,
        ));
        self
    }

    #[must_use]
    pub fn web_socket(mut self, script: SocketScript) -> Self {
        self.socket = Some(script);
        self
    }

    #[must_use]
    pub fn http(mut self, script: HttpScript) -> Self {
        self.signed = None;
        self.http = Some(script);
        self
    }
    #[must_use]
    pub fn monotonic(mut self, nanos: u64) -> Self {
        self.monotonic = nanos;
        self
    }
    #[must_use]
    pub fn entropy(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.entropy = Some(bytes.into());
        self
    }
    #[must_use]
    pub fn stdin(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.stdin = Some(bytes.into());
        self
    }
    #[must_use]
    pub fn child(mut self, script: ChildScript) -> Self {
        self.scripts.push_back(script);
        self
    }
    #[must_use]
    pub fn workspace(mut self, workspace: &Workspace, access: StorageAccess) -> Self {
        self.workspace = Some((workspace.clone(), access));
        self
    }
    #[must_use]
    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().clone()
    }
    #[must_use]
    pub fn children(&self) -> Vec<ChildRun> {
        self.children.lock().clone()
    }
    #[must_use]
    pub fn call(&self, capability: &str, input: &str) -> NativeOutput {
        let scripts = Arc::new(Mutex::new(self.scripts.clone()));
        let finished = Arc::new(Mutex::new(None));
        let workspace = self
            .workspace
            .as_ref()
            .map(|(workspace, access)| workspace.begin::<P>(capability, *access))
            .transpose()
            .unwrap_or_else(|error| panic!("{error}"));
        let port = FakePort {
            workspace,
            finished: Arc::clone(&finished),
            clock: self.clock,
            settings: self.settings.as_ref().map(Value::to_string),
            monotonic: self.monotonic,
            entropy: self.entropy.clone(),
            entropy_cursor: 0,
            http: self.http.clone(),
            socket: self.socket.clone(),
            signed: self.signed.as_ref().map(|scenario| scenario.fresh()),
            download_client: None,
            download_assets: None,
            requests: Arc::clone(&self.requests),
            scripts: Arc::clone(&scripts),
            children: Arc::clone(&self.children),
        };
        let stdout = Captured::default();
        let stdio = NativeStdio {
            stdin: self.stdin.as_ref().map(|bytes| {
                Box::new(std::io::Cursor::new(bytes.clone())) as Box<dyn std::io::Read>
            }),
            stdout: Box::new(stdout.clone()),
        };
        let NativeExit {
            mut status,
            mut stderr,
        } = provider::with_port(port, || {
            provider::invoke_native::<P>(capability, input, stdio)
        });
        if !scripts.lock().is_empty() {
            panic!("{}", HarnessError::Fixture("expected child not run"));
        }
        let session = finished.lock().take();
        let workspace_calls = session.and_then(|session| match session.finish(status == 0) {
            Ok(calls) => Some(calls),
            Err(error) => {
                let Some(detail) = error.workspace_failure_detail() else {
                    panic!("{}", HarnessError::Host(error));
                };
                status = 1;
                stderr = detail.to_string();
                None
            }
        });
        NativeOutput {
            status,
            stdout: std::mem::take(&mut *stdout.0.lock()),
            stderr,
            workspace_calls,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeOutput {
    pub status: u8,
    pub stdout: Vec<u8>,
    pub stderr: String,
    pub workspace_calls: Option<u64>,
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct FakePort {
    workspace: Option<TestWorkspaceSession>,
    finished: Arc<Mutex<Option<TestWorkspaceSession>>>,
    download_client: Option<dekopon_http_host::BufferedHttpClient>,
    download_assets: Option<Fixtures>,
    clock: Option<SystemTime>,
    settings: Option<String>,
    monotonic: u64,
    entropy: Option<Vec<u8>>,
    entropy_cursor: usize,
    http: Option<HttpScript>,
    socket: Option<SocketScript>,
    signed: Option<crate::signed_download::Scenario>,
    requests: Arc<Mutex<Vec<Request>>>,
    scripts: Arc<Mutex<VecDeque<ChildScript>>>,
    children: Arc<Mutex<Vec<ChildRun>>>,
}

impl FakePort {
    fn signed_client(
        &mut self,
    ) -> Result<&mut dekopon_http_host::BufferedHttpClient, HarnessError> {
        let scenario = self
            .signed
            .as_ref()
            .ok_or(HarnessError::Fixture("no signed-download scenario"))?;
        if self.download_client.is_none() {
            self.download_client = Some(scenario.client()?);
            self.download_assets = Fixtures::new(Some(&AssetConstraints::default()), vec![])?;
        }
        self.download_client
            .as_mut()
            .ok_or(HarnessError::Fixture("no signed-download client"))
    }
}

// The session leaves with the port, and the harness finishes it once the exit status is known.
impl Drop for FakePort {
    fn drop(&mut self) {
        *self.finished.lock() = self.workspace.take();
    }
}

impl Port for FakePort {
    fn workspace(&mut self) -> Option<&mut dyn NativeWorkspace> {
        self.workspace
            .as_mut()
            .map(|session| session as &mut dyn NativeWorkspace)
    }
    fn signed_download(
        &mut self,
        request: &dekopon_provider_sdk::signed_download::Request,
    ) -> Result<
        dekopon_provider_sdk::signed_download::Response,
        dekopon_provider_sdk::signed_download::DownloadError,
    > {
        use dekopon_provider_sdk::signed_download as sdk;
        let denied = || sdk::DownloadError {
            code: sdk::ErrorCode::Denied,
        };
        self.signed_client().map_err(|_error| denied())?;
        let (Some(scenario), Some(client), Some(assets)) = (
            self.signed.as_ref(),
            self.download_client.as_mut(),
            self.download_assets.as_ref(),
        ) else {
            return Err(denied());
        };
        let directory = &assets.directory;
        let window = match request.window {
            sdk::Window::Tail(length) => dekopon_http_host::Window::Tail(length),
            sdk::Window::Offset(window) => dekopon_http_host::Window::Offset {
                start: window.start,
                length: window.length,
            },
        };
        let before = scenario.transport.requests().len();
        let result = assets.runtime.block_on(client.signed_download(
            request.api_uri.clone(),
            window,
            directory,
        ));
        self.requests.lock().extend(
            scenario
                .transport
                .requests()
                .into_iter()
                .skip(before)
                .map(|request| crate::signed_download::guest_request(request.guest)),
        );
        result
            .map_err(crate::signed_download::error)
            .and_then(crate::signed_download::response)
    }

    fn spawn(&mut self, script: &str, stdin: NativeChildStdin) -> NativeChild {
        let Some(expected) = self
            .scripts
            .lock()
            .pop_front()
            .filter(|next| next.script == script)
        else {
            panic!("{}", HarnessError::Fixture(UNEXPECTED_CHILD));
        };
        let captured = |reader: Box<dyn std::io::Read>| {
            let mut bytes = Vec::new();
            drop(reader.take(CHILD_INPUT_LIMIT).read_to_end(&mut bytes));
            bytes
        };
        let stdin = match stdin {
            NativeChildStdin::None => ChildInput::None,
            NativeChildStdin::Inherit(reader) => ChildInput::Inherit(captured(reader)),
            NativeChildStdin::Reader(reader) => ChildInput::Reader(captured(reader)),
        };
        self.children.lock().push(ChildRun {
            script: script.to_owned(),
            stdin,
        });
        self.monotonic = self
            .monotonic
            .saturating_add(u64::try_from(expected.runs_for.as_nanos()).unwrap_or(u64::MAX));
        NativeChild {
            exit: Exit {
                status: expected.status,
                wall_micros: expected.wall_micros(),
                fuel: expected.fuel,
                peak_memory_bytes: expected.peak_memory_bytes,
                calls: expected.calls,
                stderr: expected.stderr,
            },
            stdout: Box::new(std::io::Cursor::new(expected.stdout)),
        }
    }
    fn now_unix_millis(&mut self) -> u64 {
        self.clock
            .unwrap_or_else(SystemTime::now)
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
    fn now_nanos(&mut self) -> u64 {
        self.monotonic
    }
    fn fill_random(&mut self, out: &mut [u8]) {
        let Some(entropy) = &self.entropy else {
            out.fill(0xa5);
            return;
        };
        let end = self.entropy_cursor.saturating_add(out.len());
        let Some(source) = entropy.get(self.entropy_cursor..end) else {
            panic!(
                "scripted entropy exhausted: read wants {} bytes, {} remain",
                out.len(),
                entropy.len() - self.entropy_cursor
            );
        };
        out.copy_from_slice(source);
        self.entropy_cursor = end;
    }
    fn settings(&mut self) -> Option<String> {
        self.settings.clone()
    }
    fn open_web_socket(
        &mut self,
        opening: &ws::Opening,
    ) -> Result<ws::NativeSocket, ws::OpenError> {
        let script = self
            .socket
            .take()
            .filter(|s| opening.uri.starts_with(&format!("https://{}/", s.hostname)))
            .ok_or_else(|| {
                ws::OpenError::Failed(ws::HttpError {
                    code: ws::ErrorCode::Denied,
                    message: "script this WebSocket origin".into(),
                })
            })?;
        self.requests.lock().push(Request {
            method: "GET".into(),
            uri: opening.uri.clone(),
            headers: opening
                .headers
                .iter()
                .map(|h| Header {
                    name: h.name.clone(),
                    value: h.value.clone(),
                })
                .collect(),
            body: vec![],
        });
        let peer = script.answer.open()?;
        if !match &peer.subprotocol {
            Some(name) => opening.subprotocols.contains(name),
            None => opening.subprotocols.is_empty(),
        } {
            return Err(ws::OpenError::WrongSubprotocol(ws::WrongSubprotocol {
                status: 101,
                chosen: peer.subprotocol,
            }));
        }
        Ok(peer)
    }

    fn send(&mut self, request: Request) -> Result<Response, HttpError> {
        self.requests.lock().push(request.clone());
        if self.signed.is_some() {
            let client = self.signed_client().map_err(|_error| HttpError {
                code: HttpErrorCode::Denied,
                message: "invalid signed-download scenario".to_owned(),
            })?;
            return runtime()
                .map_err(|error| HttpError {
                    code: HttpErrorCode::Internal,
                    message: error.to_string(),
                })?
                .block_on(client.send(crate::signed_download::host_request(request)))
                .map(crate::signed_download::guest_response)
                .map_err(crate::signed_download::http_error);
        }
        let script = self.http.as_ref().ok_or_else(|| HttpError {
            code: HttpErrorCode::Denied,
            message: "no HTTP script".to_owned(),
        })?;
        if request.method != script.method
            || !request
                .uri
                .starts_with(&format!("https://{}/", script.hostname))
        {
            return Err(HttpError {
                code: HttpErrorCode::Denied,
                message: "origin is not scripted".to_owned(),
            });
        }
        Ok(script.response.clone())
    }
    fn stream(&mut self, _: StreamedRequest<'_>) -> Result<StreamedResponse, HttpError> {
        Err(HttpError {
            code: HttpErrorCode::Denied,
            message: "native asset streams require Harness<P>".to_owned(),
        })
    }
}
