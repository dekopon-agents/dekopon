use super::{
    jobs_e2e::{from, job_route, job_routes, runner_with_jobs, subject_named, until},
    *,
};
use axum::{
    Router,
    extract::{Path as Segment, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    routing::post,
};
use dekopon_broker::{
    AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog, ConstraintSet,
    IdentityDirectory, PolicyEngine, PolicyWorld, SecretCatalog, SecretMaterial,
    SecretResolutionError, SecretResolver, SecretUseBinding,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_brokerd::{BrokerServer, MappedPeer, ServerLimits};
use dekopon_capability::{EffectKind, ExecutionConstraints, HttpConstraints, HttpPathRule};
use dekopon_core::{
    Actor, CapabilityId, PrincipalId, ProviderId, RiskLevel, SecretDrn, SecretSinkKind,
};
use dekopon_test_support::{CaptureLayer, Record, shutdown_on};
use opentelemetry::trace::TracerProvider as _;
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::prelude::*;

const LONG: Duration = Duration::from_secs(3600);
const SOON: Duration = Duration::from_secs(20);

const LOGINS: [(&str, &str); 2] = [("ann", "a"), ("ben", "b")];
const NEEDS_NONE: &str = "none";
const ELSEWHERE: &str = "elsewhere";
const ELSEWHERE_HOST: &str = "elsewhere.example";

fn login(id: &str) -> SecretDrn {
    format!("drn:secret:farm/{id}").parse().unwrap()
}

fn bearer(id: &str) -> String {
    format!("fixture-farm-bearer-{id}")
}

#[derive(Debug)]
struct Logins;

impl Logins {
    fn catalog(authority: &str) -> SecretCatalog {
        let binding = |id: &str, sink, host: &str| SecretUseBinding {
            binding_id: format!("farm-{id}"),
            secret: login(id),
            capabilities: ALL.iter().map(|id| id.parse().unwrap()).collect(),
            sink,
            basic_username: None,
            header: None,
            allowed_hosts: vec![host.to_owned()],
            allowed_methods: ["GET", "POST", "DELETE"].map(str::to_owned).to_vec(),
            allowed_paths: vec![HttpPathRule::SegmentPrefix {
                path: "/jobs".to_owned(),
            }],
            allow_query: false,
            max_injections: 1,
        };
        let bindings = LOGINS
            .map(|(_, id)| binding(id, SecretSinkKind::HttpBearer, authority))
            .into_iter()
            .chain([
                binding(NEEDS_NONE, SecretSinkKind::Nothing, authority),
                binding(ELSEWHERE, SecretSinkKind::HttpBearer, ELSEWHERE_HOST),
            ])
            .collect();
        SecretCatalog::new(bindings, Arc::new(Self)).unwrap()
    }
}

#[async_trait]
impl SecretResolver for Logins {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        let (_, id) = LOGINS.iter().find(|(_, id)| login(id) == *secret).unwrap();
        Ok(SecretMaterial::new(bearer(id).into_bytes()))
    }
}

fn farm_job(headers: &HeaderMap, job: String) -> String {
    let Some(header) = headers.get(AUTHORIZATION) else {
        return job;
    };
    let (_, id) = LOGINS
        .iter()
        .find(|(_, id)| header == format!("Bearer {}", bearer(id)).as_str())
        .expect("known bearer");
    format!("{id}/{job}")
}

// Where the test plugin's jobs run: outside Dekopon, so only a request of the plugin's ends one.
#[derive(Default)]
struct Farm {
    running: Mutex<BTreeSet<String>>,
    starts: AtomicUsize,
    waits: Mutex<Vec<String>>,
    cancels: Mutex<Vec<String>>,
    broken: AtomicBool,
    hung: AtomicBool,
}

impl Farm {
    fn runs(&self, job: &str) -> bool {
        self.running.lock().contains(job)
    }

    fn cancels(&self) -> Vec<String> {
        self.cancels.lock().clone()
    }

    async fn start(
        State(farm): State<Arc<Self>>,
        Segment(job): Segment<String>,
        headers: HeaderMap,
    ) {
        farm.running.lock().insert(farm_job(&headers, job));
        farm.starts.fetch_add(1, Ordering::SeqCst);
    }

    async fn wait(
        State(farm): State<Arc<Self>>,
        Segment(job): Segment<String>,
        headers: HeaderMap,
    ) {
        farm.waits.lock().push(farm_job(&headers, job));
        std::future::pending().await
    }

    async fn cancel(
        State(farm): State<Arc<Self>>,
        Segment(job): Segment<String>,
        headers: HeaderMap,
    ) -> StatusCode {
        let job = farm_job(&headers, job);
        farm.cancels.lock().push(job.clone());
        if farm.hung.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if farm.broken.load(Ordering::SeqCst) {
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        farm.running.lock().remove(&job);
        StatusCode::NO_CONTENT
    }
}

fn farm_component(authority: &str) -> Vec<u8> {
    let hex = |text: &str| -> String { text.bytes().map(|byte| format!("\\{byte:02x}")).collect() };
    let capability = |verb: &str, effect: EffectKind| {
        json!({
            "id": format!("farm.{verb}"),
            "description": "One request about one job",
            "effect": effect,
            "risk": "Low",
            "inputSchema": {"type": "object"}
        })
    };
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "farm",
        "description": "Runs jobs somewhere else",
        "commandWords": ["farm"],
        "capabilities": [
            capability("start", EffectKind::ExternalWrite),
            capability("wait", EffectKind::ReadOnly),
            capability("cancel", EffectKind::ExternalWrite),
        ]
    })
    .to_string();
    let proposal = |verb: &str| {
        format!(r#"{{"input":{{"job":"??"}},"outcome":"proposed","capability":"farm.{verb}"}}"#)
    };
    let named = r#","secretUse":{"kind":"httpBearer","secret":"drn:secret:farm/?"}}"#;
    let uri = format!("http://{authority}/jobs/??");
    wat::parse_str(format!(
        r#"(component
    (import "dekopon:http/client@1.1.0" (instance $http
        (type $header-record (record (field "name" string) (field "value" (list u8))))
        (export "header" (type $header (eq $header-record)))
        (type $request-record (record (field "method" string) (field "uri" string) (field "headers" (list $header)) (field "body" (list u8))))
        (export "request" (type $request (eq $request-record)))
        (type $response-record (record (field "status" u16) (field "headers" (list $header)) (field "body" (list u8))))
        (export "response" (type $response (eq $response-record)))
        (type $code-enum (enum "invalid-method" "invalid-uri" "invalid-header" "request-too-large" "denied" "host-call-limit" "dns" "connect" "tls" "timeout" "protocol" "response-too-large" "internal"))
        (export "error-code" (type $code (eq $code-enum)))
        (type $error-record (record (field "code" $code) (field "message" string)))
        (export "http-error" (type $error (eq $error-record)))
        (export "send" (func (param "request" $request) (result (result $response (error $error)))))
    ))
    (import "dekopon:stop/work@0.1.0" (instance $stop
        (type $phase-enum (enum "started" "waiting" "ended"))
        (export "phase" (type $phase (eq $phase-enum)))
        (export "declare" (func (param "phase" $phase) (param "capability" string) (param "input-json" string)))
    ))
    (core module $mem (memory (export "memory") 4)
        (global $next (mut i32) (i32.const 65536))
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) (local i32)
            global.get $next local.tee 4
            local.get 3 i32.add i32.const 7 i32.add i32.const -8 i32.and global.set $next
            local.get 4))
    (core instance $mem (instantiate $mem))
    (alias core export $mem "memory" (core memory $memory))
    (alias core export $mem "realloc" (core func $realloc))
    (core func $send (canon lower (func $http "send") (memory $memory) (realloc $realloc)))
    (core func $declare (canon lower (func $stop "declare") (memory $memory)))
    (core module $guest
        (import "mem" "memory" (memory 4))
        (import "host" "send" (func $send (param i32 i32 i32 i32 i32 i32 i32 i32 i32)))
        (import "host" "declare" (func $declare (param i32 i32 i32 i32 i32)))
        (data (i32.const 256) "{manifest}")
        (data (i32.const 4096) "{start}")
        (data (i32.const 4352) "{wait}")
        (data (i32.const 4608) "{cancel}")
        (data (i32.const 4864) "{named}")
        (data (i32.const 5120) "{uri}")
        (data (i32.const 5376) "POST")
        (data (i32.const 5384) "GET")
        (data (i32.const 5392) "DELETE")
        (data (i32.const 5408) "farm.cancel")
        (func $answer (param i32 i32) (result i32)
            i32.const 0 local.get 0 i32.store
            i32.const 4 local.get 1 i32.store
            i32.const 0)
        (func $propose (param $argv i32) (param $argc i32) (param $at i32) (param $len i32) (result i32)
            local.get $at i32.const 17 i32.add
            local.get $argv i32.load offset=8 i32.load16_u
            i32.store16
            local.get $argc i32.const 3 i32.eq
            if
                i32.const {login_at} local.get $argv i32.load offset=16 i32.load8_u i32.store8
                local.get $at local.get $len i32.add i32.const 1 i32.sub
                i32.const 4864 i32.const {named_len} memory.copy
                local.get $len i32.const {extra} i32.add local.set $len
            end
            local.get $at local.get $len call $answer)
        (func $request (param $method i32) (param $len i32) (result i32)
            local.get $method local.get $len i32.const 5120 i32.const {uri_len}
            i32.const 0 i32.const 0 i32.const 0 i32.const 0 i32.const 5504 call $send
            i32.const 5504 i32.load8_u
            if (result i32) i32.const 1
            else i32.const 5508 i32.load16_u i32.const 300 i32.ge_u end)
        (func (export "describe") (result i32) i32.const 256 i32.const {manifest_len} call $answer)
        (func (export "run-command") (param i32 i32 i32) (result i32) (local $verb i32)
            local.get 0 i32.load i32.load8_u local.set $verb
            local.get $verb i32.const 115 i32.eq
            if local.get 0 local.get 1 i32.const 4096 i32.const {start_len} call $propose return end
            local.get $verb i32.const 119 i32.eq
            if local.get 0 local.get 1 i32.const 4352 i32.const {wait_len} call $propose return end
            local.get 0 local.get 1 i32.const 4608 i32.const {cancel_len} call $propose)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32) (local $verb i32) (local $failed i32)
            i32.const {uri_job} local.get 2 i32.load16_u offset=8 i32.store16
            local.get 0 i32.load8_u offset=5 local.set $verb
            local.get $verb i32.const 115 i32.eq
            if
                i32.const 0 i32.const 5408 i32.const 11 local.get 2 local.get 3 call $declare
                i32.const 5376 i32.const 4 call $request local.set $failed
            else
                local.get $verb i32.const 119 i32.eq
                if
                    i32.const 1 i32.const 5408 i32.const 11 local.get 2 local.get 3 call $declare
                    i32.const 5384 i32.const 3 call $request local.set $failed
                else
                    i32.const 5392 i32.const 6 call $request local.set $failed
                    local.get $failed i32.eqz
                    if i32.const 2 i32.const 5408 i32.const 11 local.get 2 local.get 3 call $declare end
                end
            end
            i32.const 16 local.get $failed i32.store8
            i32.const 17 i32.const 1 i32.store8
            i32.const 16))
    (core instance $guest (instantiate $guest (with "mem" (instance $mem))
        (with "host" (instance (export "send" (func $send)) (export "declare" (func $declare))))))
    (func (export "describe") (result string) (canon lift (core func $guest "describe") (memory $memory)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $guest "run-command") (memory $memory) (realloc $realloc)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $guest "invoke") (memory $memory) (realloc $realloc)))
)"#,
        manifest = hex(&manifest),
        manifest_len = manifest.len(),
        start = hex(&proposal("start")),
        start_len = proposal("start").len(),
        wait = hex(&proposal("wait")),
        wait_len = proposal("wait").len(),
        cancel = hex(&proposal("cancel")),
        cancel_len = proposal("cancel").len(),
        named = hex(named),
        named_len = named.len(),
        extra = named.len() - 1,
        login_at = 4864 + named.find('?').unwrap(),
        uri = hex(&uri),
        uri_len = uri.len(),
        uri_job = 5120 + uri.len() - 2,
    ))
    .expect("valid inline component")
}

fn constraints(provider: &ProviderId, effect: EffectKind, http: Option<&str>) -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: provider.clone(),
        effect,
        risk: RiskLevel::Low,
        constraints: ExecutionConstraints {
            timeout_ms: 30_000,
            http: http.map(|authority| HttpConstraints {
                allowed_hosts: vec![authority.to_owned(), ELSEWHERE_HOST.to_owned()],
                allowed_methods: ["GET", "POST", "DELETE"].map(str::to_owned).to_vec(),
                max_requests: 1,
                max_request_bytes: 1024,
                max_response_bytes: 1024,
                allow_plaintext_loopback: true,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            }),
            ..ExecutionConstraints::default()
        },
    }
}

#[derive(Clone, Copy, Debug)]
enum Defaults {
    One,
    ByHost,
}

struct Room {
    directory: tempfile::TempDir,
    farm: Arc<Farm>,
    broker: ResolvedBroker,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), dekopon_brokerd::ServerError>>,
    capture: CaptureLayer,
    spans: SpanSink,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Room {
    // Only Ann may cancel, and only through this agent, so a cancel that lands ran as both.
    async fn open(granted: &[&str]) -> Self {
        Self::open_for(granted, &["ann"]).await
    }

    async fn open_for(granted: &[&str], cancellers: &[&str]) -> Self {
        Self::with_logins(granted, cancellers, &[]).await
    }

    async fn with_logins(granted: &[&str], cancellers: &[&str], logins: &[(&str, &str)]) -> Self {
        Self::with_credentials(
            granted,
            cancellers,
            logins,
            json!({"default": [login(NEEDS_NONE)], "pick": LOGINS.map(|(_, id)| login(id))}),
        )
        .await
    }

    async fn with_default(defaults: Defaults) -> Self {
        let default = match defaults {
            Defaults::One => vec![login("a")],
            Defaults::ByHost => vec![login("a"), login(ELSEWHERE)],
        };
        let credentials = json!({"default": default, "pick": [login("b")]});
        Self::with_credentials(ALL, &["ann"], &LOGINS, credentials).await
    }

    async fn with_credentials(
        granted: &[&str],
        cancellers: &[&str],
        logins: &[(&str, &str)],
        credentials: Value,
    ) -> Self {
        Self::with_policy(granted, cancellers, logins, credentials, "").await
    }

    async fn with_policy(
        granted: &[&str],
        cancellers: &[&str],
        logins: &[(&str, &str)],
        credentials: Value,
        rules: &str,
    ) -> Self {
        dekopon_broker_host::enable_test_component_memoization();
        let capture = CaptureLayer::workspace();
        let (provider, spans) = exporting_provider();
        let guard = tracing_subscriber::registry()
            .with(capture.clone())
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("left-work")))
            .set_default();
        let directory = temporary();
        let farm = Arc::new(Farm::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = listener.local_addr().unwrap().to_string();
        let app = Router::new()
            .route(
                "/jobs/{job}",
                post(Farm::start).get(Farm::wait).delete(Farm::cancel),
            )
            .with_state(Arc::clone(&farm));
        tokio::spawn(async move { axum::serve(listener, app).await });

        let component = directory.path().join("farm.wasm");
        fs::write(&component, farm_component(&authority)).unwrap();
        let registry = BrokerProviderRegistry::load([component], BrokerHostLimits::default())
            .await
            .expect("providers load");
        let farm_id: ProviderId = "farm".parse().unwrap();
        let capabilities: Vec<(CapabilityId, ConstraintSet)> = [
            ("farm.start", EffectKind::ExternalWrite),
            ("farm.wait", EffectKind::ReadOnly),
            ("farm.cancel", EffectKind::ExternalWrite),
        ]
        .into_iter()
        .map(|(id, effect)| {
            (
                id.parse().unwrap(),
                constraints(&farm_id, effect, Some(&authority)),
            )
        })
        .collect();
        let people: [PrincipalId; 2] = ["ann".parse().unwrap(), "ben".parse().unwrap()];
        let world = PolicyWorld::new(
            people.clone(),
            capabilities
                .iter()
                .map(|(id, set)| (id.clone(), set.provider.clone())),
        )
        .unwrap()
        .with_secrets(["a", "b", NEEDS_NONE, ELSEWHERE].map(login));
        let mut policy: String = ["agent.prompt"]
            .iter()
            .chain(granted)
            .flat_map(|action| {
                let who = match *action {
                    "farm.cancel" => cancellers
                        .iter()
                        .map(|person| {
                            (
                                format!("principal == Dekopon::Principal::\"{person}\""),
                                "when { context.agent == \"reviewer\" }",
                            )
                        })
                        .collect(),
                    _ => vec![("principal".to_owned(), "")],
                };
                who.into_iter().enumerate().map(move |(index, (who, when))| {
                    format!(
                        "@id(\"{action}-{index}\") permit({who}, action == Dekopon::Action::\"{action}\", resource) {when};\n"
                    )
                })
            })
            .collect();
        for (person, id) in logins {
            use std::fmt::Write as _;
            writeln!(
                policy,
                r#"@id("login-{id}") permit(principal == Dekopon::Principal::"{person}",
                action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{}");"#,
                login(id)
            )
            .unwrap();
        }
        policy.push_str(rules);
        let broker = Broker::new(
            registry,
            "broker".parse().unwrap(),
            PolicyEngine::new(&policy, &world).expect("policy"),
            ConstraintCatalog::new(capabilities)
                .unwrap()
                .with_agent_credentials(
                    serde_json::from_value(json!({"reviewer": {"farm": credentials}})).unwrap(),
                ),
            IdentityDirectory::new(["a", "b"].into_iter().map(subject_named).zip(people)).unwrap(),
            BrokerLimits::default(),
        )
        .expect("broker starts")
        .with_secret_catalog(Logins::catalog(&authority))
        .unwrap();
        let gateway: PrincipalId = "gateway".parse().unwrap();
        let peers = BTreeMap::from([(
            crate::current_uid(),
            MappedPeer {
                context: AuthenticatedContext::new(
                    gateway.clone(),
                    Actor::Service { principal: gateway },
                )
                .unwrap(),
                attestor: Some(AttestorGrant { namespaces: None }),
            },
        )]);
        let frame = FrameLimits {
            io_timeout: Duration::from_secs(60),
            ..FrameLimits::default()
        };
        let socket = directory.path().join("broker.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        let limits = ServerLimits {
            frame,
            max_connections: 16,
            shutdown_grace: Duration::from_secs(2),
            call_allowance: Duration::MAX,
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(
            BrokerServer::new(Arc::new(broker), peers, limits)
                .unwrap()
                .serve(listener, shutdown_on(stopped))
                .with_current_subscriber(),
        );
        Self {
            broker: ResolvedBroker {
                socket_path: socket,
                server_uid: crate::current_uid(),
                frame,
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            },
            directory,
            farm,
            stop,
            server,
            capture,
            spans,
            _guard: guard,
        }
    }

    fn runner(&self, turns: impl IntoIterator<Item = AssistantTurn>) -> Arc<SessionRunner> {
        runner_with_jobs(self.broker.clone(), ModelScript::new(turns), 4, 4)
    }

    async fn finish_turn(runner: &Arc<SessionRunner>, message: InboundMessage) {
        run_session(
            Arc::clone(runner),
            job_route(LONG, LONG),
            message,
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    // Runs `message` until `busy`, then has the same person say stop in the same conversation.
    async fn stop_turn(
        &self,
        runner: &Arc<SessionRunner>,
        message: InboundMessage,
        busy: impl Fn(&Farm) -> bool,
    ) -> Arc<RecordingDriver> {
        let driver = Arc::new(RecordingDriver::default());
        let mut word = message.clone();
        word.text = "stop".to_owned();
        let turn = tokio::spawn(
            run_session(
                Arc::clone(runner),
                job_route(LONG, LONG),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .with_current_subscriber(),
        );
        until(SOON, || busy(&self.farm)).await;
        self.say_stop(runner, &driver, word).await;
        tokio::time::timeout(SOON, turn)
            .await
            .expect("the turn ends")
            .expect("the turn joins");
        driver
    }

    async fn say_stop(
        &self,
        runner: &Arc<SessionRunner>,
        driver: &Arc<RecordingDriver>,
        word: InboundMessage,
    ) {
        let routes = job_routes(self.directory.path(), None).await;
        let drivers =
            BTreeMap::from([("dev".to_owned(), Arc::clone(driver) as Arc<dyn ChatDriver>)]);
        let mut dispatcher = Dispatcher::new(runner, &routes).with_drivers(drivers);
        dispatcher.dispatch(&["stop".to_owned()], word);
        while dispatcher.sessions.join_next().await.is_some() {}
    }

    // The trace of the one finished span of this name.
    fn trace(&self, span: &str) -> Option<opentelemetry::trace::TraceId> {
        let spans = self.spans.0.lock();
        let mut traces = spans
            .iter()
            .filter(|finished| finished.name == span)
            .map(|finished| finished.span_context.trace_id());
        let trace = traces.next();
        assert!(traces.next().is_none(), "one {span}");
        trace
    }

    fn events(&self, event: &str) -> Vec<Record> {
        self.capture
            .records()
            .into_iter()
            .filter(|record| record.field("event") == Some(event))
            .collect()
    }

    // Every cancel a Stop started has answered once this returns.
    async fn settle(&self, runner: &SessionRunner) {
        tokio::time::timeout(SOON, runner.jobs.left_work.drain())
            .await
            .expect("the cancels answer");
    }

    fn assert_no_cancel_sent(&self) {
        assert_eq!(self.farm.cancels(), [""; 0]);
        let refused = self.events("gateway_left_work_cancel_failed");
        assert!(refused.is_empty(), "{refused:?}");
    }

    async fn close(self) {
        self.stop.send(()).expect("the broker runs");
        self.server
            .await
            .expect("the broker joins")
            .expect("the broker stops cleanly");
    }
}

const ALL: &[&str] = &["farm.start", "farm.wait", "farm.cancel"];

fn stopped(driver: &RecordingDriver) -> bool {
    driver.replies() == [crate::session::STOPPED_REPLY]
}

#[tokio::test(flavor = "multi_thread")]
async fn work_names_the_login_it_started_with_even_when_nobody_named_it_and_never_its_value() {
    use dekopon_broker_protocol::{InvocationRequest, StreamDescriptors};
    use dekopon_core::SecretUseProposal;
    use std::os::fd::AsFd as _;

    let room = Room::with_logins(ALL, &["ann"], &LOGINS).await;
    let default = Room::with_default(Defaults::One).await;
    let by_host = Room::with_default(Defaults::ByHost).await;
    let ids = dekopon_agent::IdSequence::for_session();
    let claim = Attestation::for_subject(from("a", "start").subject, "reviewer".parse().unwrap());
    let started_with = |id| json!({"named":{"kind":"httpBearer","secret":login(id)}});
    for (broker, secret_use, declared) in [
        (&room.broker, None, started_with(NEEDS_NONE)),
        (&default.broker, None, started_with("a")),
        (&by_host.broker, None, started_with("a")),
        (
            &default.broker,
            Some(SecretUseProposal::HttpBearer { secret: login("a") }),
            started_with("a"),
        ),
    ] {
        let expected = json!({
            "type": "leftWork",
            "work": {"phase": "started", "capability": "farm.cancel", "input": {"job": "j1"}},
            "login": declared
        });
        let invocation = InvocationRequest {
            id: ids.next_invocation(),
            trace_parent: ids.trace_parent(),
            capability: "farm.start".parse().unwrap(),
            input: json!({"job":"j1"}),
            memory: None,
            secret_use,
        };
        let request = RequestEnvelope::invoke(
            Some(claim.bound_to(invocation.id.clone())),
            invocation,
            vec![],
            0,
            Some(StreamDescriptors { stdin: false }),
        );
        let mut stream = DescriptorStream::new(
            tokio::net::UnixStream::connect(&broker.socket_path)
                .await
                .unwrap(),
        );
        let (_read, stdout) = tokio::net::UnixStream::pair().unwrap();
        let frame = broker.frame;
        stream
            .write_frame(&request, &[stdout.as_fd()], frame)
            .await
            .unwrap();
        let (declaration, descriptors) = stream.read_frame::<Value>(frame).await.unwrap();
        assert!(descriptors.is_empty());
        assert_eq!(
            declaration,
            json!({"apiVersion":"dekopon.dev/broker/v1alpha2","response":expected})
        );
        let (done, _) = stream.read_frame::<ResponseEnvelope>(frame).await.unwrap();
        assert!(matches!(
            done.response,
            dekopon_broker_protocol::BrokerResponse::Invocation {
                result: InvocationResult {
                    outcome: InvocationOutcome::Succeeded,
                    ..
                },
                ..
            }
        ));
    }
    by_host.close().await;
    default.close().await;
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_matches_the_default_login_whether_start_or_wait_names_it() {
    stop_matches_the_default(Defaults::One).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_matches_a_default_picked_by_host_whether_start_or_wait_names_it() {
    stop_matches_the_default(Defaults::ByHost).await;
}

async fn stop_matches_the_default(defaults: Defaults) {
    let room = Room::with_default(defaults).await;
    let runner = room.runner([
        script_call("farm start j1; farm start j2 a"),
        answer("running"),
        script_call("farm wait j1 a"),
        script_call("farm wait j2"),
    ]);
    Room::finish_turn(&runner, from("a", "start")).await;
    for job in ["a/j1", "a/j2"] {
        assert!(room.farm.runs(job));
        room.stop_turn(&runner, from("a", "wait"), |farm| {
            farm.waits.lock().last().is_some_and(|wait| wait == job)
        })
        .await;
        room.settle(&runner).await;
    }
    assert_eq!(room.farm.cancels(), ["a/j1", "a/j2"]);
    assert!(!room.farm.runs("a/j1"));
    assert!(!room.farm.runs("a/j2"));
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_keeps_the_starting_login_after_the_default_is_removed() {
    stop_keeps_the_starting_login(Defaults::One).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_keeps_the_starting_login_when_the_default_was_picked_by_host() {
    stop_keeps_the_starting_login(Defaults::ByHost).await;
}

async fn stop_keeps_the_starting_login(defaults: Defaults) {
    for (start, wait) in [
        ("farm start j1", "farm wait j1 a"),
        ("farm start j1 a", "farm wait j1"),
    ] {
        let without_default = Room::with_logins(ALL, &["ann"], &LOGINS).await;
        let room = Room::with_default(defaults).await;
        let runner = room.runner([script_call(start), answer("running"), script_call(wait)]);
        Room::finish_turn(&runner, from("a", "start")).await;
        assert!(room.farm.runs("a/j1"));
        room.stop_turn(&runner, from("a", "wait"), |farm| {
            if farm.waits.lock().is_empty() {
                return false;
            }
            fs::rename(
                &without_default.broker.socket_path,
                &room.broker.socket_path,
            )
            .unwrap();
            true
        })
        .await;
        room.settle(&runner).await;
        assert_eq!(without_default.farm.cancels(), ["a/j1"]);
        room.close().await;
        without_default.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_never_ends_another_accounts_job_when_the_starting_login_is_closed_to_it() {
    for default in [vec![login("a")], vec![login("a"), login(ELSEWHERE)]] {
        let room = Room::with_policy(
            ALL,
            &["ann"],
            &[("ann", "a"), ("ann", "b")],
            json!({"default": default, "pick": [login("b")]}),
            r#"@id("a-cancels-nothing") forbid(principal, action == Dekopon::Action::"secret.use",
                resource) when { context.capability == "farm.cancel" &&
                resource != Dekopon::Secret::"drn:secret:farm/b" };"#,
        )
        .await;
        let runner = room.runner([script_call(
            "farm start j1 b; farm start j1; farm start j2 b; farm cancel j2; farm wait xx",
        )]);
        room.stop_turn(&runner, from("a", "start"), |farm| {
            !farm.waits.lock().is_empty()
        })
        .await;
        room.settle(&runner).await;

        assert_eq!(
            room.farm.cancels(),
            ["b/j2", "b/j1"],
            "an unnamed cancel takes b, and Stop ends b's job only for b's own start"
        );
        assert!(room.farm.runs("a/j1"));
        let failures = room.events("gateway_left_work_cancel_failed");
        let [failure] = failures.as_slice() else {
            panic!("one refusal: {failures:?}")
        };
        assert_eq!(failure.field("reason"), Some("secret-denied"));
        room.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_never_gives_a_login_to_the_cancel_of_a_job_started_without_one() {
    for default in [
        vec![login(NEEDS_NONE)],
        vec![login(NEEDS_NONE), login(ELSEWHERE)],
    ] {
        let room = Room::with_policy(
            ALL,
            &["ann"],
            &[("ann", "b")],
            json!({"default": default, "pick": [login("b")]}),
            r#"@id("only-b-cancels") forbid(principal, action == Dekopon::Action::"secret.use",
                resource) when { context.capability == "farm.cancel" &&
                resource != Dekopon::Secret::"drn:secret:farm/b" };"#,
        )
        .await;
        let runner = room.runner([
            script_call("farm start j1 b"),
            answer("running"),
            script_call("farm start j1; farm wait xx"),
            script_call("farm wait j1"),
        ]);
        Room::finish_turn(&runner, from("a", "start")).await;
        for (attempt, waited) in [(1, "xx"), (2, "j1")] {
            room.stop_turn(&runner, from("a", "work"), |farm| {
                farm.waits.lock().last().is_some_and(|wait| wait == waited)
            })
            .await;
            room.settle(&runner).await;

            assert_eq!(room.farm.cancels(), [""; 0]);
            assert!(room.farm.runs("b/j1"));
            assert!(room.farm.runs("j1"));
            let failures = room.events("gateway_left_work_cancel_failed");
            assert_eq!(failures.len(), attempt, "a later Stop still knows the job");
        }
        room.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_starts_and_endings_share_the_default_login() {
    starts_and_endings_share_the_default(Defaults::One).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_starts_and_endings_share_a_default_picked_by_host() {
    starts_and_endings_share_the_default(Defaults::ByHost).await;
}

async fn starts_and_endings_share_the_default(defaults: Defaults) {
    let room = Room::with_default(defaults).await;
    let runner = room.runner([script_call(
        "farm start j1 a; farm start j1; farm start j2; farm cancel j2 a; farm wait xx",
    )]);
    room.stop_turn(&runner, from("a", "start"), |farm| {
        !farm.waits.lock().is_empty()
    })
    .await;
    room.settle(&runner).await;
    assert_eq!(room.farm.cancels(), ["a/j2", "a/j1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ending_one_login_leaves_the_same_owners_other_job_stoppable() {
    let room = Room::with_logins(ALL, &["ann"], &[("ann", "a"), ("ann", "b")]).await;
    let runner = room.runner([script_call(
        "farm start j1 a; farm start j1 b; farm cancel j1 b; farm wait xx",
    )]);
    room.stop_turn(&runner, from("a", "start"), |farm| {
        !farm.waits.lock().is_empty()
    })
    .await;
    room.settle(&runner).await;
    assert_eq!(room.farm.cancels(), ["b/j1", "a/j1"]);
    assert!(!room.farm.runs("a/j1"));
    assert!(!room.farm.runs("b/j1"));
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_uses_each_persons_named_login_for_identical_jobs() {
    let room = Room::with_logins(ALL, &["ann", "ben"], &LOGINS).await;
    let runner = room.runner([
        script_call("farm start j1 b"),
        answer("running"),
        script_call("farm start j1 a; sleep 3600"),
        script_call("farm wait j1 b"),
    ]);
    Room::finish_turn(&runner, from("b", "start")).await;
    assert!(room.farm.runs("b/j1"));
    let driver = room
        .stop_turn(&runner, from("a", "start"), |farm| farm.runs("a/j1"))
        .await;
    room.settle(&runner).await;
    assert!(stopped(&driver));
    assert_eq!(room.farm.cancels(), ["a/j1"]);
    assert!(!room.farm.runs("a/j1"));
    assert!(room.farm.runs("b/j1"));

    let driver = room
        .stop_turn(&runner, from("b", "wait"), |farm| {
            *farm.waits.lock() == ["b/j1"]
        })
        .await;
    room.settle(&runner).await;
    assert!(stopped(&driver));
    assert_eq!(room.farm.cancels(), ["a/j1", "b/j1"]);
    assert!(!room.farm.runs("b/j1"));
    assert!(room.events("gateway_left_work_cancel_failed").is_empty());
    let records = room.capture.text();
    let spans = format!("{:?}", room.spans.0.lock());
    for (_, id) in LOGINS {
        assert!(!records.contains(&bearer(id)));
        assert!(!spans.contains(&bearer(id)));
    }
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_is_denied_after_the_named_login_is_withdrawn() {
    let revoked = Room::open(ALL).await;
    let room = Room::with_logins(ALL, &["ann"], &LOGINS).await;
    let runner = room.runner([script_call("farm start j1 a; sleep 3600")]);
    let driver = room
        .stop_turn(&runner, from("a", "start"), |farm| {
            if !farm.runs("a/j1") {
                return false;
            }
            fs::rename(&revoked.broker.socket_path, &room.broker.socket_path).unwrap();
            true
        })
        .await;
    room.settle(&runner).await;
    assert!(stopped(&driver));
    assert!(room.farm.runs("a/j1"));
    assert!(room.farm.cancels().is_empty());
    assert!(revoked.farm.cancels().is_empty());
    let failures = room.events("gateway_left_work_cancel_failed");
    let [failure] = failures.as_slice() else {
        panic!("expected one refusal")
    };
    assert_eq!(failure.field("error.type"), Some("denied"));
    assert_eq!(failure.field("reason"), Some("secret-denied"));
    room.close().await;
    revoked.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_the_job_a_plugin_left_running_but_not_another_persons() {
    let room = Room::open(ALL).await;
    let runner = room.runner([
        script_call("farm start b1"),
        answer("b1 runs"),
        script_call("farm start a1; sleep 3600"),
    ]);
    Room::finish_turn(&runner, from("b", "start")).await;
    let driver = room
        .stop_turn(&runner, from("a", "start"), |farm| farm.runs("a1"))
        .await;
    room.settle(&runner).await;

    assert!(stopped(&driver), "{:?}", driver.rendered());
    assert!(
        !room.farm.runs("a1"),
        "Stop ends what the stopped turn left running"
    );
    assert!(room.farm.runs("b1"), "the other person's job keeps running");
    assert_eq!(room.farm.cancels(), ["a1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_a_job_the_turn_waited_on_only_when_the_same_conversation_started_it() {
    let room = Room::open_for(ALL, &["ann", "ben"]).await;
    let runner = room.runner([
        script_call("farm start a1"),
        answer("a1 runs"),
        script_call("farm wait a1"),
        script_call("farm wait a1"),
        script_call("farm wait a1"),
        script_call("farm wait a1"),
        script_call("farm wait a1"),
        script_call("farm wait zz"),
        script_call("farm wait a1"),
    ]);
    let there = |container: &str| {
        let mut message = from("a", "wait");
        message.conversation.container = Some(container.to_owned());
        message
    };
    Room::finish_turn(&runner, there("east")).await;
    let waits = |count: usize| move |farm: &Farm| farm.waits.lock().len() == count;

    let mut person = there("east");
    person.subject = from("b", "wait").subject;
    let mut id = there("east");
    id.conversation.id = "elsewhere".to_owned();
    let mut kind = there("east");
    kind.conversation.kind = ConversationKind::Channel;
    let others = [person, id, kind, there("west"), from("a", "wait")];
    for (index, other) in others.into_iter().enumerate() {
        let driver = room.stop_turn(&runner, other, waits(index + 1)).await;
        assert!(stopped(&driver), "{index}");
    }
    // The starter's own conversation, waiting on a job nobody started.
    let driver = room.stop_turn(&runner, there("east"), waits(6)).await;
    assert!(stopped(&driver));
    room.settle(&runner).await;
    assert!(room.farm.runs("a1"));
    room.assert_no_cancel_sent();

    let driver = room.stop_turn(&runner, there("east"), waits(7)).await;
    assert!(stopped(&driver));
    room.settle(&runner).await;
    assert!(!room.farm.runs("a1"));
    assert_eq!(room.farm.cancels(), ["a1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_list_of_jobs_never_gives_one_persons_job_to_another() {
    let room = Room::open_for(ALL, &["ann", "ben"]).await;
    let letters = || (b'a'..=b'z').chain(b'0'..=b'9').map(char::from);
    let others: Vec<String> = letters()
        .flat_map(|first| letters().map(move |second| format!("{first}{second}")))
        .filter(|job| job != "a1")
        .take(1024)
        .collect();
    let fill = format!("for job in {}; do farm start $job; done", others.join(" "));
    let runner = room.runner([
        script_call("farm start a1"),
        answer("a1 runs"),
        script_call(&fill),
        answer("they run"),
        script_call("farm start a1; sleep 3600"),
        script_call("farm wait a1"),
    ]);
    Room::finish_turn(&runner, from("a", "start")).await;
    let mut roomy = job_route(LONG, LONG);
    roomy.limits.max_capability_calls = 1024;
    run_session(
        Arc::clone(&runner),
        roomy,
        from("a", "fill"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    let starts = |farm: &Farm| farm.starts.load(Ordering::SeqCst);
    assert_eq!(starts(&room.farm), 1 + others.len());

    let driver = room
        .stop_turn(&runner, from("b", "start"), |farm| {
            starts(farm) == 2 + others.len()
        })
        .await;
    room.settle(&runner).await;
    assert!(stopped(&driver), "{:?}", driver.rendered());
    assert!(room.farm.runs("a1"), "another person's Stop ended the job");
    room.assert_no_cancel_sent();
    let refused = room.events("gateway_left_work_not_remembered");
    let [refused] = refused.as_slice() else {
        panic!("one job too many: {refused:?}");
    };
    assert_eq!(refused.field("capability"), Some("farm.cancel"));

    room.stop_turn(&runner, from("a", "wait"), |farm| {
        !farm.waits.lock().is_empty()
    })
    .await;
    room.settle(&runner).await;
    assert_eq!(
        room.farm.cancels(),
        ["a1"],
        "its owner's Stop still ends it"
    );
    assert!(!room.farm.runs("a1"));
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ungranted_cancel_still_stops_the_turn_and_traces_the_refusal() {
    let room = Room::open(&["farm.start", "farm.wait"]).await;
    let runner = room.runner([script_call("farm start a1; sleep 3600")]);
    let driver = room
        .stop_turn(&runner, from("a", "start"), |farm| farm.runs("a1"))
        .await;
    room.settle(&runner).await;

    assert!(stopped(&driver), "{:?}", driver.rendered());
    assert!(room.farm.runs("a1"));
    assert_eq!(room.farm.cancels(), [""; 0]);
    let refusals = room.events("gateway_left_work_cancel_failed");
    let [refusal] = refusals.as_slice() else {
        panic!("one refusal: {refusals:?}");
    };
    assert_eq!(refusal.field("error.type"), Some("denied"));
    assert_eq!(refusal.parent(), Some("gateway.left_work.cancel"));
    assert!(refusal.field("reason").is_some(), "{refusal:?}");
    assert!(room.trace("gateway.session").is_some());
    assert_eq!(
        room.trace("gateway.left_work.cancel"),
        room.trace("gateway.session")
    );
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_cancel_is_traced_and_the_next_stop_tries_again() {
    let room = Room::open(ALL).await;
    let runner = room.runner([
        script_call("farm start a1; sleep 3600"),
        script_call("farm wait a1"),
    ]);
    room.farm.broken.store(true, Ordering::SeqCst);
    room.stop_turn(&runner, from("a", "start"), |farm| farm.runs("a1"))
        .await;
    room.settle(&runner).await;
    assert!(room.farm.runs("a1"));
    let failures = room.events("gateway_left_work_cancel_failed");
    let [failure] = failures.as_slice() else {
        panic!("one failure: {failures:?}");
    };
    assert_eq!(failure.field("error.type"), Some("failed"));

    room.farm.broken.store(false, Ordering::SeqCst);
    room.stop_turn(&runner, from("a", "wait"), |farm| {
        !farm.waits.lock().is_empty()
    })
    .await;
    room.settle(&runner).await;
    assert!(!room.farm.runs("a1"));
    assert_eq!(room.farm.cancels(), ["a1", "a1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stopped_reply_does_not_wait_for_the_cancel() {
    let room = Room::open(ALL).await;
    room.farm.hung.store(true, Ordering::SeqCst);
    let runner = room.runner([script_call("farm start a1; sleep 3600")]);
    let driver = room
        .stop_turn(&runner, from("a", "start"), |farm| farm.runs("a1"))
        .await;
    assert!(stopped(&driver), "{:?}", driver.rendered());
    until(SOON, || room.farm.cancels() == ["a1"]).await;
    assert!(room.farm.runs("a1"), "the cancel has not answered");
    until(SOON, || room.trace("gateway.session").is_some()).await;
    for event in [
        "gateway_left_work_cancelled",
        "gateway_left_work_cancel_failed",
    ] {
        assert!(room.events(event).is_empty(), "{event}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_asks_nothing_about_a_job_the_turn_already_ended() {
    let room = Room::open(ALL).await;
    let runner = room.runner([script_call("farm start a1; farm cancel a1; farm wait a1")]);
    room.stop_turn(&runner, from("a", "start"), |farm| {
        !farm.waits.lock().is_empty()
    })
    .await;
    room.settle(&runner).await;
    assert_eq!(room.farm.cancels(), ["a1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_what_a_background_job_left_running() {
    let room = Room::open(ALL).await;
    let runner = room.runner([
        script_call("{ farm start a1; sleep 3600; } &"),
        answer("started"),
        script_call("{ farm start b1; sleep 3600; } &"),
        answer("started"),
    ]);
    Room::finish_turn(&runner, from("a", "start")).await;
    Room::finish_turn(&runner, from("b", "start")).await;
    until(SOON, || room.farm.runs("a1") && room.farm.runs("b1")).await;
    let driver = Arc::new(RecordingDriver::default());
    room.say_stop(&runner, &driver, from("a", "stop")).await;
    until(SOON, || !room.farm.runs("a1")).await;
    room.settle(&runner).await;
    assert!(room.farm.runs("b1"));
    assert_eq!(room.farm.cancels(), ["a1"]);
    runner.jobs.seal();
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_reaches_only_the_turns_of_its_own_conversation() {
    let room = Room::open(ALL).await;
    let runner = room.runner([script_call("farm start a1; sleep 3600")]);
    let place = |container: Option<&str>, kind: ConversationKind| {
        let mut message = from("a", "stop");
        message.conversation.container = container.map(str::to_owned);
        message.conversation.kind = kind;
        message
    };
    let here = place(Some("east"), ConversationKind::DirectMessage);
    let driver = Arc::new(RecordingDriver::default());
    let turn = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            job_route(LONG, LONG),
            here.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    until(SOON, || room.farm.runs("a1")).await;
    for other in [
        place(Some("west"), ConversationKind::DirectMessage),
        place(None, ConversationKind::DirectMessage),
        place(Some("east"), ConversationKind::Channel),
    ] {
        let stop = crate::transport::CancelRequest::of(&other);
        assert_eq!(
            runner.gate.cancel(&stop).running,
            crate::session::CancelOutcome::NoSession
        );
    }
    let stop = crate::transport::CancelRequest::of(&here);
    assert_eq!(
        runner.gate.cancel(&stop).running,
        crate::session::CancelOutcome::Cancelled
    );
    tokio::time::timeout(SOON, turn).await.unwrap().unwrap();
    room.settle(&runner).await;
    assert_eq!(room.farm.cancels(), ["a1"]);
    room.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_started_again_by_someone_else_still_belongs_to_who_started_it() {
    let room = Room::open_for(ALL, &["ann", "ben"]).await;
    let runner = room.runner([
        script_call("farm start b1"),
        answer("b1 runs"),
        script_call("farm start b1; sleep 3600"),
        script_call("farm wait b1"),
        script_call("farm wait b1"),
        script_call("farm start b1; sleep 3600"),
        script_call("farm wait b1"),
    ]);
    let starts = |count: usize| move |farm: &Farm| farm.starts.load(Ordering::SeqCst) == count;
    let waits = |count: usize| move |farm: &Farm| farm.waits.lock().len() == count;
    Room::finish_turn(&runner, from("b", "start")).await;

    room.stop_turn(&runner, from("a", "start"), starts(2)).await;
    room.stop_turn(&runner, from("a", "wait"), waits(1)).await;
    room.settle(&runner).await;
    assert!(room.farm.runs("b1"));
    room.assert_no_cancel_sent();

    room.farm.broken.store(true, Ordering::SeqCst);
    room.stop_turn(&runner, from("b", "wait"), waits(2)).await;
    room.settle(&runner).await;
    assert_eq!(room.farm.cancels(), ["b1"]);
    room.farm.broken.store(false, Ordering::SeqCst);
    room.stop_turn(&runner, from("a", "start"), starts(3)).await;
    room.settle(&runner).await;
    assert!(
        room.farm.runs("b1"),
        "a failed cancel does not free the job"
    );
    assert_eq!(room.farm.cancels(), ["b1"]);

    room.stop_turn(&runner, from("b", "wait"), waits(3)).await;
    room.settle(&runner).await;
    assert!(!room.farm.runs("b1"));
    assert_eq!(room.farm.cancels(), ["b1", "b1"]);
    room.close().await;
}

#[derive(Clone, Copy, Debug)]
enum Followed {
    Turn,
    Job,
    JobAlreadyEndedByTheSignal,
}

#[tokio::test(flavor = "multi_thread")]
async fn ending_an_invitation_ends_left_work_only_for_the_person_and_conversation_that_ended_it() {
    for followed in [
        Followed::Turn,
        Followed::Job,
        Followed::JobAlreadyEndedByTheSignal,
    ] {
        let mut elsewhere = from("a", "stop");
        elsewhere.conversation.id = "elsewhere".to_owned();
        for (stop, ends) in [
            (from("b", "stop"), false),
            (elsewhere, false),
            (from("a", "stop"), true),
        ] {
            let room = Room::open(ALL).await;
            let script = match followed {
                Followed::Turn => "farm start a1; sleep 3600",
                Followed::Job | Followed::JobAlreadyEndedByTheSignal => {
                    "{ farm start a1; sleep 3600; } &"
                }
            };
            let mut runner =
                Arc::into_inner(room.runner([script_call(script), answer("started")])).unwrap();
            let table = Arc::new(crate::follow::FollowTable::restored(
                None,
                Vec::new(),
                std::time::SystemTime::now(),
            ));
            runner.follow = Some(Arc::clone(&table));
            let runner = Arc::new(runner);
            let mut route = job_route(LONG, LONG);
            route.follow = true;
            let mut message = from("a", "start");
            let key = route.follow_key(&message.conversation);
            let now = std::time::SystemTime::now();
            table
                .stay_and_write(&key, crate::follow::FollowHome::Memory, now)
                .unwrap();
            let invitation = table.ticket(&key, now).invitation().unwrap();
            message.message_id = MessageId::Follow("1".to_owned(), invitation);
            let owner = crate::jobs::JobOwner::of(&message);
            let turn = tokio::spawn(
                run_session(
                    Arc::clone(&runner),
                    route,
                    message,
                    Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
                )
                .with_current_subscriber(),
            );
            until(SOON, || room.farm.runs("a1")).await;
            let over = || {
                runner
                    .jobs
                    .list(&owner)
                    .iter()
                    .all(|job| matches!(job.state, dekopon_process::JobState::Finished { .. }))
            };
            match followed {
                Followed::Turn => {}
                Followed::Job => assert!(!over()),
                Followed::JobAlreadyEndedByTheSignal => {
                    assert!(table.suspend_invitation(&key, invitation));
                    until(SOON, over).await;
                    room.settle(&runner).await;
                    room.assert_no_cancel_sent();
                }
            }
            let stop = crate::transport::CancelRequest::of(&stop);
            runner.gate.cancel_invitation(&key, invitation, &stop);
            runner.jobs.cancel_invitation(&key, invitation, &stop);
            tokio::time::timeout(SOON, turn).await.unwrap().unwrap();
            until(SOON, over).await;
            if ends {
                until(SOON, || !room.farm.runs("a1")).await;
            }
            room.settle(&runner).await;
            if ends {
                assert_eq!(room.farm.cancels(), ["a1"], "{followed:?}");
            } else {
                assert!(room.farm.runs("a1"), "{followed:?}");
                room.assert_no_cancel_sent();
            }
            room.close().await;
        }
    }
}
