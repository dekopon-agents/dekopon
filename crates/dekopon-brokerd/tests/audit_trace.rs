#![cfg(test)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};

use dekopon_broker::{
    AttestorGrant, Broker, BrokerLimits, ConstraintCatalog, ConstraintSet, IdentityDirectory,
    InvocationRequest, PolicyEngine, PolicyWorld,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_broker_protocol::{
    Attestation, BrokerClient, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind,
    FrameLimits, TraceParent,
};
use dekopon_brokerd::{BrokerServer, MappedPeer, ServerLimits, current_uid};
use dekopon_capability::{ExecutionConstraints, InvocationOutcome};
use dekopon_core::{
    Actor, AgentId, CapabilityId, InvocationId, PrincipalId, ProviderId, Subject, TransportId,
};
use dekopon_test_support::{provider_fixture, shutdown_on};
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tokio::{net::UnixListener, sync::oneshot, task::JoinHandle};
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

dekopon_test_support::script_worker!();

#[path = "fixture/parked_component.rs"]
mod parked_component;

const CLIENT_TRACE_ID: [u8; 16] = [
    0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36,
];
const CLIENT_SPAN_ID: [u8; 8] = [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7];
const CLIENT_TRACE_HEX: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const AGENT: &str = "chat-agent";

const POLICY: &str = r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent");

@id("cpetersen-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.agent == "chat-agent" };
"#;

#[derive(Clone, Debug)]
struct Captured {
    fields: String,
    trace_id: String,
    scope: Vec<String>,
}

#[derive(Clone, Debug)]
struct Entered {
    name: &'static str,
    trace_id: String,
}

#[derive(Clone, Debug, Default)]
struct Probe {
    exported: dekopon_test_support::ExportedSpans,
    audits: Arc<Mutex<Vec<Captured>>>,
    entered: Arc<Mutex<Vec<Entered>>>,
    fields: Arc<Mutex<Vec<(&'static str, String)>>>,
}

impl Probe {
    fn audits(&self) -> Vec<Captured> {
        self.audits.lock().clone()
    }

    fn traces_entered(&self, name: &str) -> Vec<String> {
        self.entered
            .lock()
            .iter()
            .filter(|entered| entered.name == name)
            .map(|entered| entered.trace_id.clone())
            .collect()
    }

    fn span_fields(&self, name: &str) -> Vec<String> {
        self.fields
            .lock()
            .iter()
            .filter(|(span, _)| *span == name)
            .map(|(_, fields)| fields.clone())
            .collect()
    }
}

impl<S> tracing_subscriber::Layer<S> for Probe
where
    S: tracing::Subscriber + for<'lookup> tracing_subscriber::registry::LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let metadata = attributes.metadata();
        if !metadata.target().starts_with("dekopon") {
            return;
        }
        let mut fields = String::new();
        attributes.record(&mut Visitor(&mut fields));
        self.fields.lock().push((metadata.name(), fields));
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let Some(span) = context.span(id) else {
            return;
        };
        if !span.metadata().target().starts_with("dekopon") {
            return;
        }
        let mut fields = String::new();
        values.record(&mut Visitor(&mut fields));
        self.fields.lock().push((span.metadata().name(), fields));
    }

    fn on_enter(&self, id: &tracing::span::Id, context: tracing_subscriber::layer::Context<'_, S>) {
        let Some(span) = context.span(id) else {
            return;
        };
        if !span.metadata().target().starts_with("dekopon") {
            return;
        }
        let trace_id = opentelemetry::Context::current()
            .span()
            .span_context()
            .trace_id()
            .to_string();
        self.entered.lock().push(Entered {
            name: span.metadata().name(),
            trace_id,
        });
    }

    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() != "dekopon_broker::audit" {
            return;
        }
        let mut fields = String::new();
        event.record(&mut Visitor(&mut fields));
        let native = opentelemetry::Context::current();
        let trace_id = native.span().span_context().trace_id().to_string();
        let scope = context
            .event_span(event)
            .into_iter()
            .flat_map(|span| span.scope())
            .map(|span| span.metadata().name().to_owned())
            .collect();
        self.audits.lock().push(Captured {
            fields,
            trace_id,
            scope,
        });
    }
}

struct Visitor<'a>(&'a mut String);

impl tracing::field::Visit for Visitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

static SEQUENTIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn install() -> Probe {
    static INSTALLED: OnceLock<(Probe, SdkTracerProvider)> = OnceLock::new();
    INSTALLED
        .get_or_init(|| {
            let probe = Probe::default();
            let provider = SdkTracerProvider::builder()
                .with_span_processor(probe.exported.clone())
                .build();
            tracing_subscriber::registry()
                .with(
                    tracing_opentelemetry::layer()
                        .with_error_events_to_status(false)
                        .with_tracer(opentelemetry::trace::TracerProvider::tracer(
                            &provider,
                            "audit-trace-test",
                        )),
                )
                .with(probe.clone())
                .init();
            (probe, provider)
        })
        .0
        .clone()
}

fn principal(name: &str) -> PrincipalId {
    name.parse().expect("valid principal fixture")
}

fn trace_parent() -> TraceParent {
    TraceParent::new(CLIENT_TRACE_ID, CLIENT_SPAN_ID, 1).expect("valid W3C parent fixture")
}

fn session() -> Attestation {
    Attestation::for_subject(
        dekopon_core::AttestedSubject::one(
            SUBJECT
                .parse::<Subject>()
                .expect("canonical subject fixture"),
        )
        .expect("one-form subject"),
        AGENT.parse::<AgentId>().expect("valid agent fixture"),
    )
}

fn chat_claim() -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            SUBJECT
                .parse::<Subject>()
                .expect("canonical subject fixture"),
        )
        .expect("one-form subject"),
        AGENT.parse::<AgentId>().expect("valid agent fixture"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack"
                .parse::<TransportId>()
                .expect("valid transport fixture"),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            delivery: None,
            trigger: dekopon_broker_protocol::Trigger::Message,
        },
    )
}

fn bind_fixture(path: &Path) -> UnixListener {
    let listener = UnixListener::bind(path).expect("bind server fixture");
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
        .expect("secure server fixture");
    listener
}

enum Fixture<'a> {
    Cli,
    Http(&'a str),
    Command(&'a Path),
}

async fn broker(fixture: Fixture<'_>) -> Arc<Broker> {
    let (path, authority) = match fixture {
        Fixture::Cli => (provider_fixture("cli-probe-provider.wasm"), None),
        Fixture::Http(host) => (provider_fixture("http-probe-provider.wasm"), Some(host)),
        Fixture::Command(path) => (path.to_owned(), None),
    };
    let (provider, action) = match authority {
        None => ("cli-probe", "cli-probe.upper"),
        Some(_) => ("http-probe", "http-probe.conditional-write"),
    };
    let constraints = ExecutionConstraints {
        http: authority.map(|host| dekopon_capability::HttpConstraints {
            allowed_hosts: vec![host.to_owned()],
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 1,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        }),
        ..Default::default()
    };
    let policy = POLICY
        .replace("cli-probe.upper", action)
        .replace("cli-probe", provider);
    let registry = BrokerProviderRegistry::load([path], BrokerHostLimits::default())
        .await
        .expect("load provider fixture");
    let actions = std::iter::once(action).chain(match fixture {
        Fixture::Cli => Some("cli-probe.count"),
        Fixture::Http(_) | Fixture::Command(_) => None,
    });
    let routes = actions.map(|action| {
        (
            action.parse::<CapabilityId>().expect("capability"),
            provider.parse::<ProviderId>().expect("provider"),
        )
    });
    let world = PolicyWorld::new(
        [principal("caller"), principal("cpetersen")],
        routes.clone(),
    )
    .expect("distinct fixtures build a world");
    Arc::new(
        Broker::new(
            registry,
            principal("broker-test"),
            PolicyEngine::new(&policy, &world).expect("fixture policy validates"),
            ConstraintCatalog::new(routes.map(|(action, provider)| {
                (
                    action,
                    ConstraintSet {
                        egress_profile: None,
                        provider,
                        constraints: constraints.clone(),
                    },
                )
            }))
            .expect("distinct capabilities build a catalog"),
            IdentityDirectory::new([(
                SUBJECT
                    .parse::<Subject>()
                    .expect("canonical subject fixture"),
                principal("cpetersen"),
            )])
            .expect("one mapping builds a directory"),
            BrokerLimits::default(),
        )
        .expect("broker starts"),
    )
}

struct Served<E> {
    client: BrokerClient,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<Result<(), E>>,
    _directory: tempfile::TempDir,
}

impl<E: std::fmt::Debug> Served<E> {
    async fn run(&self, invocation: &str, argv: &[&str]) -> dekopon_broker_protocol::RunOutcome {
        use dekopon_broker_protocol::{Arg, InvokeAssets, RunRequest, Streams};
        let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let captured = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
            bytes
        });
        let response = self
            .client
            .run(
                Some(session()),
                RunRequest {
                    invocation: invocation.parse().unwrap(),
                    trace_parent: trace_parent(),
                    word: "probe".to_owned(),
                    argv: argv
                        .iter()
                        .map(|argument| Arg::Text((*argument).to_owned()))
                        .collect(),
                },
                InvokeAssets {
                    streams: Some(Streams {
                        stdin: None,
                        stdout: host.into(),
                    }),
                    ..Default::default()
                },
                async |_| unreachable!(),
            )
            .await
            .unwrap();
        captured.join().unwrap();
        response.outcome
    }

    async fn stop(self) {
        self.shutdown.send(()).expect("signal clean shutdown");
        self.task
            .await
            .expect("server task exits")
            .expect("server shuts down");
    }
}

async fn serve(fixture: Fixture<'_>) -> Served<impl std::fmt::Debug> {
    let directory = tempfile::tempdir().expect("create fixture directory");
    std::fs::set_permissions(
        directory.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .expect("private fixture directory");
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let uid = current_uid();
    let server = BrokerServer::new(
        broker(fixture).await,
        BTreeMap::from([(
            uid,
            MappedPeer {
                context: dekopon_broker::AuthenticatedContext::new(
                    principal("caller"),
                    Actor::Agent {
                        agent: "brokerd-test".parse::<AgentId>().expect("valid agent"),
                    },
                )
                .expect("trusted context binds"),
                attestor: Some(AttestorGrant { namespaces: None }),
            },
        )]),
        ServerLimits {
            frame: FrameLimits {
                max_frame_bytes: 64 * 1024,
                io_timeout: Duration::from_secs(2),
            },
            max_connections: 4,
            shutdown_grace: Duration::from_secs(2),
            call_allowance: Duration::MAX,
        },
    )
    .expect("server starts");
    let (shutdown, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let client = BrokerClient::new(&socket_path, uid, FrameLimits::default()).expect("client");
    Served {
        client,
        shutdown,
        task,
        _directory: directory,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_audit_record_carries_the_client_s_w3c_trace_id() {
    let _guard = SEQUENTIAL.lock().await;
    let probe = install();
    let served = serve(Fixture::Cli).await;
    probe.exported.clear();
    let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let captured = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
        bytes
    });

    let invoked = served
        .client
        .invoke(
            Some(session()),
            InvocationRequest {
                id: "invoke-traced".parse::<InvocationId>().expect("invocation"),
                capability: "cli-probe.upper"
                    .parse::<CapabilityId>()
                    .expect("capability"),
                trace_parent: trace_parent(),
                memory: None,
                secret_use: None,
                input: serde_json::json!({"text": "hello through broker"}),
            },
            dekopon_broker_protocol::InvokeAssets {
                streams: Some(dekopon_broker_protocol::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
            async |_upcall| unreachable!(),
        )
        .await
        .expect("the authorized invocation completes");
    assert_eq!(
        captured.join().unwrap(),
        b"{\"text\":\"HELLO THROUGH BROKER\"}\n"
    );
    assert_eq!(invoked.result.outcome, InvocationOutcome::Succeeded);

    let refused = served
        .client
        .invoke(
            Some(chat_claim()),
            InvocationRequest {
                id: "refused-traced"
                    .parse::<InvocationId>()
                    .expect("invocation"),
                capability: "cli-probe.count"
                    .parse::<CapabilityId>()
                    .expect("capability"),
                trace_parent: trace_parent(),
                memory: None,
                secret_use: None,
                input: serde_json::json!({"text": "hello"}),
            },
            Default::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .expect("a refused call is still an accounted decision");
    assert_eq!(refused.result.outcome, InvocationOutcome::Denied);

    served.stop().await;

    assert_eq!(probe.exported.statuses("broker.invocation").len(), 2);
    assert!(
        probe
            .exported
            .find(
                "broker.authorize",
                &[
                    ("invocation", "refused-traced"),
                    ("outcome", "policy-denied")
                ]
            )
            .is_some()
    );
    assert!(probe.exported.statuses("broker.admit").is_empty());
    for (id, word) in [
        ("invoke-traced", "succeeded"),
        ("refused-traced", "refused_by_policy"),
    ] {
        let span = probe
            .exported
            .find(
                "broker.invocation",
                &[("invocation", id), ("outcome", word)],
            )
            .expect("direct invocation");
        assert_eq!(span.status, opentelemetry::trace::Status::Unset);
    }
    let records = probe.audits();
    for invocation in ["invoke-traced", "refused-traced"] {
        let matching = records
            .iter()
            .filter(|record| {
                record
                    .fields
                    .contains(&format!("invocation.id={invocation}"))
            })
            .collect::<Vec<_>>();
        assert!(
            !matching.is_empty(),
            "{invocation} produced no audit record: {records:?}"
        );
        for record in matching {
            assert_eq!(
                record.trace_id, CLIENT_TRACE_HEX,
                "an audit record left the client's trace: {record:?}"
            );
            assert!(
                record.scope.contains(&"broker.invocation".to_owned()),
                "an audit record was emitted outside the invocation span: {record:?}"
            );
        }
    }
    assert!(
        records
            .iter()
            .any(|record| record.fields.contains("broker.execution")),
        "{records:?}"
    );

    let span = probe
        .span_fields("broker.invocation")
        .into_iter()
        .find(|fields| fields.contains("invocation=refused-traced"))
        .expect("the refused call opened its invocation span");
    assert!(span.contains(&format!("subject={SUBJECT}")), "{span}");
    assert!(span.contains(&format!("agent={AGENT}")), "{span}");
}

#[tokio::test(flavor = "multi_thread")]
async fn command_parsing_and_the_grant_check_stay_in_the_invocations_trace() {
    use dekopon_broker_protocol::RunOutcome;
    let _guard = SEQUENTIAL.lock().await;
    let probe = install();
    probe.entered.lock().clear();
    let mut outcomes = Vec::new();
    for (invocation, argv, word) in [
        ("run-traced", &["--help"][..], "succeeded"),
        ("run-granted", &["upper", "--text", "hi"][..], "succeeded"),
        ("run-invalid", &["unknown-option"][..], "exited_nonzero"),
    ] {
        let served = serve(Fixture::Cli).await;
        probe.exported.clear();
        outcomes.push(served.run(invocation, argv).await);
        served.stop().await;
        let spans = &probe.exported;
        let call = spans
            .find("broker.invocation", &[("invocation", invocation)])
            .unwrap();
        assert_eq!(call.parent_span_id.to_bytes(), CLIENT_SPAN_ID);
        let command = spans.find("broker.command_run", &[]).unwrap();
        assert_eq!(command.parent_span_id, call.span_context.span_id());
        if let Some(RunOutcome::Invoked { .. }) = outcomes.last() {
            for name in ["broker.authorize", "broker.execute"] {
                let step = spans.find(name, &[]).unwrap();
                assert_eq!(step.parent_span_id, call.span_context.span_id());
            }
            spans.assert_outcome("provider.invoke", "succeeded");
        }
        for name in [
            "broker.command_grant",
            "broker.admit",
            "broker.storage_grant",
        ] {
            assert!(spans.statuses(name).is_empty(), "{name}");
        }
        for name in [
            "broker.command_run",
            "provider.run_command",
            "broker.invocation",
        ] {
            assert_eq!(spans.statuses(name).len(), 1, "{name}");
            spans.assert_outcome(name, word);
        }
    }
    assert!(
        matches!(outcomes[0], RunOutcome::Rendered { status: 0, .. }),
        "{outcomes:?}"
    );
    assert!(
        matches!(&outcomes[1], RunOutcome::Invoked { capability, .. }
            if capability.as_str() == "cli-probe.upper"),
        "{outcomes:?}"
    );
    for name in [
        "broker.command_run",
        "provider.run_command",
        "broker.invocation",
    ] {
        let traces = probe.traces_entered(name);
        assert!(!traces.is_empty(), "{name} was never entered");
        assert!(traces.iter().all(|trace| trace == CLIENT_TRACE_HEX));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ungranted_proposal_records_the_reply_on_its_only_invocation() {
    use dekopon_broker_protocol::RunOutcome;
    let _guard = SEQUENTIAL.lock().await;
    let probe = install();
    let served = serve(Fixture::Cli).await;
    let spans = &probe.exported;
    probe.entered.lock().clear();
    spans.clear();
    let reply = served.run("run-refused", &["count", "--text", "hi"]).await;
    served.stop().await;
    let RunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = reply
    else {
        panic!("expected a rendered refusal: {reply:?}");
    };
    assert_eq!(status, 127);
    assert!(stdout.is_empty());
    assert_eq!(
        stderr,
        "dekopon-shell: probe: cli-probe.count isn't granted in this chat. Granted here: cli-probe.upper. `probe --help` shows command syntax.\n"
    );
    assert_eq!(
        spans.statuses("broker.invocation"),
        [opentelemetry::trace::Status::Unset]
    );
    assert!(
        spans
            .find(
                "broker.invocation",
                &[
                    ("invocation", "run-refused"),
                    ("capability", "cli-probe.count"),
                    ("outcome", "refused_by_policy"),
                    ("broker.refusal", &stderr),
                ]
            )
            .is_some()
    );
    assert_eq!(
        probe.traces_entered("broker.invocation"),
        [CLIENT_TRACE_HEX]
    );
    for name in ["broker.authorize", "broker.command_grant"] {
        assert!(spans.statuses(name).is_empty(), "{name}");
    }
}

async fn run_http_probe(authority: &str, scheme: &str) {
    let served = serve(Fixture::Http(authority)).await;
    let leg = dekopon_agent::BrokerLeg::connect(served.client.clone(), Some(session()))
        .await
        .unwrap();
    let script = format!(
        "httpprobe conditional-write --uri {scheme}://{authority}/reply --expected-etag missing"
    );
    let result = tokio::task::spawn_blocking(move || {
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        )
        .run(&script, &leg)
    })
    .await
    .unwrap();
    served.stop().await;
    assert_eq!(
        result.exit_code,
        dekopon_process::ExitCode::FAILURE,
        "{}",
        result.output
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unresolved_destination_explains_a_provider_exit_without_a_sent_request() {
    let _guard = SEQUENTIAL.lock().await;
    let spans = install().exported;
    spans.clear();
    let host = format!("{}.invalid", "a".repeat(64));
    run_http_probe(&host, "https").await;
    assert!(
        spans
            .find("http.request", &[("error.code", "Dns")])
            .is_some()
    );
    for name in [
        "http.request",
        "provider.invoke",
        "broker.execute",
        "broker.invocation",
    ] {
        spans.assert_outcome(name, "failed");
    }
    spans.assert_outcome("shell.command", "exited_nonzero");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_provider_exit_reports_the_last_http_answer() {
    use dekopon_test_support::LoopbackServer;
    let _guard = SEQUENTIAL.lock().await;
    let spans = install().exported;
    for (status, word) in [
        (404, "not_found"),
        (403, "refused_by_service"),
        (429, "over_limit"),
        (502, "failed"),
        (200, "exited_nonzero"),
    ] {
        spans.clear();
        let server = LoopbackServer::once(
            format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        );
        run_http_probe(server.authority(), "http").await;
        let sent = server.request_text().to_ascii_lowercase();
        assert!(server.recorded().is_empty());
        assert!(sent.starts_with("get /reply http/1.1\r\n"));
        assert!(!sent.contains("authorization:"));
        server.join();
        spans.assert_outcome(
            "http.request",
            if status == 200 { "succeeded" } else { word },
        );
        if status >= 400 {
            assert!(
                spans
                    .find("http.request", &[("error.type", &status.to_string())])
                    .is_some()
            );
        }
        spans.assert_outcome("provider.invoke", word);
        spans.assert_outcome("broker.execute", word);
        spans.assert_outcome("broker.invocation", word);
        spans.assert_outcome("shell.command", "exited_nonzero");
        spans.assert_outcome("shell.script", "exited_nonzero");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn command_parsing_reports_rendered_exits_and_broken_guest_answers() {
    let _guard = SEQUENTIAL.lock().await;
    let spans = install().exported;
    for (status, word) in [
        (Some(0), "succeeded"),
        (Some(2), "exited_nonzero"),
        (Some(5), "outcome_unknown"),
        (Some(75), "over_limit"),
        (Some(124), "timed_out"),
        (Some(126), "refused_by_policy"),
        (Some(141), "cancelled"),
        (None, "failed"),
    ] {
        spans.clear();
        let component = match status {
            Some(code) => parked_component::with_command(
                &serde_json::json!({
                    "outcome":"rendered","stdout":"","stderr":"","status":code
                })
                .to_string(),
            ),
            None => parked_component::component(),
        };
        let served = serve(Fixture::Command(component.path())).await;
        let response = served.run("render", &[]).await;
        served.stop().await;
        for name in [
            "provider.run_command",
            "broker.command_run",
            "broker.invocation",
        ] {
            spans.assert_outcome(name, word);
        }
        match status {
            Some(code) => assert!(
                matches!(response, dekopon_broker_protocol::RunOutcome::Rendered { status, .. } if status == code)
            ),
            None => assert!(matches!(
                response,
                dekopon_broker_protocol::RunOutcome::Refused { .. }
            )),
        }
    }
}
