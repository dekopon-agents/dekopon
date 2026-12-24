#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use dekopon_broker::{
    AgentCredentials, AssetInvocationResult, Attestation, AttestorGrant, AuthenticatedContext,
    Broker, BrokerBuildError, BrokerError, BrokerLimits, ConstraintCatalog, ConstraintSet,
    IdentityDirectory, InvocationRequest, Leniency, LoginFailure, PolicyEngine, PolicyWorld,
    SecretCatalog, SecretMaterial, SecretResolutionError, SecretResolver, SecretUseBinding,
    StartupWarning,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry, CommandRunOutcome};
use dekopon_capability::{EffectKind, ExecutionConstraints, HttpConstraints, HttpPathRule};
use dekopon_core::{
    Actor, AgentId, CapabilityId, InvocationId, PrincipalId, ProviderFailureDetail, ProviderId,
    Redacted, RiskLevel, SecretDrn, SecretSinkKind, SecretUseProposal, Subject,
};
use dekopon_test_support::{CaptureLayer, LoopbackServer, provider_fixture};
use serde_json::json;

use super::{audit_capture, audit_records};

const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

const SLACK_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";

const GATEWAY: &str = "gateway";

pub(super) fn principal(name: &str) -> PrincipalId {
    name.parse::<PrincipalId>()
        .expect("valid principal fixture")
}

fn agent(name: &str) -> AgentId {
    name.parse::<AgentId>().expect("valid agent fixture")
}

fn subject(canonical: &str) -> Subject {
    canonical
        .parse::<Subject>()
        .expect("canonical subject fixture")
}

pub(super) fn caller_subject(name: &str) -> Subject {
    subject(&format!(
        "drn:slack:user:t0123abc:u{}",
        name.replace('-', "")
    ))
}

pub(super) fn callers<'a>(names: impl IntoIterator<Item = &'a str>) -> IdentityDirectory {
    IdentityDirectory::new(
        names
            .into_iter()
            .map(|name| (caller_subject(name), principal(name))),
    )
    .expect("distinct caller fixtures build a directory")
}

pub(super) fn session(name: &str, agent_name: &str) -> AuthenticatedContext {
    AuthenticatedContext::attested(
        principal(name),
        Actor::Agent {
            agent: agent(agent_name),
        },
        principal(GATEWAY),
        caller_subject(name),
    )
    .expect("attested context is valid")
}

pub(super) fn direct_peer(name: &str, agent_name: &str) -> AuthenticatedContext {
    AuthenticatedContext::new(
        principal(name),
        Actor::Agent {
            agent: agent(agent_name),
        },
    )
    .expect("trusted agent context is valid")
}

async fn invoke_as(
    broker: &Broker,
    name: &str,
    agent_name: &str,
    request: InvocationRequest,
) -> Result<AssetInvocationResult, BrokerError> {
    invoke_printing(broker, name, agent_name, request)
        .await
        .map(|(result, _)| result)
}

pub(super) async fn invoke_printing(
    broker: &Broker,
    name: &str,
    agent_name: &str,
    request: InvocationRequest,
) -> Result<(AssetInvocationResult, String), BrokerError> {
    let attestation = Attestation::for_subject(
        dekopon_core::AttestedSubject::one(caller_subject(name)).expect("one-form subject"),
        agent(agent_name),
    )
    .bound_to(request.id.clone());
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().expect("test stdout pipe");
    let capture = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut bytes).expect("stdout capture");
        bytes
    });
    let result = broker
        .invoke(
            &service_context(GATEWAY),
            Some(&AttestorGrant { namespaces: None }),
            Some(&attestation),
            request,
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await;
    let stdout = capture.join().expect("stdout capture thread");
    result.map(|result| {
        (
            result,
            String::from_utf8(stdout).expect("provider stdout is UTF-8"),
        )
    })
}

pub(super) fn service_context(name: &str) -> AuthenticatedContext {
    AuthenticatedContext::new(
        principal(name),
        Actor::Service {
            principal: principal(name),
        },
    )
    .expect("trusted service context is valid")
}

pub(super) fn request(id: &str, capability: &str, input: serde_json::Value) -> InvocationRequest {
    InvocationRequest {
        id: id
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
        capability: capability
            .parse::<CapabilityId>()
            .expect("valid capability fixture"),
        trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
        input,
        secret_use: None,
    }
}

pub(super) fn set(provider: &str, constraints: ExecutionConstraints) -> ConstraintSet {
    set_with_metadata(provider, EffectKind::ReadOnly, RiskLevel::Low, constraints)
}

pub(super) fn set_with_metadata(
    provider: &str,
    effect: EffectKind,
    risk: RiskLevel,
    constraints: ExecutionConstraints,
) -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: provider
            .parse::<ProviderId>()
            .expect("valid provider fixture"),
        effect,
        risk,
        constraints,
    }
}

pub(super) fn catalog<'a>(
    entries: impl IntoIterator<Item = (&'a str, ConstraintSet)>,
) -> ConstraintCatalog {
    ConstraintCatalog::new(entries.into_iter().map(|(capability, set)| {
        (
            capability
                .parse::<CapabilityId>()
                .expect("valid capability fixture"),
            set,
        )
    }))
    .expect("distinct capability fixtures build a catalog")
}

pub(super) fn credentials(lists: serde_json::Value) -> BTreeMap<AgentId, AgentCredentials> {
    serde_json::from_value(lists).expect("valid credential lists")
}

fn picks_secret(constraints: ConstraintCatalog) -> ConstraintCatalog {
    constraints.with_agent_credentials(credentials(json!({
        "provider-test": { "http-probe": { "pick": [secret_drn()] } }
    })))
}

fn engine<'a>(
    policies: &str,
    principals: impl IntoIterator<Item = &'a str>,
    capabilities: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> PolicyEngine {
    let world = PolicyWorld::new(
        principals.into_iter().map(principal),
        capabilities.into_iter().map(|(capability, provider)| {
            (
                capability
                    .parse::<CapabilityId>()
                    .expect("valid capability fixture"),
                provider
                    .parse::<ProviderId>()
                    .expect("valid provider fixture"),
            )
        }),
    )
    .expect("distinct fixtures build a world");
    PolicyEngine::new(policies, &world).expect("fixture policy validates")
}

fn probe_engine<'a>(policies: &str, principals: impl IntoIterator<Item = &'a str>) -> PolicyEngine {
    engine(
        policies,
        principals,
        [
            ("cli-probe.upper", "cli-probe"),
            ("cli-probe.count", "cli-probe"),
            ("cli-probe.reverse", "cli-probe"),
        ],
    )
}

fn http_probe_engine(policies: &str) -> PolicyEngine {
    engine(policies, ["caller"], [("http-probe.fetch", "http-probe")])
}

fn secret_drn() -> SecretDrn {
    "drn:secret:http-probe/token"
        .parse()
        .expect("canonical secret fixture")
}

fn http_probe_secret_engine(policies: &str) -> PolicyEngine {
    let world = PolicyWorld::new(
        [principal("caller")],
        [(
            "http-probe.fetch".parse().expect("capability"),
            "http-probe".parse().expect("provider"),
        )],
    )
    .expect("world")
    .with_secrets([secret_drn()]);
    PolicyEngine::new(policies, &world).expect("secret policy validates")
}

#[derive(Debug)]
pub(super) struct StaticSecretResolver(pub(super) &'static [u8]);

#[async_trait]
impl SecretResolver for StaticSecretResolver {
    async fn resolve(&self, _secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        Ok(SecretMaterial::new(self.0.to_vec()))
    }
}

#[derive(Debug)]
struct FailingSecretResolver(LoginFailure);

#[async_trait]
impl SecretResolver for FailingSecretResolver {
    async fn resolve(&self, _secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        Err(SecretResolutionError {
            category: "fixture",
            failure: self.0,
        })
    }
}

pub(super) fn provider_policy(
    name: &str,
    agent_name: &str,
    provider: &str,
    capability: &str,
) -> String {
    format!(
        r#"@id("{name}-{capability}-via-{agent_name}")
           permit(principal == Dekopon::Principal::"{name}",
                  action == Dekopon::Action::"{capability}",
                  resource == Dekopon::Provider::"{provider}")
           when {{ context.via == "{GATEWAY}" && context.agent == "{agent_name}" }};
{}"#,
        agent_prompt_policy(name, agent_name, GATEWAY)
    )
}

fn http_policy(name: &str, agent_name: &str, capability: &str) -> String {
    provider_policy(name, agent_name, "http-probe", capability)
}

pub(super) fn loopback_constraints(authority: &str) -> ExecutionConstraints {
    ExecutionConstraints {
        asset: None,
        timeout_ms: 5_000,
        http: Some(HttpConstraints {
            allowed_hosts: vec![authority.to_owned()],
            propagate_trace: false,
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 1,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            request_templates: Vec::new(),
            signed_download: None,
        }),
        storage: None,
        secret_use: None,
    }
}

fn probe_policy(name: &str, agent_name: &str, capability: &str) -> String {
    provider_policy(name, agent_name, "cli-probe", capability)
}

fn agent_prompt_policy(name: &str, agent_name: &str, via: &str) -> String {
    format!(
        r#"@id("{name}-prompts-{agent_name}")
           permit(principal == Dekopon::Principal::"{name}",
                  action == Dekopon::Action::"agent.prompt",
                  resource == Dekopon::Agent::"{agent_name}")
           when {{ context.via == "{via}" }};"#
    )
}

fn attested_policy(name: &str, agent_name: &str, via: &str, capability: &str) -> String {
    format!(
        r#"@id("{name}-{capability}-attested-via-{agent_name}")
           permit(principal == Dekopon::Principal::"{name}",
                  action == Dekopon::Action::"{capability}",
                  resource == Dekopon::Provider::"cli-probe")
           when {{ context.via == "{via}"
                && context.agent == "{agent_name}" }};"#
    )
}

fn attestor_grant<'a>(namespaces: impl IntoIterator<Item = &'a str>) -> AttestorGrant {
    AttestorGrant {
        namespaces: Some(
            namespaces
                .into_iter()
                .map(|scope| scope.parse().expect("valid scope"))
                .collect(),
        ),
    }
}

fn attestation(subject: &Subject, agent_name: &str, invocation: &str) -> Attestation {
    Attestation::for_subject(
        dekopon_core::AttestedSubject::one(subject.clone()).expect("one-form subject"),
        agent(agent_name),
    )
    .bound_to(
        invocation
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
    )
}

fn directory<'a>(entries: impl IntoIterator<Item = (&'a str, &'a str)>) -> IdentityDirectory {
    IdentityDirectory::new(
        entries
            .into_iter()
            .map(|(canonical, name)| (subject(canonical), principal(name))),
    )
    .expect("distinct subject fixtures build a directory")
}

async fn probe_registry(limits: BrokerHostLimits) -> BrokerProviderRegistry {
    dekopon_broker_host::enable_test_component_memoization();
    BrokerProviderRegistry::load([provider_fixture("cli-probe-provider.wasm")], limits)
        .await
        .expect("cli-probe provider fixture loads")
}

struct TestBroker {
    broker: PrincipalId,
    registry: BrokerProviderRegistry,
    policy: PolicyEngine,
    constraints: ConstraintCatalog,
    identities: IdentityDirectory,
}

impl TestBroker {
    fn new(
        broker: &str,
        registry: BrokerProviderRegistry,
        policy: PolicyEngine,
        constraints: ConstraintCatalog,
    ) -> Self {
        Self {
            broker: principal(broker),
            registry,
            policy,
            constraints,
            identities: callers(["caller"]),
        }
    }

    async fn cli_probe_upper<'a>(
        broker: &str,
        principals: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        Self::new(
            broker,
            probe_registry(BrokerHostLimits::default()).await,
            probe_engine(
                &probe_policy("caller", "provider-test", "cli-probe.upper"),
                principals,
            ),
            catalog([(
                "cli-probe.upper",
                set("cli-probe", ExecutionConstraints::default()),
            )]),
        )
    }

    fn with_identities(mut self, identities: IdentityDirectory) -> Self {
        self.identities = identities;
        self
    }

    fn build(self) -> Result<Broker, BrokerBuildError> {
        Broker::new(
            self.registry,
            self.broker,
            self.policy,
            self.constraints,
            self.identities,
            BrokerLimits::default(),
        )
    }

    fn start(self, leniency: Leniency) -> Result<(Broker, Vec<StartupWarning>), BrokerBuildError> {
        Broker::start(
            self.registry,
            self.broker,
            self.policy,
            self.constraints,
            self.identities,
            BrokerLimits::default(),
            leniency,
        )
    }
}

async fn attested_broker(broker: &str, identities: IdentityDirectory) -> Broker {
    TestBroker::new(
        broker,
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &format!(
                "{}\n{}\n{}\n{}\n{}",
                attested_policy("cpetersen", "some-agent", "gateway", "cli-probe.upper"),
                agent_prompt_policy("cpetersen", "some-agent", "gateway"),
                agent_prompt_policy("oncall", "some-agent", "gateway"),
                attested_policy(
                    "cpetersen",
                    "some-agent",
                    "dekopon-console",
                    "cli-probe.upper"
                )
                .replace("attested-via", "console-attested-via"),
                agent_prompt_policy("cpetersen", "some-agent", "dekopon-console")
                    .replace("-prompts-", "-console-prompts-"),
            ),
            ["cpetersen", "oncall", "gateway", "dekopon-console"],
        ),
        catalog([(
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        )]),
    )
    .with_identities(identities)
    .build()
    .expect("attested policy is coherent")
}

#[tokio::test(flavor = "multi_thread")]
async fn policy_authorizes_and_audits_no_payloads() {
    let (capture, _guard) = audit_capture();
    let broker = TestBroker::cli_probe_upper("broker-no-payloads", ["caller"])
        .await
        .build()
        .expect("the policy matches loaded provider metadata");

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-once",
            "cli-probe.upper",
            json!({"text": "top-secret-payload"}),
        ),
    )
    .await
    .expect("authorized invocation is accounted");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );

    let records = audit_records(&capture, ("invocation.id", "invoke-once"));
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].field("audit.event"), Some("broker.decision"));
    assert_eq!(records[0].field("decision.allowed"), Some("true"));
    assert_eq!(records[1].field("audit.event"), Some("broker.execution"));
    let serialized = format!("{records:?}");
    assert!(!serialized.contains("top-secret-payload"));
    assert!(!serialized.contains("TOP-SECRET-PAYLOAD"));
}

#[tokio::test(flavor = "multi_thread")]
async fn unmatched_identity_is_denied_before_provider_execution() {
    let registry = probe_registry(BrokerHostLimits::default()).await;
    let (capture, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-unmatched-identity",
        registry,
        probe_engine(
            &format!(
                "{}\n{}",
                probe_policy("allowed-caller", "provider-test", "cli-probe.upper"),
                agent_prompt_policy("other-caller", "provider-test", GATEWAY),
            ),
            ["allowed-caller", "other-caller"],
        ),
        catalog([(
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        )]),
    )
    .with_identities(callers(["allowed-caller", "other-caller"]))
    .build()
    .expect("policy is coherent");

    let allowed = broker.capabilities(&session("allowed-caller", "provider-test"));
    assert_eq!(allowed.len(), 1);
    assert_eq!(allowed[0].provider.as_str(), "cli-probe");
    assert_eq!(allowed[0].capability.id.as_str(), "cli-probe.upper");
    assert!(
        broker
            .capabilities(&session("other-caller", "provider-test"))
            .is_empty()
    );

    let result = invoke_as(
        &broker,
        "other-caller",
        "provider-test",
        request(
            "invoke-denied",
            "cli-probe.upper",
            json!({"text": "secret"}),
        ),
    )
    .await
    .expect("policy denial is audited");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );
    assert_eq!(result.result.error.as_deref(), Some("policy-denied"));
    let records = audit_records(&capture, ("invocation.id", "invoke-denied"));
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].field("audit.event"), Some("broker.decision"));
    assert_eq!(records[0].field("decision.allowed"), Some("false"));
}

#[tokio::test(flavor = "multi_thread")]
async fn policy_metadata_and_host_ceilings_are_checked_at_startup() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = probe_registry(BrokerHostLimits::default()).await;
    let error = TestBroker::new(
        "broker-startup-ceilings",
        registry,
        probe_engine("", ["caller"]),
        catalog([(
            "cli-probe.upper",
            set("different-provider", ExecutionConstraints::default()),
        )]),
    )
    .build()
    .expect_err("trusted provider mismatch must fail broker construction");
    assert!(matches!(error, BrokerBuildError::ProviderMismatch { .. }));

    let registry = probe_registry(BrokerHostLimits {
        max_timeout: Duration::from_millis(100),
        ..BrokerHostLimits::default()
    })
    .await;
    let error = TestBroker::new(
        "broker-startup-ceilings",
        registry,
        probe_engine("", ["caller"]),
        catalog([(
            "cli-probe.upper",
            set(
                "cli-probe",
                ExecutionConstraints {
                    timeout_ms: 101,
                    ..ExecutionConstraints::default()
                },
            ),
        )]),
    )
    .build()
    .expect_err("constraints cannot exceed the independent host timeout");
    assert!(matches!(error, BrokerBuildError::HostConstraint { .. }));

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("checked HTTP provider loads");
    let error = TestBroker::new(
        "broker-startup-ceilings",
        registry,
        engine(
            "",
            ["caller"],
            [
                ("http-probe.fetch", "http-probe"),
                ("http-probe.conditional-write", "http-probe"),
            ],
        ),
        catalog([(
            "http-probe.conditional-write",
            set("http-probe", ExecutionConstraints::default()),
        )]),
    )
    .build()
    .expect_err("external-write metadata cannot be downgraded to read-only");
    assert!(matches!(
        error,
        BrokerBuildError::CapabilityMetadataMismatch {
            field: "effect",
            ..
        }
    ));
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one server proves every denied shape sends zero bytes while one admitted shape sends exactly once"
)]
async fn broker_request_policy_narrows_untemplated_post_and_admits_json_reply() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_test_support::CaptureLayer;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider loads");
    let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}");
    let authority = server.authority().to_owned();
    let mut constraints = loopback_constraints(&authority);
    constraints
        .http
        .as_mut()
        .expect("HTTP grant")
        .allowed_methods = vec!["POST".to_owned(), "GET".to_owned()];
    constraints
        .http
        .as_mut()
        .expect("HTTP grant")
        .allowed_hosts
        .push(format!(
            "localhost:{}",
            authority.split(':').next_back().expect("port")
        ));
    let policies = format!(
        "{}\n{}\n{}\n{}",
        http_policy("caller", "provider-test", "http-probe.fetch"),
        r#"@id("reply-only")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            unless { context.request.method == "POST"
                && context.request.url.host == "127.0.0.1"
                && context.request.url.path == "/reply"
                && !(context.request.url has query)
                && context.request has body
                && context.request.body.channel == "C0123"
                && context.request.body has thread_ts };"#,
        r#"@id("no-broadcast")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            unless { context.request.method == "POST"
                && context.request.url.host == "127.0.0.1"
                && context.request.url.path == "/reply"
                && !(context.request.url has query)
                && context.request.body.channel == "C0123"
                && context.request.body has thread_ts
                && !(context.request.body has reply_broadcast) };"#,
        r#"@id("thread-required")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            unless { context.request.method == "POST"
                && context.request.url.host == "127.0.0.1"
                && context.request.url.path == "/reply"
                && !(context.request.url has query)
                && context.request.body.thread_ts == "1" };"#
    );
    let broker = TestBroker::new(
        "broker-untemplated-post",
        registry,
        http_probe_engine(&policies),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("request forbid loads");
    let capture = CaptureLayer::new();
    for (id, uri, method, content_type, body) in [
        (
            "top-level",
            format!("http://{authority}/reply"),
            "POST",
            "application/json",
            r#"{"channel":"C0123"}"#,
        ),
        (
            "wrong-channel",
            format!("http://{authority}/reply"),
            "POST",
            "application/json",
            r#"{"channel":"OTHER","thread_ts":"1"}"#,
        ),
        (
            "dm",
            format!("http://{authority}/reply"),
            "POST",
            "application/json",
            r#"{"channel":"D0123","thread_ts":"1"}"#,
        ),
        (
            "query",
            format!("http://{authority}/reply?channel=SENTINEL-QUERY"),
            "POST",
            "application/json",
            r#"{"channel":"C0123","thread_ts":"1"}"#,
        ),
        (
            "form",
            format!("http://{authority}/reply"),
            "POST",
            "application/x-www-form-urlencoded",
            "channel=SENTINEL-FORM&thread_ts=1",
        ),
        (
            "multipart",
            format!("http://{authority}/reply"),
            "POST",
            "multipart/form-data; boundary=test",
            "SENTINEL-MULTIPART",
        ),
        (
            "wrong-host",
            format!(
                "http://localhost:{}/reply",
                authority.split(':').next_back().expect("port")
            ),
            "POST",
            "application/json",
            r#"{"channel":"C0123","thread_ts":"1"}"#,
        ),
    ] {
        let record_start = capture.records().len();
        let outcome = invoke_as(&broker, "caller", "provider-test", request(id, "http-probe.fetch", json!({
            "uri": uri, "method": method,
            "headers": [{"name": "content-type", "value": content_type}, {"name": "x-sentinel", "value": "SENTINEL-HEADER"}],
            "body": body
        }))).with_subscriber(tracing_subscriber::registry().with(capture.clone())).await.expect("denial accounted");
        assert_eq!(
            outcome.result.outcome,
            dekopon_capability::InvocationOutcome::Denied,
            "{id}"
        );
        let reason = match id {
            "top-level" | "form" | "multipart" => {
                "POST /reply: HTTP request policy evaluation failed"
            }
            _ => "a rule here refuses POST /reply",
        };
        assert_eq!(
            outcome.result.detail.unwrap().message,
            format!("{reason}\ndenied: HTTP request denied by policy"),
            "{id}"
        );
        let events = capture.events_where(
            "dekopon_broker::audit",
            &[("decision.point", "http.request"), ("invocation.id", id)],
        );
        assert_eq!(events.len(), 1, "{id} must reach Cedar once");
        assert_eq!(events[0].field("decision.allowed"), Some("false"));
        let records = capture.records();
        let request_spans = records[record_start..]
            .iter()
            .filter(|record| {
                matches!(
                    record,
                    dekopon_test_support::Record::Span {
                        name: "http.request",
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        assert!(
            request_spans
                .iter()
                .any(|span| span.field("error.code") == Some("Denied")),
            "{id}: policy denial must mark this invocation's HTTP span"
        );
        assert!(
            request_spans
                .iter()
                .any(|span| span.field("error.message") == Some("HTTP request denied by policy")),
            "{id}: this invocation's HTTP span must carry the static error"
        );
        if id == "wrong-channel" || id == "dm" || id == "wrong-host" || id == "query" {
            assert_eq!(
                events[0].field("policy.ids"),
                Some(if id == "wrong-channel" || id == "dm" {
                    "no-broadcast,reply-only"
                } else {
                    "no-broadcast,reply-only,thread-required"
                }),
                "{id}"
            );
        }
        if id == "top-level" {
            assert_eq!(
                events[0].field("policy.ids"),
                Some("no-broadcast,reply-only")
            );
            assert_eq!(events[0].field("policy.error_ids"), Some("thread-required"));
            assert_eq!(events[0].field("policy.errors_present"), Some("true"));
        }
        if id == "form" || id == "multipart" {
            assert_eq!(
                events[0].field("policy.error_ids"),
                Some("no-broadcast,reply-only,thread-required"),
                "{id}"
            );
            let opaque = capture.events_where(
                "dekopon_broker::audit",
                &[
                    ("audit.event", "policy.request.body_opaque"),
                    ("invocation.id", id),
                ],
            );
            assert_eq!(opaque.len(), 1, "{id}");
            assert_eq!(
                opaque[0].field("request.body.reason"),
                Some("media-type"),
                "{id}"
            );
            assert_eq!(
                events[0].field("policy.errors_present"),
                Some("true"),
                "{id}"
            );
        }
        for sentinel in [
            "SENTINEL-QUERY",
            "SENTINEL-HEADER",
            "SENTINEL-FORM",
            "SENTINEL-MULTIPART",
            "OTHER",
            "D0123",
            "attribute",
            "error while evaluating",
        ] {
            assert!(
                !format!("{:?}", events[0]).contains(sentinel),
                "decision leaked {sentinel}"
            );
        }
    }
    let wrong_method = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "wrong-method",
            "http-probe.fetch",
            json!({
                "uri": format!("http://{authority}/reply"), "method": "GET",
                "headers": [{"name":"content-type", "value":"application/json; charset=utf-8"}],
                "body": "{\"channel\":\"C0123\",\"thread_ts\":\"1\"}"
            }),
        ),
    )
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await
    .expect("grant-admitted method reaches Cedar");
    assert_ne!(
        wrong_method.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let wrong_method_decisions = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("decision.point", "http.request"),
            ("invocation.id", "wrong-method"),
        ],
    );
    assert_eq!(wrong_method_decisions.len(), 1);
    assert_eq!(
        wrong_method_decisions[0].field("decision.allowed"),
        Some("false")
    );
    assert_eq!(
        wrong_method_decisions[0].field("policy.ids"),
        Some("no-broadcast,reply-only,thread-required")
    );
    assert_eq!(
        wrong_method_decisions[0].field("policy.errors_present"),
        Some("false")
    );
    assert_eq!(wrong_method_decisions[0].field("policy.error_ids"), None);
    let allowed = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "thread-reply",
            "http-probe.fetch",
            json!({"uri": format!("http://{authority}/reply"), "method": "POST",
               "headers": [{"name":"content-type", "value":"application/json; charset=utf-8"}],
               "body": "{\"channel\":\"C0123\",\"thread_ts\":\"1\"}"}),
        ),
    )
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await
    .expect("admitted request accounted");
    assert_eq!(
        allowed.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded,
        "{allowed:?}"
    );
    let requests = std::iter::once(server.request())
        .chain(server.recorded())
        .collect::<Vec<_>>();
    assert_eq!(
        requests.len(),
        1,
        "the real component sends exactly one HTTP request"
    );
    let wire = std::str::from_utf8(&requests[0]).expect("fixture request is UTF-8");
    assert_eq!(wire.lines().next(), Some("POST /reply HTTP/1.1"));
    let sent_host = wire
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("host"))
                .map(|(_, value)| value.trim())
        })
        .expect("outbound Host header");
    assert_eq!(
        format!("http://{sent_host}/reply"),
        format!("http://{authority}/reply")
    );
    assert!(
        wire.lines()
            .all(|line| !line.to_ascii_lowercase().starts_with("authorization:")),
        "guest sent no credential"
    );
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mail_request_span_names_its_reader_and_size_and_never_its_text() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_test_support::CaptureLayer;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider loads");
    let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
    let uri = format!("http://{}/jmap", server.authority());
    let mut constraints = loopback_constraints(server.authority());
    constraints
        .http
        .as_mut()
        .expect("HTTP grant")
        .allowed_methods = vec!["POST".to_owned()];
    let policies = format!(
        "{}\n{}",
        http_policy("caller", "provider-test", "http-probe.fetch"),
        r#"@id("mail-pair")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            when { context.request has mail }
            unless { context.request.mail.to == "reviewer@bob.example.test" };"#
    );
    let broker = TestBroker::new(
        "broker-mail-span",
        registry,
        http_probe_engine(&policies),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("mail fence loads");
    let mail = |to: &str, extra: serde_json::Value| {
        let mut draft = json!({
            "mailboxIds": {"d": true}, "keywords": {"$seen": true},
            "from": [{"email": "planner@alice.example.test"}], "to": [{"email": to}],
            "subject": "SENTINEL-SUBJECT",
            "textBody": [{"partId": "text", "type": "text/plain"}],
            "bodyValues": {"text": {"value": "SENTINEL-TEXT"}},
        });
        draft
            .as_object_mut()
            .expect("draft")
            .extend(extra.as_object().expect("extra fields").clone());
        json!({"using": [], "methodCalls": [
            ["Email/set", {"accountId": "a", "create": {"draft": draft}}, "0"],
            ["EmailSubmission/set", {"accountId": "a", "create": {"send": {
                "emailId": "#draft", "identityId": "i",
                "envelope": {"mailFrom": {"email": "planner@alice.example.test"},
                             "rcptTo": [{"email": to}]},
            }}}, "1"],
        ]})
        .to_string()
    };
    let named = "reviewer@bob.example.test";
    let other = "reviewer@carol.example.test";
    let bytes = "SENTINEL-TEXT".len().to_string();
    for (id, body, to, size, sent) in [
        (
            "other",
            mail(other, json!({})),
            other,
            Some(bytes.as_str()),
            false,
        ),
        (
            "blind-copy",
            mail(named, json!({"header:Bcc:asAddresses": [{"email": other}]})),
            "opaque",
            None,
            false,
        ),
        (
            "named",
            mail(named, json!({})),
            named,
            Some(bytes.as_str()),
            true,
        ),
    ] {
        let capture = CaptureLayer::new();
        let outcome = invoke_as(
            &broker,
            "caller",
            "provider-test",
            request(
                id,
                "http-probe.fetch",
                json!({
                    "uri": uri, "method": "POST",
                    "headers": [{"name": "content-type", "value": "application/json"}],
                    "body": body
                }),
            ),
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await
        .expect("request accounted");
        assert_eq!(
            outcome.result.outcome == dekopon_capability::InvocationOutcome::Succeeded,
            sent,
            "{id}: {outcome:?}"
        );
        let records = capture.records();
        let spans = records
            .iter()
            .filter(|record| {
                matches!(
                    record,
                    dekopon_test_support::Record::Span {
                        name: "http.request",
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        let field = |name| spans.iter().find_map(|span| span.field(name));
        assert_eq!(field("agent.message.route"), Some("mail"), "{id}");
        assert_eq!(field("agent.message.to"), Some(to), "{id}");
        assert_eq!(field("agent.message.bytes"), size, "{id}");
        let opaque = capture.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "policy.request.mail_opaque")],
        );
        assert_eq!(
            opaque
                .iter()
                .map(|event| event.field("request.mail.reason"))
                .collect::<Vec<_>>(),
            if to == "opaque" {
                vec![Some("not-one-plain-mail")]
            } else {
                Vec::new()
            },
            "{id}"
        );
        assert!(!format!("{spans:?}{opaque:?}").contains("SENTINEL"), "{id}");
    }
    let requests = std::iter::once(server.request())
        .chain(server.recorded())
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 1);
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one server proves the three admitted bodies send exactly once and the four denied ones send nothing"
)]
async fn request_body_fences_read_decide_and_canvas_bodies_and_deny_an_opaque_one_before_egress() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_test_support::CaptureLayer;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    const DECIDE: &str = r#"{"model":"typesafe/jev-1.13","questions":{"decision":{"type":"choice","instructions":"Choose the best matching label for the supplied evidence.","criteria":{"original":"original","summary":"summary"}}},"state":{"records":[{"ageMs":17,"bytes":512,"exitStatus":null,"outcome":"none","pinned":false,"tool":"none"}]}}"#;
    const CHAT: &str = r#"{"model":"typesafe/jev-1.13","messages":[{"role":"user","content":"SENTINEL-PROMPT"}],"temperature":0.7,"logprobs":true,"top_logprobs":5,"response_format":{"type":"json_object"}}"#;
    const CANVAS: &str = r#"{"canvas_id":"F0C907QUHU7","changes":[{"operation":"replace","section_id":"temp:C:abc","document_content":{"type":"markdown","markdown":"SENTINEL-MARKDOWN"}}]}"#;
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider loads");
    let server = LoopbackServer::serving(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
        3,
    );
    let authority = server.authority().to_owned();
    let mut constraints = loopback_constraints(&authority);
    constraints
        .http
        .as_mut()
        .expect("HTTP grant")
        .allowed_methods = vec!["POST".to_owned()];
    let policies = format!(
        "{}\n{}",
        http_policy("caller", "provider-test", "http-probe.fetch"),
        r#"@id("decide-model-pin")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            when { context.request.url.path == "/api/alpha/decisions" }
            unless { context.request has body
                && context.request.body has model
                && context.request.body.model == "typesafe/jev-1.13" };
           @id("canvas-pin")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            when { context.request.url.path == "/api/canvases.edit" }
            unless { context.request has body
                && context.request.body has canvas_id
                && context.request.body.canvas_id == "F0C907QUHU7" };
           @id("path-block")
            forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
            when { context has request }
            when { context.request.url.path == "/api/blocked" };"#
    );
    let broker = TestBroker::new(
        "broker-request-body-fences",
        registry,
        http_probe_engine(&policies),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("body fences load");
    let capture = CaptureLayer::new();
    for (id, path, body, admitted) in [
        (
            "decide-jev",
            "/api/alpha/decisions",
            DECIDE.to_owned(),
            true,
        ),
        (
            "decide-luna",
            "/api/alpha/decisions",
            DECIDE.replace("typesafe/jev-1.13", "openai/gpt-6-luna-decisions"),
            false,
        ),
        ("chat-jev", "/api/alpha/decisions", CHAT.to_owned(), true),
        (
            "blocked-opaque",
            "/api/blocked",
            CHAT.replace("0.7", "0.12345"),
            false,
        ),
        (
            "chat-opaque",
            "/api/alpha/decisions",
            CHAT.replace("0.7", "0.12345"),
            false,
        ),
        (
            "canvas-pinned",
            "/api/canvases.edit",
            CANVAS.to_owned(),
            true,
        ),
        (
            "canvas-other",
            "/api/canvases.edit",
            CANVAS.replace("F0C907QUHU7", "F0OTHER"),
            false,
        ),
    ] {
        let outcome = invoke_as(
            &broker,
            "caller",
            "provider-test",
            request(
                id,
                "http-probe.fetch",
                json!({
                    "uri": format!("http://{authority}{path}"), "method": "POST",
                    "headers": [{"name": "content-type", "value": "application/json"}],
                    "body": body
                }),
            ),
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await
        .expect("invocation accounted");
        assert_eq!(
            outcome.result.outcome == dekopon_capability::InvocationOutcome::Succeeded,
            admitted,
            "{id}: {outcome:?}"
        );
        let decisions = capture.events_where(
            "dekopon_broker::audit",
            &[("decision.point", "http.request"), ("invocation.id", id)],
        );
        assert_eq!(decisions.len(), 1, "{id} reaches Cedar once");
        let decision = &decisions[0];
        let opaque = capture.events_where(
            "dekopon_broker::audit",
            &[
                ("audit.event", "policy.request.body_opaque"),
                ("invocation.id", id),
            ],
        );
        match id {
            "decide-luna" | "canvas-other" => {
                assert_eq!(decision.field("decision.allowed"), Some("false"), "{id}");
                assert_eq!(
                    decision.field("policy.errors_present"),
                    Some("false"),
                    "{id}"
                );
                assert_eq!(
                    decision.field("policy.ids"),
                    Some(if id == "decide-luna" {
                        "decide-model-pin"
                    } else {
                        "canvas-pin"
                    })
                );
                assert!(opaque.is_empty(), "{id}");
            }
            "blocked-opaque" => {
                assert_eq!(decision.field("decision.allowed"), Some("false"));
                assert_eq!(decision.field("policy.errors_present"), Some("false"));
                assert_eq!(decision.field("policy.ids"), Some("path-block"));
                assert!(opaque.is_empty());
            }
            "chat-opaque" => {
                assert_eq!(decision.field("decision.allowed"), Some("false"));
                assert_eq!(decision.field("decision.reason"), Some("policy-error"));
                assert_eq!(decision.field("policy.error_ids"), Some("decide-model-pin"));
                assert_eq!(opaque.len(), 1);
                assert_eq!(
                    opaque[0].field("request.body.reason"),
                    Some("unrepresentable")
                );
                assert_eq!(
                    opaque[0].field("decision.id"),
                    decision.field("decision.id")
                );
            }
            _ => {
                assert_eq!(decision.field("decision.allowed"), Some("true"), "{id}");
                assert!(opaque.is_empty(), "{id}");
            }
        }
    }
    let audit = capture.events_where("dekopon_broker::audit", &[]);
    for sentinel in [
        "SENTINEL-PROMPT",
        "SENTINEL-MARKDOWN",
        "0.12345",
        "typesafe/jev",
        "gpt-6-luna",
        "F0OTHER",
        "F0C907QUHU7",
    ] {
        assert!(
            audit
                .iter()
                .all(|record| !format!("{record:?}").contains(sentinel)),
            "audit leaked {sentinel}"
        );
    }
    let sent = server
        .recorded()
        .into_iter()
        .map(|bytes| String::from_utf8(bytes).expect("fixture request is UTF-8"))
        .collect::<Vec<_>>();
    let lines = sent
        .iter()
        .map(|wire| wire.lines().next().unwrap_or_default())
        .collect::<Vec<_>>();
    assert_eq!(
        lines,
        [
            "POST /api/alpha/decisions HTTP/1.1",
            "POST /api/alpha/decisions HTTP/1.1",
            "POST /api/canvases.edit HTTP/1.1",
        ],
        "only the three admitted requests left the broker"
    );
    assert!(sent[0].ends_with(DECIDE) && sent[1].ends_with(CHAT) && sent[2].ends_with(CANVAS));
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_response_over_max_response_bytes_tells_the_model_byte_limit() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let body = "x".repeat(512);
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let server = LoopbackServer::once(response.as_bytes());
    let authority = server.authority().to_owned();
    let mut constraints = loopback_constraints(&authority);
    constraints
        .http
        .as_mut()
        .expect("HTTP grant")
        .max_response_bytes = 128;
    let broker = TestBroker::new(
        "broker-response-byte-limit",
        registry,
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("HTTP constraints match the provider and host ceilings");
    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-oversized-response",
            "http-probe.fetch",
            json!({"uri": format!("http://{authority}/large")}),
        ),
    )
    .await
    .expect("the host refusal is returned as an invocation result");
    assert_eq!(result.result.error.as_deref(), Some("byte-limit"));
    assert_eq!(
        result
            .result
            .detail
            .as_ref()
            .map(|detail| detail.code.as_str()),
        Some("maxResponseBytes")
    );
    let wire = server.request_text();
    let mut lines = wire.lines();
    assert_eq!(lines.next(), Some("GET /large HTTP/1.1"));
    assert!(lines.any(|line| line.eq_ignore_ascii_case(&format!("host: {authority}"))));
    assert!(!wire.to_ascii_lowercase().contains("authorization:"));
    assert!(server.recorded().is_empty());
    server.join();
}

const MIB: usize = 1024 * 1024;

async fn broker_with_total_memory(bytes: usize, authority: &str) -> Broker {
    dekopon_broker_host::enable_test_component_memoization();
    let limits = BrokerHostLimits {
        max_memory_bytes: bytes,
        max_http_response_bytes: 16 * MIB as u64,
        ..BrokerHostLimits::default()
    };
    let options = dekopon_broker_host::BrokerHostOptions {
        max_total_memory_bytes: Some(bytes),
        ..Default::default()
    };
    let registry = BrokerProviderRegistry::load_with_options(
        [provider_fixture("http-probe-provider.wasm")],
        limits,
        None,
        &options,
    )
    .await
    .expect("HTTP provider fixture loads");
    let mut constraints = loopback_constraints(authority);
    constraints.timeout_ms = 30_000;
    let http = constraints.http.as_mut().expect("HTTP grant");
    http.allowed_methods.push("POST".to_owned());
    http.max_requests = 2;
    http.max_response_bytes = 16 * MIB as u64;
    TestBroker::new(
        "broker-memory-budget",
        registry,
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("HTTP constraints match the provider and host ceilings")
}

async fn accept_request(listener: &tokio::net::TcpListener) -> (tokio::net::TcpStream, Vec<u8>) {
    use tokio::io::AsyncReadExt as _;

    tokio::time::timeout(Duration::from_secs(30), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"note-body") {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
        }
        (stream, request)
    })
    .await
    .expect("the call sends its request")
}

fn note(id: &str, method: &str, authority: &str) -> InvocationRequest {
    request(
        id,
        "http-probe.fetch",
        json!({
            "uri": format!("http://{authority}/private-path?token=query-secret"),
            "method": method,
            "body": "note-body"
        }),
    )
}

fn ran_out_of_memory(result: &AssetInvocationResult) -> &str {
    assert_eq!(result.result.error.as_deref(), Some("host-memory-budget"));
    let detail = result.result.detail.as_ref().expect("what ran out");
    assert_eq!(detail.code, "host-memory-budget");
    &detail.message
}

#[tokio::test(flavor = "multi_thread")]
async fn a_response_over_the_memory_budget_names_only_a_write_that_was_answered() {
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let broker = broker_with_total_memory(8 * MIB, &authority).await;
    for (method, expected) in [
        (
            "POST",
            format!(
                "The broker ran out of memory for this call. The POST to {authority} was sent and \
                 answered, so it may have gone through. Check before trying again."
            ),
        ),
        (
            "GET",
            "The broker ran out of memory for this call.".to_owned(),
        ),
    ] {
        let serve = async {
            let (mut stream, request) = accept_request(&listener).await;
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", 12 * MIB);
            stream.write_all(head.as_bytes()).await.unwrap();
            // A refused call hangs up before the whole body is sent.
            stream.write_all(&vec![b'x'; 12 * MIB]).await.ok();
            request
        };
        let (result, sent) = tokio::join!(
            invoke_as(
                &broker,
                "caller",
                "provider-test",
                note(
                    &format!("invoke-{}", method.to_lowercase()),
                    method,
                    &authority,
                ),
            ),
            serve
        );
        assert!(sent.starts_with(format!("{method} /private-path").as_bytes()));
        assert_eq!(ran_out_of_memory(&result.unwrap()), expected);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the {method} is sent once"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_with_no_memory_to_start_says_it_sent_no_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let broker = broker_with_total_memory(3 * MIB, &authority).await;
    let call = |id| {
        invoke_as(
            &broker,
            "caller",
            "provider-test",
            note(id, "POST", &authority),
        )
    };
    // Each running component holds over 1 MiB, so a third doesn't fit beside two waiting ones.
    let third = async {
        let held = [
            accept_request(&listener).await,
            accept_request(&listener).await,
        ];
        let refused = call("invoke-refused").await.unwrap();
        drop(held);
        refused
    };
    let (_, _, refused) = tokio::join!(call("invoke-first"), call("invoke-second"), third);
    assert_eq!(
        ran_out_of_memory(&refused),
        "The broker ran out of memory for this call. This command sent no request itself."
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "the refused call reaches no server"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn request_exhaustion_explains_the_grant_only_to_the_caller() {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
    let mut constraints = loopback_constraints(server.authority());
    constraints
        .http
        .as_mut()
        .unwrap()
        .allowed_methods
        .push("POST".into());
    let capability = "http-probe.conditional-write";
    let log = tempfile::NamedTempFile::new().unwrap();
    let (_audit, _guard) = capture_http_console(&log);
    let broker = TestBroker::new(
        "broker-request-limit",
        registry,
        engine(
            &http_policy("caller", "provider-test", capability),
            ["caller"],
            [(capability, "http-probe")],
        ),
        catalog([(
            capability,
            set_with_metadata(
                "http-probe",
                EffectKind::ExternalWrite,
                RiskLevel::High,
                constraints,
            ),
        )]),
    )
    .build()
    .expect("one request is allowed");
    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-request-limit",
            capability,
            json!({"uri": format!("http://{}/resource", server.authority())}),
        ),
    )
    .await
    .unwrap()
    .result;
    assert_eq!(
        result.outcome,
        dekopon_capability::InvocationOutcome::Failed
    );
    assert_eq!(
        result.error.as_deref(),
        Some(
            "the grant allows 1 HTTP request in one call and this needed more. A smaller request may fit. If it doesn't, an operator has to raise the limit."
        )
    );
    assert_eq!(result.detail, None);
    assert_eq!(result.exit_status, None);
    let wire = server.request_text().to_ascii_lowercase();
    assert!(wire.starts_with("get /resource http/1.1\r\n"));
    assert!(wire.contains(&format!("\r\nhost: {}\r\n", server.authority())));
    assert!(!wire.contains("authorization:"));
    server.join();

    let console = std::fs::read_to_string(log.path()).unwrap();
    let mut events = console
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| {
            event["invocation.id"] == "invoke-request-limit"
                && event["audit.event"] == "broker.execution"
        });
    let event = events.next().expect("execution reaches the console");
    assert!(events.next().is_none());
    assert_eq!(event["error"], "host-call-limit");
    assert_eq!(event.get("error.code"), None);
    assert_eq!(event.get("error.message"), None);
    assert_eq!(event["span"]["name"], "broker.execute");
    assert_eq!(event["span"]["error"], "host-call-limit");
    let execution = event["spans"]
        .as_array()
        .unwrap()
        .iter()
        .find(|span| span["name"] == "broker.execute")
        .expect("execution in the span stack");
    assert_eq!(execution["error"], "host-call-limit");
    let calls: Vec<serde_json::Value> =
        serde_json::from_str(event["http.calls"].as_str().unwrap()).unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["method"], "GET");
}

#[tokio::test(flavor = "multi_thread")]
async fn http_audit_contains_only_sanitized_call_metadata() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let constraints = ExecutionConstraints {
        asset: None,
        timeout_ms: 5_000,
        http: Some(HttpConstraints {
            propagate_trace: false,
            allowed_hosts: vec![authority.clone()],
            allowed_methods: vec!["POST".to_owned()],
            max_requests: 1,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            request_templates: Vec::new(),
            signed_download: None,
        }),
        storage: None,
        secret_use: None,
    };
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-sanitized-http-audit",
        registry,
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("the HTTP constraint set matches trusted metadata and host ceilings");

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-http",
            "http-probe.fetch",
            json!({
                "uri": format!("http://{authority}/private-path?token=query-secret"),
                "method": "POST",
                "headers": [{"name": "x-private-input", "value": "header-secret"}],
                "body": "body-secret"
            }),
        ),
    )
    .await
    .expect("authorized HTTP request succeeds");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let wire = server.request();
    assert!(wire.ends_with(b"\r\n\r\nbody-secret"));
    server.join();

    let records = audit_records(&audit, ("invocation.id", "invoke-http"));
    assert_eq!(records.len(), 3);
    assert_eq!(records[2].field("audit.event"), Some("broker.execution"));
    let calls: serde_json::Value =
        serde_json::from_str(records[2].field("http.calls").expect("http calls"))
            .expect("http calls are JSON");
    assert_eq!(calls.as_array().map(Vec::len), Some(1));
    assert_eq!(calls[0]["method"], "POST");
    assert_eq!(calls[0]["authority"], authority);
    assert_eq!(calls[0]["status"], 200);
    let serialized = format!("{records:?}");
    for secret in [
        "private-path",
        "query-secret",
        "x-private-input",
        "header-secret",
        "body-secret",
    ] {
        assert!(!serialized.contains(secret), "audit leaked {secret}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_template_pins_the_attested_conversation_and_needs_a_chat_scope() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let mut constraints = loopback_constraints(&authority);
    constraints.http.as_mut().expect("HTTP").request_templates = vec![
        serde_json::from_value(json!({
            "method": "GET",
            "path": "/api/conversations.replies",
            "query": {
                "pinned": {"channel": "conversation.id", "ts": "conversation.thread"},
                "allowed": ["limit"]
            }
        }))
        .expect("template fixture"),
    ];
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-request-template",
        registry,
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        catalog([("http-probe.fetch", set("http-probe", constraints))]),
    )
    .build()
    .expect("a templated HTTP constraint set is coherent");
    let fetch = |id: &str| {
        request(
            id,
            "http-probe.fetch",
            json!({"uri": format!("http://{authority}/api/conversations.replies?limit=5")}),
        )
    };

    let unscoped = invoke_as(&broker, "caller", "provider-test", fetch("invoke-unscoped"))
        .await
        .expect("a denial is a result");
    assert_eq!(
        unscoped.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );
    assert_eq!(
        unscoped.result.error.as_deref(),
        Some("chat-scope-required")
    );

    let request = fetch("invoke-scoped");
    let attestation = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(caller_subject("caller")).expect("one-form subject"),
        agent("provider-test"),
        dekopon_broker::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "family-slack".parse().expect("transport"),
            kind: dekopon_broker::ChatTransportKind::Slack,
            conversation: dekopon_broker::Conversation {
                kind: dekopon_broker::ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    )
    .bound_to(request.id.clone());
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().expect("test stdout pipe");
    let capture = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut bytes).expect("stdout capture");
        bytes
    });
    let scoped = broker
        .invoke(
            &service_context(GATEWAY),
            Some(&AttestorGrant { namespaces: None }),
            Some(&attestation),
            request,
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("the scoped invocation runs");
    capture.join().expect("stdout capture thread");
    assert_eq!(
        scoped.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded,
        "{:?}",
        scoped.result.error
    );
    let wire = String::from_utf8(server.request()).expect("fixture request is UTF-8");
    server.join();
    assert_eq!(
        wire.lines().next(),
        Some(
            "GET /api/conversations.replies?limit=5&channel=C0123ABC&ts=1712345678.000100 HTTP/1.1"
        )
    );
    let records = audit_records(&audit, ("authorized.by", "broker-request-template"));
    assert!(records.iter().any(
        |record| record.field("invocation.id") == Some("invoke-scoped")
            && record.field("audit.event") == Some("broker.decision")
    ));
    let records = format!("{records:?}");
    assert!(!records.contains("C0123ABC"), "{records}");
}

fn capture_http_console(
    log: &tempfile::NamedTempFile,
) -> (CaptureLayer, tracing::subscriber::DefaultGuard) {
    use dekopon_telemetry::{ConsoleFilter, ConsoleFormat};
    use tracing_subscriber::{fmt::writer::BoxMakeWriter, layer::SubscriberExt as _};

    let console = ConsoleFormat::Json.layer(
        &ConsoleFilter::Directive("info".to_owned()),
        BoxMakeWriter::new(log.reopen().unwrap()),
    );
    let audit = CaptureLayer::new();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(console)
            .with(audit.clone()),
    );
    (audit, guard)
}

fn assert_private_uri_absent(log: &str) {
    assert!(!log.contains("query-secret"));
    assert!(!log.contains("private-path"));
}

fn assert_failed_http_console(audit: &CaptureLayer, log: &tempfile::NamedTempFile) {
    assert!(
        audit
            .spans_text()
            .contains("private-path?token=query-secret")
    );
    let console = std::fs::read_to_string(log.path()).unwrap();
    let accounting = console
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|event| event["audit.event"] == "accounting.http.request")
        .expect("HTTP accounting reaches the console");
    assert_eq!(accounting["level"], "INFO");
    assert!(accounting["error.cause"].is_string());
    assert_private_uri_absent(&console);
}

#[tokio::test(flavor = "multi_thread")]
async fn external_writes_are_authorized_and_audited_even_when_the_provider_fails() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_capability::InvocationOutcome::{Failed, Succeeded};

    for (response, expected) in [
        (
            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice(),
            Succeeded,
        ),
        (b"not-http".as_slice(), Failed),
    ] {
        let registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("checked HTTP provider loads");
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let mut constraints = loopback_constraints(&authority);
        constraints
            .http
            .as_mut()
            .expect("HTTP constraints")
            .allowed_methods = vec!["DELETE".to_owned()];
        let log = tempfile::NamedTempFile::new().unwrap();
        let (audit, _guard) = capture_http_console(&log);
        let broker = TestBroker::new(
            "broker-external-writes",
            registry,
            engine(
                &provider_policy("caller", "provider-test", "http-probe", "http-probe.purge"),
                ["caller"],
                [
                    ("http-probe.fetch", "http-probe"),
                    ("http-probe.purge", "http-probe"),
                ],
            ),
            catalog([
                (
                    "http-probe.fetch",
                    set("http-probe", loopback_constraints(&authority)),
                ),
                (
                    "http-probe.purge",
                    set_with_metadata(
                        "http-probe",
                        EffectKind::ExternalWrite,
                        RiskLevel::High,
                        constraints,
                    ),
                ),
            ]),
        )
        .build()
        .expect("the external-write constraint set exactly matches trusted provider metadata");
        if expected == Succeeded {
            let available = broker.capabilities(&session("caller", "provider-test"));
            assert_eq!(available.len(), 1);
            assert_eq!(available[0].capability.effect, EffectKind::ExternalWrite);
            assert_eq!(available[0].capability.risk, RiskLevel::High);
            let read = invoke_as(
                &broker,
                "caller",
                "provider-test",
                request(
                    "invoke-http-read-with-write-rule",
                    "http-probe.fetch",
                    json!({"uri": format!("http://{authority}/private-path")}),
                ),
            )
            .await
            .expect("ungranted read is denied and audited");
            assert_eq!(
                read.result.outcome,
                dekopon_capability::InvocationOutcome::Denied
            );
            assert_eq!(read.result.error.as_deref(), Some("policy-denied"));
        }
        let result = invoke_as(
            &broker,
            "caller",
            "provider-test",
            request(
                "invoke-http-write",
                "http-probe.purge",
                json!({"uri": format!("http://{authority}/private-path?token=query-secret")}),
            ),
        )
        .await
        .expect("the authorized write is accounted");
        assert_eq!(result.result.outcome, expected);
        let wire = server.request();
        assert!(
            wire.starts_with(b"DELETE /private-path?token=query-secret HTTP/1.1\r\n"),
            "the external write must have left the host before the outcome"
        );
        assert!(wire.ends_with(b"\r\n\r\n"), "DELETE has no body");
        server.join();
        let records = audit_records(&audit, ("authorized.by", "broker-external-writes"));
        if expected == Succeeded {
            assert_eq!(records.len(), 4);
        } else {
            assert_eq!(result.result.error.as_deref(), Some("provider-failure"));
            assert_eq!(
                result.result.detail,
                Some(ProviderFailureDetail::new(
                    "provider-exit",
                    "protocol: HTTP transport failed\n"
                )),
                "a typed provider failure carries the provider's own code and message on the wire"
            );
            assert_eq!(records.len(), 3);
            let execution = &records[2];
            assert_eq!(execution.field("audit.event"), Some("broker.execution"));
            assert_eq!(
                execution.field("outcome"),
                Some(format!("{Failed:?}").as_str())
            );
            assert_eq!(execution.field("error"), Some("provider-failure"));
            assert_eq!(execution.field("error.code"), Some("provider-exit"));
            assert_eq!(
                execution.field("error.message"),
                Some("protocol: HTTP transport failed\n")
            );
            let http_calls: serde_json::Value =
                serde_json::from_str(execution.field("http.calls").expect("http calls"))
                    .expect("http calls are JSON");
            assert_eq!(
                http_calls.as_array().map(Vec::len),
                Some(1),
                "the completed call must survive into the failed execution record"
            );
            assert_eq!(http_calls[0]["method"], "DELETE");
            assert_eq!(http_calls[0]["authority"], authority);
            assert_eq!(http_calls[0].get("status"), None);
            assert_failed_http_console(&audit, &log);
        }
        let serialized = format!("{records:?}");
        assert!(serialized.contains(&authority));
        assert!(serialized.contains(&format!("{:?}", EffectKind::ExternalWrite)));
        assert!(serialized.contains("DELETE"));
        assert_private_uri_absent(&serialized);
    }
}

#[derive(Debug)]
struct ChatgptSecretResolver {
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl SecretResolver for ChatgptSecretResolver {
    async fn resolve(&self, _secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(SecretMaterial::new(CHATGPT_ACCESS.as_bytes().to_vec())
            .with_chatgpt_account(Redacted::new("acct-fixture".to_owned())))
    }
}

const CHATGPT_ACCESS: &str = "refreshed-access-token-audit-must-never-see";

pub(super) fn secret_binding(
    id: &str,
    secret: &str,
    authority: &str,
    path: &str,
) -> SecretUseBinding {
    SecretUseBinding {
        binding_id: id.to_owned(),
        secret: secret.parse().expect("secret DRN"),
        capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
        sink: SecretSinkKind::HttpBearer,
        basic_username: None,
        header: None,
        allowed_hosts: vec![authority.to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        allowed_paths: vec![HttpPathRule::Exact {
            path: path.to_owned(),
        }],
        allow_query: false,
        max_injections: 1,
    }
}

fn defaulted(authority: &str, secret: &str) -> ConstraintCatalog {
    catalog([(
        "http-probe.fetch",
        set("http-probe", loopback_constraints(authority)),
    )])
    .with_agent_credentials(credentials(json!({
        "provider-test": { "http-probe": [secret] }
    })))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chatgpt_default_carries_its_account_header_once_per_invocation_outside_the_audit() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-chatgpt-default",
        registry,
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        defaulted(&authority, "drn:secret:chatgpt/gpt-image"),
    )
    .build()
    .expect("broker")
    .with_secret_catalog(
        SecretCatalog::new(
            vec![secret_binding(
                "chatgpt-image",
                "drn:secret:chatgpt/gpt-image",
                &authority,
                "/images/generations",
            )],
            Arc::new(ChatgptSecretResolver {
                resolutions: Arc::clone(&resolutions),
            }),
        )
        .expect("catalog"),
    )
    .expect("the default has exactly one binding");

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-chatgpt",
            "http-probe.fetch",
            json!({ "uri": format!("http://{authority}/images/generations"), "method": "GET" }),
        ),
    )
    .await
    .expect("the default serves the invocation");

    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    assert_eq!(resolutions.load(std::sync::atomic::Ordering::SeqCst), 1);
    let wire = server.request_text();
    assert!(
        wire.contains(&format!("authorization: Bearer {CHATGPT_ACCESS}")),
        "{wire}"
    );
    assert!(wire.contains("chatgpt-account-id: acct-fixture"), "{wire}");
    server.join();

    let records = audit_records(&audit, ("invocation.id", "invoke-chatgpt"));
    let execution = &records[2];
    assert_eq!(execution.field("audit.event"), Some("broker.execution"));
    assert_eq!(
        execution.field("secret"),
        Some("drn:secret:chatgpt/gpt-image")
    );
    let http_calls: serde_json::Value =
        serde_json::from_str(execution.field("http.calls").expect("http calls"))
            .expect("http calls are JSON");
    assert_eq!(http_calls.as_array().map(Vec::len), Some(1));
    assert_eq!(http_calls[0]["credentialInjected"], true);
    let serialized = format!("{records:?}");
    assert!(
        !serialized.contains(CHATGPT_ACCESS),
        "audit leaked the token"
    );
    assert!(
        !serialized.contains("acct-fixture"),
        "audit leaked the account identifier"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_http_bot_default_injects_a_bot_authorization_header() {
    dekopon_broker_host::enable_test_component_memoization();
    const DISCORD: &str = "drn:secret:discord/dekopon";
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let broker = TestBroker::new(
        "broker-http-bot-default",
        BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads"),
        http_probe_engine(&http_policy("caller", "provider-test", "http-probe.fetch")),
        defaulted(&authority, DISCORD),
    )
    .build()
    .expect("broker")
    .with_secret_catalog(
        SecretCatalog::new(
            vec![SecretUseBinding {
                sink: SecretSinkKind::HttpBot,
                ..secret_binding("discord-bot", DISCORD, &authority, "/api/v1/thing")
            }],
            Arc::new(StaticSecretResolver(b"discord-bot-token-sentinel")),
        )
        .expect("a Bot binding builds a catalog"),
    )
    .expect("the Bot default has exactly one binding");

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request(
            "invoke-bot",
            "http-probe.fetch",
            json!({ "uri": format!("http://{authority}/api/v1/thing"), "method": "GET" }),
        ),
    )
    .await
    .expect("the Bot default serves the invocation");

    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let wire = server.request_text();
    assert!(
        wire.contains("authorization: Bot discord-bot-token-sentinel"),
        "{wire}"
    );
    server.join();
}

#[derive(Debug)]
struct SecretResolverByDrn(BTreeMap<SecretDrn, &'static str>);

#[async_trait]
impl SecretResolver for SecretResolverByDrn {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        Ok(SecretMaterial::new(self.0[secret].as_bytes().to_vec()))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_agent_spends_its_own_default_and_cannot_name_anothers() {
    dekopon_broker_host::enable_test_component_memoization();
    const APP_A: &str = "drn:secret:example/app-a";
    const APP_B: &str = "drn:secret:example/app-b";
    const TOKEN_A: &str = "app-a-private-sentinel";
    const TOKEN_B: &str = "app-b-private-sentinel";
    let server = LoopbackServer::serving(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
        4,
    );
    let authority = server.authority().to_owned();
    let drn = |value: &str| value.parse::<SecretDrn>().expect("secret DRN");
    let broker = TestBroker::new(
        "broker-non-default-drn",
        BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads"),
        http_probe_engine(&format!(
            "{}\n{}",
            http_policy("caller", "reader", "http-probe.fetch"),
            http_policy("caller", "archivist", "http-probe.fetch"),
        )),
        catalog([(
            "http-probe.fetch",
            set("http-probe", loopback_constraints(&authority)),
        )])
        .with_agent_credentials(credentials(json!({
            "reader": { "http-probe": [APP_A] },
            "archivist": { "http-probe": [APP_B] },
        }))),
    )
    .build()
    .expect("broker")
    .with_secret_catalog(
        SecretCatalog::new(
            vec![
                secret_binding("app-a", APP_A, &authority, "/api/v1/thing"),
                secret_binding("app-b", APP_B, &authority, "/api/v1/thing"),
            ],
            Arc::new(SecretResolverByDrn(BTreeMap::from([
                (drn(APP_A), TOKEN_A),
                (drn(APP_B), TOKEN_B),
            ]))),
        )
        .expect("catalog"),
    )
    .expect("each default has one binding");
    let fetch = |id: &str, secret: Option<&str>| {
        let mut proposal = request(
            id,
            "http-probe.fetch",
            json!({ "uri": format!("http://{authority}/api/v1/thing"), "method": "GET" }),
        );
        proposal.secret_use = secret.map(|secret| SecretUseProposal::HttpBearer {
            secret: drn(secret),
        });
        proposal
    };
    let outcome = |result: AssetInvocationResult| result.result.outcome;
    use dekopon_capability::InvocationOutcome::{Denied, Succeeded};

    for (agent_name, named) in [("reader", APP_B), ("archivist", APP_A)] {
        let refused = invoke_as(
            &broker,
            "caller",
            agent_name,
            fetch(&format!("invoke-{agent_name}-names"), Some(named)),
        )
        .await
        .expect("a refusal is a result");
        assert_eq!(outcome(refused), Denied, "{agent_name} naming {named}");
    }
    for (agent_name, default, token) in [("reader", APP_A, TOKEN_A), ("archivist", APP_B, TOKEN_B)]
    {
        for (suffix, secret) in [("omits", None), ("names", Some(default))] {
            let served = invoke_as(
                &broker,
                "caller",
                agent_name,
                fetch(&format!("invoke-{agent_name}-{suffix}-default"), secret),
            )
            .await
            .expect("a listed default needs no grant");
            assert_eq!(
                outcome(served),
                Succeeded,
                "{agent_name} {suffix} {default}"
            );
            let wire = server.request_text();
            assert!(
                wire.contains(&format!("authorization: Bearer {token}")),
                "{agent_name} {suffix} {default}: {wire}"
            );
        }
    }
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_or_a_proposal_equal_to_it_needs_no_grant_but_still_needs_the_capability() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_test_support::CaptureLayer;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    use dekopon_capability::InvocationOutcome::{Denied, Succeeded};
    for (
        default_present,
        binding_present,
        grant_present,
        explicit,
        capability_permitted,
        expected,
    ) in [
        (false, true, true, false, true, Succeeded),
        (true, true, true, false, true, Succeeded),
        (true, true, false, false, true, Succeeded),
        (true, true, false, true, true, Succeeded),
        (true, true, true, false, false, Denied),
    ] {
        let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}");
        let authority = server.authority().to_owned();
        let secret_policy = if grant_present {
            r#"@id("caller-secret-use") permit(principal == Dekopon::Principal::"caller", action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:http-probe/token") when { context.capability == "http-probe.fetch" && context.provider == "http-probe" && context.sink == "httpBearer" };"#
        } else {
            ""
        };
        let registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .unwrap();
        let capability_policy = if capability_permitted {
            http_policy("caller", "provider-test", "http-probe.fetch")
        } else {
            agent_prompt_policy("caller", "provider-test", GATEWAY)
        };
        let constraints = if default_present {
            defaulted(&authority, secret_drn().as_str())
        } else {
            catalog([(
                "http-probe.fetch",
                set("http-probe", loopback_constraints(&authority)),
            )])
        };
        let broker = TestBroker::new(
            "broker-default-proposal",
            registry,
            http_probe_secret_engine(&format!("{capability_policy}\n{secret_policy}")),
            constraints,
        )
        .build()
        .unwrap()
        .with_secret_catalog(
            SecretCatalog::new(
                if binding_present {
                    vec![SecretUseBinding {
                        binding_id: "http-probe-token".to_owned(),
                        secret: secret_drn(),
                        capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
                        sink: SecretSinkKind::HttpBearer,
                        basic_username: None,
                        header: None,
                        allowed_hosts: vec![authority.clone()],
                        allowed_methods: vec!["GET".to_owned()],
                        allowed_paths: vec![HttpPathRule::Exact {
                            path: "/api/v1/thing".to_owned(),
                        }],
                        allow_query: false,
                        max_injections: 1,
                    }]
                } else {
                    vec![]
                },
                Arc::new(StaticSecretResolver(b"default-private-sentinel")),
            )
            .unwrap(),
        )
        .unwrap();
        let mut proposal = request(
            "invoke-default-secret",
            "http-probe.fetch",
            json!({
                "uri": format!("http://{authority}/api/v1/thing"), "method": "GET"
            }),
        );
        if explicit {
            proposal.secret_use = Some(SecretUseProposal::HttpBearer {
                secret: secret_drn(),
            });
        }
        let capture = CaptureLayer::new();
        let result = invoke_as(&broker, "caller", "provider-test", proposal)
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .unwrap();
        assert_eq!(result.result.outcome, expected);
        let decision_events = capture.events_where(
            "dekopon_broker::audit",
            &[
                ("audit.event", "broker.decision"),
                ("decision.point", "invocation"),
            ],
        );
        assert_eq!(decision_events.len(), 1);
        let expected_drn = secret_drn();
        assert_eq!(
            decision_events[0].field("secret"),
            default_present.then_some(expected_drn.as_str())
        );
        assert_eq!(
            decision_events[0].field("secret.sink"),
            default_present.then_some("httpBearer")
        );
        assert_eq!(
            decision_events[0].field("decision.allowed"),
            Some(
                if expected == dekopon_capability::InvocationOutcome::Succeeded {
                    "true"
                } else {
                    "false"
                }
            )
        );
        if expected == dekopon_capability::InvocationOutcome::Succeeded {
            let request = server.request_text();
            assert_eq!(
                request.contains("authorization: Bearer default-private-sentinel"),
                default_present
            );
            server.join();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn model_selected_drn_requires_dual_policy_and_exact_private_binding() {
    dekopon_broker_host::enable_test_component_memoization();
    const SECRET: &[u8] = b"drn-secret-never-visible";
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider fixture loads");
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let policy = format!(
        "{}\n{}",
        http_policy("caller", "provider-test", "http-probe.fetch"),
        r#"@id("caller-secret-use")
           permit(principal == Dekopon::Principal::"caller",
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:http-probe/token")
           when { context.capability == "http-probe.fetch"
               && context.provider == "http-probe"
               && context.sink == "httpBearer" };"#,
    );
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-model-selected-drn",
        registry,
        http_probe_secret_engine(&policy),
        picks_secret(catalog([(
            "http-probe.fetch",
            set("http-probe", loopback_constraints(&authority)),
        )])),
    )
    .build()
    .expect("broker")
    .with_secret_catalog(
        SecretCatalog::new(
            vec![SecretUseBinding {
                binding_id: "http-probe-token".to_owned(),
                secret: secret_drn(),
                capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
                sink: SecretSinkKind::HttpBearer,
                basic_username: None,
                header: None,
                allowed_hosts: vec![authority.clone()],
                allowed_methods: vec!["GET".to_owned()],
                allowed_paths: vec![HttpPathRule::Exact {
                    path: "/api/v1/thing".to_owned(),
                }],
                allow_query: false,
                max_injections: 1,
            }],
            Arc::new(StaticSecretResolver(SECRET)),
        )
        .expect("secret catalog"),
    )
    .expect("binding fits capability");

    let mut proposal = request(
        "invoke-drn-secret",
        "http-probe.fetch",
        json!({
            "uri": format!("http://{authority}/api/v1/thing"),
            "method": "GET"
        }),
    );
    proposal.secret_use = Some(SecretUseProposal::HttpBearer {
        secret: secret_drn(),
    });
    let result = invoke_as(&broker, "caller", "provider-test", proposal)
        .await
        .expect("dual-authorized invocation completes");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let wire = server.request_text();
    assert!(
        wire.contains("authorization: Bearer drn-secret-never-visible"),
        "{wire}"
    );
    server.join();

    let records = audit_records(&audit, ("invocation.id", "invoke-drn-secret"));
    assert!(
        records.iter().any(
            |record| record.field("audit.event") == Some("broker.decision")
                && record.field("secret") == Some(secret_drn().as_str())
        ),
        "DRN is attributable"
    );
    assert!(
        !audit.text().contains("drn-secret-never-visible"),
        "secret leaked"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn secret_policy_denial_and_source_failure_have_distinct_audited_outcomes() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_capability::InvocationOutcome::{Denied, Failed};

    let permitted = r#"@id("caller-secret-use")
        permit(principal == Dekopon::Principal::"caller",
               action == Dekopon::Action::"secret.use",
               resource == Dekopon::Secret::"drn:secret:http-probe/token");"#;
    let failing = |failure, sentence| {
        (
            permitted,
            Arc::new(FailingSecretResolver(failure)) as Arc<dyn SecretResolver>,
            Failed,
            "secret-resolution",
            Some(sentence),
        )
    };
    for (policy, resolver, outcome, error, sentence) in [
        (
            "",
            Arc::new(StaticSecretResolver(b"never-resolved")) as Arc<dyn SecretResolver>,
            Denied,
            "secret-denied",
            None,
        ),
        failing(
            LoginFailure::Unanswered,
            "The login service didn't answer. Try again in a few minutes.",
        ),
        failing(
            LoginFailure::Refused,
            "The login service refused. Try once more; if it refuses again, the operator has to look.",
        ),
        failing(
            LoginFailure::Permanent,
            "This login needs the operator. Trying again won't help.",
        ),
    ] {
        let registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads");
        use tracing_subscriber::layer::SubscriberExt as _;

        let audit = CaptureLayer::new();
        let exported = dekopon_test_support::ExportedSpans::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(audit.clone())
                .with(exported.layer()),
        );
        let broker = TestBroker::new(
            "broker-secret-outcomes",
            registry,
            http_probe_secret_engine(&format!(
                "{}\n{policy}",
                http_policy("caller", "provider-test", "http-probe.fetch")
            )),
            picks_secret(catalog([(
                "http-probe.fetch",
                set("http-probe", loopback_constraints("127.0.0.1:9")),
            )])),
        )
        .build()
        .expect("broker")
        .with_secret_catalog(
            SecretCatalog::new(
                vec![SecretUseBinding {
                    binding_id: "http-probe-token".to_owned(),
                    secret: secret_drn(),
                    capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
                    sink: SecretSinkKind::HttpBearer,
                    basic_username: None,
                    header: None,
                    allowed_hosts: vec!["127.0.0.1:9".to_owned()],
                    allowed_methods: vec!["GET".to_owned()],
                    allowed_paths: vec![HttpPathRule::Exact {
                        path: "/".to_owned(),
                    }],
                    allow_query: false,
                    max_injections: 1,
                }],
                resolver,
            )
            .expect("catalog"),
        )
        .expect("binding");
        let mut proposal = request(
            "invoke-secret-refused",
            "http-probe.fetch",
            json!({
                "uri": "http://127.0.0.1:9/", "method": "GET"
            }),
        );
        proposal.secret_use = Some(SecretUseProposal::HttpBearer {
            secret: secret_drn(),
        });
        let result = invoke_as(&broker, "caller", "provider-test", proposal)
            .await
            .expect("refusal audited");
        assert_eq!(result.result.outcome, outcome);
        assert_eq!(result.result.error.as_deref(), Some(error));
        if sentence.is_some() {
            let detail = result.result.detail.as_ref();
            assert_eq!(detail.map(|detail| detail.message.as_str()), sentence);
        }
        let records = audit_records(&audit, ("invocation.id", "invoke-secret-refused"));
        if outcome == Denied {
            assert!(
                records.iter().any(
                    |record| record.field("secret") == Some(secret_drn().as_str())
                        && record.field("secret.sink").is_some()
                ),
                "{records:?}"
            );
            assert!(!audit.text().contains("never-resolved"), "{records:?}");
        } else {
            assert_eq!(records.len(), 2, "decision plus terminal failed execution");
            assert_eq!(records[1].field("audit.event"), Some("broker.execution"));
            assert_eq!(records[1].field("error"), Some("secret-resolution"));
            let failures = audit.events_where(
                "dekopon_broker",
                &[
                    ("event", "broker_secret_resolution_failed"),
                    ("secret", secret_drn().as_str()),
                ],
            );
            assert_eq!(failures.len(), 1, "{}", audit.text());
            assert_eq!(records[1].field("http.calls"), None);
            // A secret store that can't answer is a fault.
            assert_eq!(
                exported.statuses("broker.execute"),
                [opentelemetry::trace::Status::error("secret-resolution")]
            );
        }
    }
}

const BASIC_SECRET: &[u8] = b"drn-secret-never-visible";

fn basic_fetch_argv(uri: &str) -> Vec<String> {
    let drn = secret_drn();
    ["fetch", "--uri", uri, "--basic", "user-a", drn.as_str()]
        .map(str::to_owned)
        .into()
}

fn basic_secret_broker(
    broker: &str,
    registry: BrokerProviderRegistry,
    authority: &str,
    username: &str,
) -> Broker {
    let policy = format!(
        "{}\n{}",
        http_policy("caller", "provider-test", "http-probe.fetch"),
        r#"@id("caller-basic-secret-use")
           permit(principal == Dekopon::Principal::"caller",
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:http-probe/token")
           when { context.capability == "http-probe.fetch"
               && context.provider == "http-probe"
               && context.sink == "httpBasic" };"#,
    );
    TestBroker::new(
        broker,
        registry,
        http_probe_secret_engine(&policy),
        picks_secret(catalog([(
            "http-probe.fetch",
            set("http-probe", loopback_constraints(authority)),
        )])),
    )
    .build()
    .expect("broker")
    .with_secret_catalog(
        SecretCatalog::new(
            vec![SecretUseBinding {
                binding_id: "http-probe-basic".to_owned(),
                secret: secret_drn(),
                capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
                sink: SecretSinkKind::HttpBasic,
                basic_username: Some(username.to_owned()),
                header: None,
                allowed_hosts: vec![authority.to_owned()],
                allowed_methods: vec!["GET".to_owned()],
                allowed_paths: vec![HttpPathRule::Exact {
                    path: "/api/v1/thing".to_owned(),
                }],
                allow_query: false,
                max_injections: 1,
            }],
            Arc::new(StaticSecretResolver(BASIC_SECRET)),
        )
        .expect("secret catalog"),
    )
    .expect("binding fits capability")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_word_s_basic_proposal_needs_a_binding_for_its_exact_username() {
    dekopon_broker_host::enable_test_component_memoization();
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let uri = format!("http://{authority}/api/v1/thing");
    let (audit, _guard) = audit_capture();
    let other_user = basic_secret_broker(
        "broker-basic-proposal",
        BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads"),
        &authority,
        "user-b",
    );
    let bound_user = basic_secret_broker(
        "broker-basic-proposal",
        BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads"),
        &authority,
        "user-a",
    );

    let proposed = bound_user
        .run_command(
            &session("caller", "provider-test"),
            None,
            None,
            "httpprobe",
            &basic_fetch_argv(&uri),
            false,
        )
        .await
        .expect("the word proposes");
    assert_eq!(
        proposed,
        CommandRunOutcome::Proposed {
            capability: "http-probe.fetch".parse().expect("capability"),
            input: json!({"uri": uri}),
            secret_use: Some(SecretUseProposal::HttpBasic {
                secret: secret_drn(),
                username: "user-a".to_owned(),
            }),
        }
    );
    assert!(
        audit_records(&audit, ("authorized.by", "broker-basic-proposal")).is_empty(),
        "running a word decides nothing"
    );
    let CommandRunOutcome::Proposed {
        capability,
        input,
        secret_use,
    } = proposed
    else {
        panic!("expected a proposal, got {proposed:?}");
    };
    assert!(secret_use.is_some(), "the proposal names its secret use");
    let submit = |id: &str| InvocationRequest {
        id: id
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
        capability: capability.clone(),
        trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
        input: input.clone(),
        secret_use: secret_use.clone(),
    };

    let refused = invoke_as(
        &other_user,
        "caller",
        "provider-test",
        submit("invoke-basic-other-user"),
    )
    .await
    .expect("denial audited");
    assert_eq!(
        refused.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );
    assert_eq!(refused.result.error.as_deref(), Some("secret-denied"));

    let allowed = invoke_as(
        &bound_user,
        "caller",
        "provider-test",
        submit("invoke-basic-bound-user"),
    )
    .await
    .expect("dual-authorized invocation completes");
    assert_eq!(
        allowed.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let wire = server.request_text();
    assert!(
        wire.contains("authorization: Basic dXNlci1hOmRybi1zZWNyZXQtbmV2ZXItdmlzaWJsZQ=="),
        "{wire}"
    );
    server.join();

    assert!(
        audit_records(&audit, ("invocation.id", "invoke-basic-bound-user"))
            .iter()
            .any(
                |record| record.field("audit.event") == Some("broker.decision")
                    && record.field("secret") == Some(secret_drn().as_str())
            ),
        "DRN is attributable"
    );
    let text = audit.text();
    for leaked in [
        "drn-secret-never-visible",
        "dXNlci1hOmRybi1zZWNyZXQtbmV2ZXItdmlzaWJsZQ",
    ] {
        assert!(!text.contains(leaked), "secret leaked: {leaked}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_peer_is_denied_every_capability_and_attested_sessions_follow_policy() {
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-direct-peer",
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &format!(
                "{}\n{}\n{}",
                r#"@id("caller-unconstrained") permit(principal == Dekopon::Principal::"caller", action, resource);"#,
                attested_policy("cpetersen", "some-agent", GATEWAY, "cli-probe.upper"),
                agent_prompt_policy("cpetersen", "some-agent", GATEWAY),
            ),
            ["caller", "cpetersen", GATEWAY],
        ),
        catalog([
            (
                "cli-probe.upper",
                set("cli-probe", ExecutionConstraints::default()),
            ),
            (
                "cli-probe.reverse",
                set("cli-probe", ExecutionConstraints::default()),
            ),
        ]),
    )
    .with_identities(directory([(SLACK_SUBJECT, "cpetersen")]))
    .build()
    .expect("an unconditional grant and an attested grant coexist in one policy set");

    let gateway = service_context(GATEWAY);
    let grant = attestor_grant(["drn:slack:*:t0123abc:*"]);
    let subject = subject(SLACK_SUBJECT);

    let (attested_stdout, mut attested_reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let attested_capture = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut attested_reader, &mut bytes).unwrap();
        bytes
    });
    let attested = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(&attestation(&subject, "some-agent", "invoke-attested")),
            request(
                "invoke-attested",
                "cli-probe.upper",
                json!({"text": "on behalf of"}),
            ),
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: attested_stdout.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("attested invocation is accounted");
    assert_eq!(
        attested_capture.join().unwrap(),
        b"{\"text\":\"ON BEHALF OF\"}\n"
    );
    assert_eq!(
        attested.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );

    let crossed = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(&attestation(&subject, "some-agent", "invoke-crossed")),
            request(
                "invoke-crossed",
                "cli-probe.reverse",
                json!({"text": "crossed"}),
            ),
            Default::default(),
        )
        .await
        .expect("attested proposal outside the attested rule is accounted");
    assert_eq!(
        crossed.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );
    assert_eq!(crossed.result.error.as_deref(), Some("policy-denied"));

    let visible = broker
        .capability_surface(
            &gateway,
            Some(&grant),
            Some(&Attestation::for_subject(
                dekopon_core::AttestedSubject::one(subject.clone()).expect("one-form subject"),
                agent("some-agent"),
            )),
        )
        .expect("the attestation is honored")
        .0;
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].capability.id.as_str(), "cli-probe.upper");

    for (id, peer) in [
        (
            "invoke-direct-granted",
            direct_peer("caller", "provider-test"),
        ),
        ("invoke-direct-service", service_context("caller")),
        (
            "invoke-direct-as-mapped",
            direct_peer("cpetersen", "some-agent"),
        ),
    ] {
        let direct = broker
            .invoke(
                &peer,
                None,
                None,
                request(id, "cli-probe.upper", json!({"text": "direct"})),
                Default::default(),
            )
            .await
            .expect("direct proposal is accounted");
        let decisions = audit.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.decision"), ("invocation.id", id)],
        );
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].field("decision.reason"), Some("policy-error"));
        assert_eq!(decisions[0].field("policy.errors_present"), None);
        assert_eq!(
            direct.result.outcome,
            dekopon_capability::InvocationOutcome::Denied,
            "{id}"
        );
        assert_eq!(direct.result.error.as_deref(), Some("policy-error"), "{id}");
        assert_eq!(
            broker.capability_view(&peer),
            (Vec::new(), Vec::new(), BTreeMap::new()),
            "{id}"
        );
    }
    assert!(
        broker.capabilities(&gateway).is_empty(),
        "attestor authority is not capability: the gateway holds nothing of its own"
    );

    let records = audit_records(&audit, ("authorized.by", "broker-direct-peer"));
    assert_eq!(records.len(), 6, "one allow plus execution, four denials");
}

#[tokio::test(flavor = "multi_thread")]
async fn attestation_refusals_are_audited_denials_under_the_peer() {
    let gateway = service_context("gateway");
    let subject = subject(SLACK_SUBJECT);

    let (audit, _guard) = audit_capture();
    let broker = attested_broker(
        "broker-attestation-refusals",
        directory([(SLACK_SUBJECT, "cpetersen")]),
    )
    .await;

    for (id, grant) in [
        ("invoke-no-grant", None),
        (
            "invoke-out-of-scope",
            Some(attestor_grant(["drn:slack:*:t0999zzz:*"])),
        ),
    ] {
        let result = broker
            .invoke(
                &gateway,
                grant.as_ref(),
                Some(&attestation(&subject, "some-agent", id)),
                request(id, "cli-probe.upper", json!({"text": "claim"})),
                Default::default(),
            )
            .await
            .expect("a refused attestation is accounted");
        assert_eq!(
            result.result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(result.result.error.as_deref(), Some("attestation-denied"));
    }

    let records = ["invoke-no-grant", "invoke-out-of-scope"]
        .into_iter()
        .flat_map(|id| audit_records(&audit, ("invocation.id", id)))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.field("audit.event"), Some("broker.decision"));
        assert_eq!(record.field("principal"), Some("gateway"));
        assert_eq!(record.field("actor.kind"), Some("service"));
        assert_eq!(record.field("actor.id"), Some("gateway"));
        assert_eq!(
            record.field("via"),
            None,
            "a refusal derived no attested context, so there is no `via` to record"
        );
        assert_eq!(record.field("subject"), Some(SLACK_SUBJECT));
        assert_eq!(record.field("decision.allowed"), Some("false"));
        assert_eq!(record.field("decision.reason"), Some("attestation-denied"));
    }

    let broker = attested_broker("broker-attestation-refusals", IdentityDirectory::empty()).await;
    let unmapped = broker
        .invoke(
            &gateway,
            Some(&attestor_grant(["drn:slack:*:t0123abc:*"])),
            Some(&attestation(&subject, "some-agent", "invoke-unmapped")),
            request(
                "invoke-unmapped",
                "cli-probe.upper",
                json!({"text": "claim"}),
            ),
            Default::default(),
        )
        .await
        .expect("an unmapped subject is accounted");
    assert_eq!(
        unmapped.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );
    assert_eq!(unmapped.result.error.as_deref(), Some("unmapped-subject"));
    let records = audit_records(&audit, ("invocation.id", "invoke-unmapped"));
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].field("audit.event"), Some("broker.decision"));
    assert_eq!(records[0].field("principal"), Some("gateway"));
    assert_eq!(records[0].field("subject"), Some(SLACK_SUBJECT));
    assert_eq!(
        records[0].field("decision.reason"),
        Some("unmapped-subject")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn attested_success_audits_via_and_subject() {
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let capture = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut bytes).unwrap();
        bytes
    });
    let (audit, _guard) = audit_capture();
    let broker = attested_broker(
        "broker-attested-success",
        directory([(SLACK_SUBJECT, "cpetersen")]),
    )
    .await;
    let result = broker
        .invoke(
            &service_context("gateway"),
            Some(&attestor_grant(["drn:slack:*:t0123abc:*"])),
            Some(&attestation(
                &subject(SLACK_SUBJECT),
                "some-agent",
                "invoke-attested-audit",
            )),
            request(
                "invoke-attested-audit",
                "cli-probe.upper",
                json!({"text": "top-secret-payload"}),
            ),
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("attested invocation is accounted");
    assert_eq!(
        capture.join().unwrap(),
        b"{\"text\":\"TOP-SECRET-PAYLOAD\"}\n"
    );
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );

    let records = audit_records(&audit, ("invocation.id", "invoke-attested-audit"));
    assert_eq!(records.len(), 2);
    for (record, kind) in records.iter().zip(["broker.decision", "broker.execution"]) {
        assert_eq!(record.field("audit.event"), Some(kind));
        assert_eq!(record.field("principal"), Some("cpetersen"));
        assert_eq!(record.field("via"), Some("gateway"));
        assert_eq!(record.field("subject"), Some(SLACK_SUBJECT));
        assert_eq!(record.field("actor.kind"), Some("agent"));
        assert_eq!(record.field("actor.id"), Some("some-agent"));
    }
    assert_eq!(records[0].field("decision.allowed"), Some("true"));

    let serialized = format!("{records:?}");
    assert!(
        !serialized.contains("top-secret-payload"),
        "a subject is routing metadata; the message it arrived with is not audited"
    );
    assert!(!serialized.contains("TOP-SECRET-PAYLOAD"));
}

fn smoke_claim() -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject(SLACK_SUBJECT)).expect("one-form subject"),
        agent("some-agent"),
        dekopon_broker::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "console-smoke".parse().expect("transport"),
            kind: dekopon_broker::ChatTransportKind::Local,
            conversation: dekopon_broker::Conversation {
                kind: dekopon_broker::ConversationKind::DirectMessage,
                container: None,
                id: "console-smoke".to_owned(),
                thread: None,
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_literal_smoke_claim_passes_every_ordinary_attestation_entry() {
    let (audit, _guard) = audit_capture();
    let broker = attested_broker(
        "broker-smoke-claim",
        directory([(SLACK_SUBJECT, "cpetersen")]),
    )
    .await;
    let peer = service_context("gateway");
    let grant = attestor_grant(["drn:slack:*:t0123abc:*"]);
    let literal = smoke_claim();
    assert_eq!(
        broker
            .capability_surface(&peer, Some(&grant), Some(&literal))
            .expect("granted peer may claim smoke")
            .0
            .len(),
        1
    );
    assert!(
        broker
            .capability_surface(&peer, None, Some(&literal))
            .is_none()
    );
    let help = broker
        .run_command(
            &peer,
            Some(&grant),
            Some(&literal),
            "probe",
            &["--help".to_owned()],
            false,
        )
        .await
        .expect("the literal may run the fixture's real help command");
    assert!(matches!(
        help,
        CommandRunOutcome::Rendered { status: 0, stdout, stderr }
            if stdout.starts_with("Usage: probe <COMMAND>") && stderr.is_empty()
    ));

    let mut deviations = Vec::new();
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").kind = dekopon_broker::ChatTransportKind::Slack;
    deviations.push(wrong);
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").conversation.kind =
        dekopon_broker::ConversationKind::Thread;
    deviations.push(wrong);
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").conversation.container = Some("other".to_owned());
    deviations.push(wrong);
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").conversation.id = "other".to_owned();
    deviations.push(wrong);
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").conversation.thread = Some("other".to_owned());
    deviations.push(wrong);
    let mut wrong = literal.clone();
    wrong.scope.as_mut().expect("scope").trigger = dekopon_broker::Trigger::Probe;
    deviations.push(wrong);

    for (index, claim) in deviations.iter().enumerate() {
        assert!(
            broker
                .capability_surface(&peer, Some(&grant), Some(claim))
                .is_none()
        );
        assert!(matches!(
            broker
                .run_command(
                    &peer,
                    Some(&grant),
                    Some(claim),
                    "probe",
                    &["--help".to_owned()],
                    false,
                )
                .await,
            Err(dekopon_broker_host::BrokerHostError::UnknownCommandWord { word })
                if word == "probe"
        ));
        let id = format!("smoke-refused-{index}")
            .parse::<InvocationId>()
            .expect("id");
        let result = broker
            .invoke(
                &peer,
                Some(&grant),
                Some(&claim.bound_to(id.clone())),
                request(
                    &format!("smoke-refused-{index}"),
                    "cli-probe.upper",
                    json!({"text": "untrusted"}),
                ),
                Default::default(),
            )
            .await
            .expect("denial accounted");
        assert_eq!(
            result.result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(
            result.result.error.as_deref(),
            Some("chat-attestation-denied")
        );
    }
    assert_eq!(
        audit_records(&audit, ("authorized.by", "broker-smoke-claim"))
            .iter()
            .filter(|record| record.field("decision.reason") == Some("console-smoke-claim-denied"))
            .count(),
        deviations.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn authenticated_console_cannot_attest_a_real_scope() {
    let (audit, _guard) = audit_capture();
    let broker = attested_broker(
        "broker-console-attest",
        directory([(SLACK_SUBJECT, "cpetersen")]),
    )
    .await;
    let console = service_context("dekopon-console");
    let gateway = service_context("gateway");
    let grant = attestor_grant(["drn:slack:*:t0123abc:*"]);
    let mut real = smoke_claim();
    let scope = real.scope.as_mut().expect("chat scope");
    scope.transport = "scientist-slack".parse().expect("transport");
    scope.kind = dekopon_broker::ChatTransportKind::Slack;
    scope.conversation.kind = dekopon_broker::ConversationKind::Thread;
    scope.conversation.container = Some("t0123abc".to_owned());
    scope.conversation.id = "c0123abc".to_owned();
    scope.conversation.thread = Some("1712345678.000100".to_owned());
    let refused_capabilities = broker
        .capability_surface(&console, Some(&grant), Some(&real))
        .is_none();
    assert!(
        broker
            .capability_surface(&gateway, Some(&grant), Some(&real))
            .is_some()
    );
    assert!(
        broker
            .capability_surface(&console, Some(&grant), Some(&smoke_claim()))
            .is_some()
    );
    assert!(
        broker
            .capability_surface(
                &console,
                Some(&grant),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(SLACK_SUBJECT))
                        .expect("one-form subject"),
                    agent("some-agent")
                ))
            )
            .is_some()
    );
    assert!(
        audit_records(&audit, ("authorized.by", "broker-console-attest")).is_empty(),
        "inspection must not evaluate a capability"
    );

    let CommandRunOutcome::Rendered { stderr, status, .. } = broker
        .run_command(
            &console,
            Some(&grant),
            Some(&real),
            "probe",
            &["--help".to_owned()],
            false,
        )
        .await
        .expect("known console denial is rendered")
    else {
        panic!("rendered denial");
    };
    let refused_run_command = status == 2 && stderr.starts_with("dekopon sandbox:");
    let unknown = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject("drn:slack:user:t0123abc:unmapped"))
            .expect("one-form subject"),
        agent("some-agent"),
        real.scope.clone().expect("scope"),
    );
    assert!(
        broker
            .capability_surface(&console, Some(&grant), Some(&unknown))
            .is_none()
    );
    let CommandRunOutcome::Rendered {
        stderr: unmapped_stderr,
        status: unmapped_status,
        ..
    } = broker
        .run_command(&console, Some(&grant), Some(&unknown), "probe", &[], false)
        .await
        .expect("the unmapped subject receives the same console rule")
    else {
        panic!("console denial is rendered");
    };
    assert_eq!(unmapped_status, status);
    assert_eq!(unmapped_stderr, stderr);

    let id = "console-real-invoke".parse::<InvocationId>().expect("id");
    let result = broker
        .invoke(
            &console,
            Some(&grant),
            Some(&real.clone().bound_to(id)),
            request(
                "console-real-invoke",
                "cli-probe.upper",
                json!({"text": "no execution"}),
            ),
            Default::default(),
        )
        .await
        .expect("denial is accounted");
    let refused_invoke = result.result.outcome == dekopon_capability::InvocationOutcome::Denied
        && result.result.error.as_deref() == Some(dekopon_broker::CONSOLE_REAL_SCOPE_REFUSAL);
    let unmapped_invoke = broker
        .invoke(
            &console,
            Some(&grant),
            Some(
                &unknown
                    .clone()
                    .bound_to("console-unmapped-invoke".parse().expect("id")),
            ),
            request(
                "console-unmapped-invoke",
                "cli-probe.upper",
                json!({"text": "no execution"}),
            ),
            Default::default(),
        )
        .await
        .expect("unmapped denial is accounted");
    assert_eq!(unmapped_invoke.result.error, result.result.error);

    assert!(
        refused_capabilities && refused_run_command && refused_invoke,
        "console boundary (capabilities, run-command, invoke): \
         {refused_capabilities}, {refused_run_command}, {refused_invoke}"
    );
    let records = audit_records(&audit, ("authorized.by", "broker-console-attest"));
    assert_eq!(
        records.len(),
        2,
        "denials audit decisions but never execute"
    );
    for record in records {
        assert_eq!(
            record.field("audit.event"),
            Some("broker.decision"),
            "denial only audits a decision"
        );
        assert_eq!(
            record.field("decision.reason"),
            Some("console-real-scope-denied")
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn attested_capabilities_distinguishes_refusal_from_empty() {
    let broker = attested_broker(
        "broker-refusal-or-empty",
        directory([
            (SLACK_SUBJECT, "cpetersen"),
            ("drn:tel:number::16034700182", "oncall"),
        ]),
    )
    .await;
    let gateway = service_context("gateway");
    let grant = attestor_grant(["drn:slack:*:t0123abc:*", "drn:tel:*:*:*"]);
    let mapped = subject(SLACK_SUBJECT);

    assert!(
        broker
            .capability_surface(
                &gateway,
                None,
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(mapped.clone()).expect("one-form subject"),
                    agent("some-agent"),
                )),
            )
            .is_none(),
        "a peer with no attestor authority learns nothing at all"
    );

    let granted = broker
        .capability_surface(
            &gateway,
            Some(&grant),
            Some(&Attestation::for_subject(
                dekopon_core::AttestedSubject::one(mapped.clone()).expect("one-form subject"),
                agent("some-agent"),
            )),
        )
        .expect("the attestation is honored")
        .0;
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].capability.id.as_str(), "cli-probe.upper");

    let bare = broker
        .capability_surface(
            &gateway,
            Some(&grant),
            Some(&Attestation::for_subject(
                dekopon_core::AttestedSubject::one(subject("drn:tel:number::16034700182"))
                    .expect("one-form subject"),
                agent("some-agent"),
            )),
        )
        .expect("the attestation is honored for every namespace in the grant")
        .0;
    assert!(bare.is_empty());
}

#[test]
fn an_attestation_is_refused_unless_the_grant_covers_every_form() {
    let website = dekopon_core::AttestedSubject::github_repository(
        "dekopon-agents",
        "dekopon-agents.github.io",
        42,
    )
    .expect("webhook facts");
    assert!(!attestor_grant(["drn:github:repo:dekopon-agents:*"]).permits(&website));
    assert!(
        !attestor_grant([
            "drn:github:repo:dekopon-agents:dekopon-agents",
            "drn:github:repo-id::*"
        ])
        .permits(&website)
    );
    assert!(
        attestor_grant(["drn:github:repo:dekopon-agents:*", "drn:github:repo-id::*"])
            .permits(&website)
    );
    assert!(
        AttestorGrant {
            namespaces: Some(Vec::new())
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn a_twin_whose_forms_map_to_different_principals_is_refused_as_split() {
    const WEBSITE: &str = "drn:github:repo:dekopon-agents:dekopon-agents.github.io";
    let broker = attested_broker(
        "broker-split-twin",
        directory([(WEBSITE, "cpetersen"), ("drn:github:repo-id::42", "oncall")]),
    )
    .await;
    let grant = attestor_grant(["drn:github:repo:dekopon-agents:*", "drn:github:repo-id::*"]);
    let claim = Attestation::for_subject(
        dekopon_core::AttestedSubject::github_repository(
            "dekopon-agents",
            "dekopon-agents.github.io",
            42,
        )
        .expect("webhook facts"),
        agent("some-agent"),
    );
    let (_, refusal) = broker.resolve_context(&service_context("gateway"), Some(&grant), &claim);
    assert_eq!(
        refusal.expect("a split subject is refused").reason,
        "split-subject"
    );

    let one_principal = attested_broker(
        "broker-split-twin",
        directory([
            (WEBSITE, "cpetersen"),
            ("drn:github:repo-id::42", "cpetersen"),
        ]),
    )
    .await;
    let (context, _) =
        one_principal.resolve_context(&service_context("gateway"), Some(&grant), &claim);
    assert_eq!(context.principal(), &principal("cpetersen"));
}

#[test]
fn identity_directory_rejects_duplicates_and_resolves_exactly() {
    let slack = subject(SLACK_SUBJECT);
    let telephone = subject("drn:tel:number::16034700182");
    let resolved = IdentityDirectory::new([
        (slack.clone(), principal("cpetersen")),
        (telephone.clone(), principal("oncall")),
    ])
    .expect("distinct subjects build a directory");
    assert_eq!(resolved.resolve(&slack), Some(&principal("cpetersen")));
    assert_eq!(resolved.resolve(&telephone), Some(&principal("oncall")));
    assert!(
        resolved
            .resolve(&subject("drn:slack:user:t0123abc:u0000"))
            .is_none(),
        "an unmapped subject in a mapped workspace resolves to nothing"
    );
    assert!(IdentityDirectory::empty().resolve(&slack).is_none());

    let error = IdentityDirectory::new([
        (slack.clone(), principal("cpetersen")),
        (slack, principal("someone-else")),
    ])
    .expect_err("one subject must not name two principals");
    assert!(matches!(
        error,
        BrokerBuildError::DuplicateSubjectMapping { subject } if subject == SLACK_SUBJECT
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capability_without_a_constraint_set_fails_closed_at_both_layers() {
    let error = TestBroker::new(
        "broker-unconstrained-capability",
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &probe_policy("caller", "provider-test", "cli-probe.reverse"),
            ["caller"],
        ),
        catalog([(
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        )]),
    )
    .build()
    .expect_err("a grant nothing knows how to execute must refuse startup");
    assert!(matches!(
        error,
        BrokerBuildError::UnconstrainedCapability { capability } if capability.as_str() == "cli-probe.reverse"
    ));

    let unscoped = r#"@id("caller-unconstrained")
        permit(principal == Dekopon::Principal::"caller", action, resource);"#;
    for (leniency, policy) in [
        (Leniency::Strict, unscoped.to_owned()),
        (
            Leniency::Tolerant,
            probe_policy("caller", "provider-test", "cli-probe.reverse"),
        ),
    ] {
        let (broker, warnings) = TestBroker::new(
            "broker-unconstrained-capability",
            probe_registry(BrokerHostLimits::default()).await,
            probe_engine(&policy, ["caller"]),
            catalog([(
                "cli-probe.upper",
                set("cli-probe", ExecutionConstraints::default()),
            )]),
        )
        .start(leniency)
        .expect("an unnamed or tolerated unexecutable grant starts");
        if leniency == Leniency::Tolerant {
            assert_eq!(warnings.len(), 2, "{warnings:?}");
            assert!(matches!(
                &warnings[0],
                StartupWarning::UnreachableCapability { capability }
                    if capability.as_str() == "cli-probe.upper"
            ));
            assert!(matches!(
                &warnings[1],
                StartupWarning::UnconstrainedCapability { capability }
                    if capability.as_str() == "cli-probe.reverse"
            ));
        }
        let result = invoke_as(
            &broker,
            "caller",
            "provider-test",
            request(
                "invoke-unconstrained",
                "cli-probe.reverse",
                json!({"text": "x"}),
            ),
        )
        .await
        .expect("the refusal is accounted");
        assert_eq!(
            result.result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(
            result.result.error.as_deref(),
            Some("unconstrained-capability")
        );
        assert!(
            broker
                .capabilities(&session("caller", "provider-test"))
                .iter()
                .all(|available| available.capability.id.as_str() == "cli-probe.upper"),
            "a capability with no constraint set is never listed"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_records_carry_determining_policy_ids_and_the_policy_digest() {
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-policy-ids",
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &format!(
                "{}\n{}",
                probe_policy("caller", "provider-test", "cli-probe.upper"),
                agent_prompt_policy("other-caller", "provider-test", GATEWAY),
            ),
            ["caller", "other-caller"],
        ),
        catalog([(
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        )]),
    )
    .with_identities(callers(["caller", "other-caller"]))
    .build()
    .expect("the named policy validates");
    let digest = broker.policy_digest().to_owned();
    assert!(digest.starts_with("sha256:"));

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request("invoke-explained", "cli-probe.upper", json!({"text": "hi"})),
    )
    .await
    .expect("the allowed invocation is accounted");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let result = invoke_as(
        &broker,
        "other-caller",
        "provider-test",
        request(
            "invoke-unexplained",
            "cli-probe.upper",
            json!({"text": "hi"}),
        ),
    )
    .await
    .expect("the denial is accounted");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Denied
    );

    let explained = audit_records(&audit, ("invocation.id", "invoke-explained"));
    assert_eq!(explained.len(), 2);
    for record in &explained {
        assert_eq!(
            record.field("policy.ids"),
            Some("caller-cli-probe.upper-via-provider-test")
        );
        assert_eq!(record.field("policy.digest"), Some(&digest[..]));
    }
    let unexplained = audit_records(&audit, ("invocation.id", "invoke-unexplained"));
    assert_eq!(unexplained.len(), 1);
    assert_eq!(
        unexplained[0].field("decision.reason"),
        Some("policy-denied")
    );
    assert_eq!(unexplained[0].field("policy.ids"), None);
    assert_eq!(unexplained[0].field("policy.digest"), Some(&digest[..]));
}

#[tokio::test(flavor = "multi_thread")]
async fn tolerating_a_constraint_set_that_routes_nowhere_drops_it() {
    let unrouted = [
        (
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        ),
        (
            "gh.pull-request.read",
            set("gh", ExecutionConstraints::default()),
        ),
    ];

    let error = TestBroker::new(
        "broker-routeless-set",
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &probe_policy("caller", "provider-test", "cli-probe.upper"),
            ["caller"],
        ),
        catalog(unrouted.clone()),
    )
    .build()
    .expect_err("strict startup refuses a set naming no loaded route");
    assert!(matches!(
        error,
        BrokerBuildError::UnknownCapability { capability }
            if capability.as_str() == "gh.pull-request.read"
    ));

    let (broker, warnings) = TestBroker::new(
        "broker-routeless-set",
        probe_registry(BrokerHostLimits::default()).await,
        probe_engine(
            &probe_policy("caller", "provider-test", "cli-probe.upper"),
            ["caller"],
        ),
        catalog(unrouted),
    )
    .start(Leniency::Tolerant)
    .expect("tolerating an unrouted constraint set starts");

    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(matches!(
        &warnings[0],
        StartupWarning::UnroutedConstraintSet { capability }
            if capability.as_str() == "gh.pull-request.read"
    ));
    assert_eq!(warnings[0].reason(), "unrouted-constraint-set");

    let result = invoke_as(
        &broker,
        "caller",
        "provider-test",
        request("invoke-routed", "cli-probe.upper", json!({"text": "x"})),
    )
    .await
    .expect("the routed capability still executes");
    assert_eq!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn command_words_are_filtered_by_policy_and_unknown_words_are_refused() {
    let (broker, _) = TestBroker::cli_probe_upper("broker-filtered-words", ["caller", "stranger"])
        .await
        .start(Leniency::Strict)
        .expect("broker starts");

    assert_eq!(
        broker.command_words(&session("caller", "provider-test")),
        ["probe"]
    );
    assert!(
        broker
            .command_words(&session("stranger", "provider-test"))
            .is_empty()
    );
    assert_eq!(
        broker
            .capabilities(&session("caller", "provider-test"))
            .len(),
        1
    );
    assert!(
        broker
            .capabilities(&session("stranger", "provider-test"))
            .is_empty(),
        "the ungranted context reaches nothing, which is what makes its empty vocabulary meaningful"
    );

    let caller_help = broker.command_word_help(&session("caller", "provider-test"));
    let probe_page = caller_help.get("probe").expect("caller reaches probe");
    assert!(
        probe_page.starts_with("Usage: probe <COMMAND>"),
        "{probe_page}"
    );
    assert_eq!(
        broker.command_word_help(&session("stranger", "provider-test")),
        BTreeMap::new(),
        "an ungranted context reaches no word, so it reaches no word's help either"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_installed_but_ungranted_word_renders_only_its_word_at_exit_127() {
    let (audit, _guard) = audit_capture();
    let (broker, _) = TestBroker::cli_probe_upper("broker-ungranted-word", ["caller", "stranger"])
        .await
        .start(Leniency::Strict)
        .expect("broker starts");
    let stranger = session("stranger", "provider-test");
    for argv in [
        vec!["--help".to_owned()],
        vec!["--not-valid".to_owned()],
        Vec::new(),
    ] {
        let outcome = broker
            .run_command(&stranger, None, None, "probe", &argv, false)
            .await
            .expect("an installed ungranted word is rendered before parsing");
        assert_eq!(
            outcome,
            CommandRunOutcome::Rendered {
                stdout: String::new(),
                stderr: "dekopon-shell: probe: nothing in probe is granted in this chat. `cap --list` shows what is.\n".to_owned(),
                status: 127,
            }
        );
    }
    assert!(broker.command_words(&stranger).is_empty());
    assert!(broker.command_word_help(&stranger).is_empty());
    assert!(audit_records(&audit, ("authorized.by", "broker-ungranted-word")).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_command_word_is_refused_without_running_anything() {
    let (broker, _) = TestBroker::cli_probe_upper("broker-unknown-word", ["caller"])
        .await
        .start(Leniency::Strict)
        .expect("broker starts");

    let error = broker
        .run_command(
            &session("caller", "provider-test"),
            None,
            None,
            "gh",
            &["gh".to_owned(), "pr".to_owned()],
            false,
        )
        .await
        .expect_err("no loaded provider declares this word");
    let dekopon_broker_host::BrokerHostError::UnknownCommandWord { word } = error else {
        panic!("the unknown word has a typed refusal");
    };
    assert_eq!(word, "gh");
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn a_command_word_renders_help_and_reads_the_piped_value_through_the_broker() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("cli-probe fixture loads");
    let (audit, _guard) = audit_capture();
    let (broker, _) = TestBroker::new(
        "broker-word-help",
        registry,
        probe_engine(
            &probe_policy("caller", "provider-test", "cli-probe.upper"),
            ["caller"],
        ),
        catalog([(
            "cli-probe.upper",
            set("cli-probe", ExecutionConstraints::default()),
        )]),
    )
    .start(Leniency::Strict)
    .expect("broker starts");
    let caller = session("caller", "provider-test");

    match broker
        .run_command(&caller, None, None, "probe", &["--help".to_owned()], false)
        .await
        .expect("the help page renders")
    {
        CommandRunOutcome::Rendered {
            stdout,
            stderr,
            status,
        } => {
            assert_eq!(status, 0);
            assert!(stdout.starts_with("Usage: probe <COMMAND>"), "{stdout}");
            assert!(stderr.is_empty(), "{stderr}");
        }
        other => panic!("expected a rendered help page, got {other:?}"),
    }

    let proposed = broker
        .run_command(
            &caller,
            None,
            None,
            "probe",
            &["upper".to_owned(), "-".to_owned()],
            true,
        )
        .await
        .expect("the piped value proposes");
    assert_eq!(
        proposed,
        CommandRunOutcome::Proposed {
            secret_use: None,
            capability: "cli-probe.upper".parse().expect("valid capability fixture"),
            input: json!({"text": "", "piped": true}),
        }
    );

    match broker
        .run_command(&caller, None, None, "probe", &["bogus".to_owned()], false)
        .await
        .expect("a usage error renders")
    {
        CommandRunOutcome::Rendered {
            stdout,
            stderr,
            status,
        } => {
            assert_eq!(status, 2);
            assert!(stdout.is_empty(), "{stdout}");
            assert!(
                stderr.starts_with("error: unrecognized subcommand 'bogus'"),
                "{stderr}"
            );
        }
        other => panic!("expected a rendered usage error, got {other:?}"),
    }
    assert!(
        audit_records(&audit, ("authorized.by", "broker-word-help")).is_empty(),
        "running a word decides nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spaces_request_forbid_stops_http_before_the_network() {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider");
    let server =
        LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let mappings = [
        (subject(SLACK_SUBJECT), principal("caller")),
        (
            subject("drn:slack:channel:t0123abc:c0123abc"),
            principal("space"),
        ),
    ];
    let world = PolicyWorld::new(
        [principal("caller"), principal("space")],
        [(
            "http-probe.fetch".parse().expect("capability"),
            "http-probe".parse().expect("provider"),
        )],
    )
    .expect("world")
    .with_subjects(mappings.clone());
    let policy = r#"@id("both") permit(principal, action, resource);
        @id("space-request") forbid(principal == Dekopon::Principal::"space", action == Dekopon::Action::"http-probe.fetch", resource) when { context has request };"#;
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-space-forbid",
        registry,
        PolicyEngine::new(policy, &world).expect("policy"),
        catalog([(
            "http-probe.fetch",
            set("http-probe", loopback_constraints(server.authority())),
        )]),
    )
    .with_identities(IdentityDirectory::new(mappings).expect("directory"))
    .build()
    .expect("broker");
    let claim = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject(SLACK_SUBJECT)).expect("one-form subject"),
        agent("provider-test"),
        dekopon_broker::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "slack".parse().expect("transport"),
            kind: dekopon_broker::ChatTransportKind::Slack,
            conversation: dekopon_broker::Conversation {
                kind: dekopon_broker::ConversationKind::Channel,
                container: Some("t0123abc".into()),
                id: "c0123abc".into(),
                thread: Some("1712345678.000100".into()),
            },
            trigger: dekopon_broker::Trigger::Message,
            delivery: None,
        },
    );
    let request = request(
        "space-forbid-request",
        "http-probe.fetch",
        json!({"uri": format!("http://{}/reply", server.authority()), "method": "GET"}),
    );
    let (host, _stdout) = std::os::unix::net::UnixStream::pair().expect("stdout");
    let result = broker
        .invoke(
            &service_context(GATEWAY),
            Some(&AttestorGrant { namespaces: None }),
            Some(&claim.bound_to(request.id.clone())),
            request,
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("accounted invocation");
    assert_ne!(
        result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    assert!(
        audit_records(&audit, ("invocation.id", "space-forbid-request"))
            .iter()
            .any(
                |record| record.field("decision.point") == Some("http.request")
                    && record.field("decision.allowed") == Some("false")
                    && record.field("policy.ids") == Some("both")
            )
    );
    assert!(server.recorded().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_space_only_policy_error_records_its_id() {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP provider");
    let server =
        LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let mappings = [
        (subject(SLACK_SUBJECT), principal("caller")),
        (
            subject("drn:slack:channel:t0123abc:c0123abc"),
            principal("space"),
        ),
    ];
    let world = PolicyWorld::new(
        [principal("caller"), principal("space")],
        [(
            "http-probe.fetch".parse().expect("capability"),
            "http-probe".parse().expect("provider"),
        )],
    )
    .expect("world")
    .with_subjects(mappings.clone());
    let policy = r#"@id("both") permit(principal, action, resource);
        @id("space-error") forbid(principal == Dekopon::Principal::"space", action == Dekopon::Action::"http-probe.fetch", resource) when { context has request } when { 9223372036854775807 + 1 > 0 };"#;
    let (audit, _guard) = audit_capture();
    let broker = TestBroker::new(
        "broker-space-error",
        registry,
        PolicyEngine::new(policy, &world).expect("policy"),
        catalog([(
            "http-probe.fetch",
            set("http-probe", loopback_constraints(server.authority())),
        )]),
    )
    .with_identities(IdentityDirectory::new(mappings).expect("directory"))
    .build()
    .expect("broker");
    let claim = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject(SLACK_SUBJECT)).expect("one-form subject"),
        agent("provider-test"),
        dekopon_broker::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "slack".parse().expect("transport"),
            kind: dekopon_broker::ChatTransportKind::Slack,
            conversation: dekopon_broker::Conversation {
                kind: dekopon_broker::ConversationKind::Channel,
                container: Some("t0123abc".into()),
                id: "c0123abc".into(),
                thread: Some("1712345678.000100".into()),
            },
            trigger: dekopon_broker::Trigger::Message,
            delivery: None,
        },
    );
    let request = request(
        "space-error-request",
        "http-probe.fetch",
        json!({"uri": format!("http://{}/reply", server.authority()), "method": "GET"}),
    );
    let (host, _stdout) = std::os::unix::net::UnixStream::pair().expect("stdout");
    broker
        .invoke(
            &service_context(GATEWAY),
            Some(&AttestorGrant { namespaces: None }),
            Some(&claim.bound_to(request.id.clone())),
            request,
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("accounted invocation");
    let error_ids = audit_records(&audit, ("invocation.id", "space-error-request"))
        .into_iter()
        .filter(|record| record.field("decision.point") == Some("http.request"))
        .map(|record| record.field("policy.error_ids").map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(error_ids, [Some("space-error".to_owned())]);
}
