#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use dekopon_broker::{
    Attestation, AttestorGrant, Broker, BrokerLimits, ChatScopeClaim, ChatTransportKind,
    ConstraintCatalog, ConstraintSet, Conversation, ConversationKind, IdentityDirectory,
    PolicyEngine, PolicyWorld,
};

use super::{audit_capture, audit_records};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_broker_protocol::InvocationRequest;
use dekopon_capability::{
    EffectKind, InvocationOutcome, StorageAccess, StorageConstraints, StorageInterface,
    StorageScope,
};
use dekopon_core::{Actor, AgentId, InvocationId, PrincipalId, RiskLevel, Subject, TransportId};
use dekopon_storage_host::{StorageHost, StorageLimits};
use dekopon_test_support::provider_fixture;
use serde_json::json;

const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

fn gateway() -> dekopon_broker::AuthenticatedContext {
    dekopon_broker::AuthenticatedContext::new(
        "gateway".parse().expect("principal"),
        Actor::Service {
            principal: "gateway".parse().expect("principal"),
        },
    )
    .expect("context")
}

fn claim() -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz"
                .parse::<Subject>()
                .expect("subject"),
        )
        .expect("one-form subject"),
        "reviewer".parse::<AgentId>().expect("agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse::<TransportId>().expect("transport"),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    )
}

fn attestor_grant() -> AttestorGrant {
    AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_probe_is_neither_shown_nor_granted_a_write() {
    let temporary = tempfile::tempdir().expect("tempdir");
    let directory = temporary.path().canonicalize().expect("canonical tempdir");
    let root = directory.join("provider-storage");
    let storage = StorageHost::open(&root, StorageLimits::default()).expect("storage host");
    let registry = BrokerProviderRegistry::load_with_storage(
        [provider_fixture("storage-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .expect("checked storage provider loads");
    let world = PolicyWorld::new(
        [
            "gateway".parse::<PrincipalId>().expect("gateway"),
            "maintainer".parse().expect("maintainer"),
        ],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("world");
    let policy = PolicyEngine::new(
        r#"@id("probe-prompt")
            permit(principal == Dekopon::Principal::"maintainer",
                   action == Dekopon::Action::"agent.prompt",
                   resource == Dekopon::Agent::"reviewer")
            when { context.via == "gateway" };
            @id("probe-storage-write")
            permit(principal == Dekopon::Principal::"maintainer",
                   action == Dekopon::Action::"storage-probe.run",
                   resource == Dekopon::Provider::"storage-probe")
            when { context.via == "gateway" && context.agent == "reviewer" };"#,
        &world,
    )
    .expect("policy permits the write in an ordinary message");
    let constraints = ConstraintCatalog::new([(
        "storage-probe.run".parse().expect("capability"),
        ConstraintSet {
            egress_profile: None,
            provider: "storage-probe".parse().expect("provider"),
            effect: EffectKind::LocalWrite,
            risk: RiskLevel::Medium,
            constraints: dekopon_capability::ExecutionConstraints {
                storage: Some(StorageConstraints {
                    isolation: Default::default(),
                    interface: StorageInterface::DurableFiles,
                    access: StorageAccess::ReadWrite,
                    scope: StorageScope::SharedConversation,
                    retention: Default::default(),
                    namespace: None,
                }),
                ..Default::default()
            },
        },
    )])
    .expect("catalog");
    let (audit, _guard) = audit_capture();
    let broker = Broker::new(
        registry,
        "broker".parse().expect("broker"),
        policy,
        constraints,
        IdentityDirectory::new([(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            "maintainer".parse().expect("principal"),
        )])
        .expect("identities"),
        BrokerLimits::default(),
    )
    .expect("broker");
    let mut probe = claim();
    probe.scope.as_mut().expect("chat scope").trigger = dekopon_broker::Trigger::Probe;

    let (capabilities, words, _help) = broker
        .capability_surface(&gateway(), Some(&attestor_grant()), Some(&probe))
        .expect("a probe is an authorized chat session");
    assert!(
        capabilities
            .iter()
            .all(|entry| entry.capability.id.as_str() != "storage-probe.run")
    );
    assert!(!words.iter().any(|word| word == "storageprobe"));

    let id = "probe-write".parse::<InvocationId>().expect("invocation");
    let result = broker
        .invoke(
            &gateway(),
            Some(&attestor_grant()),
            Some(&probe.bound_to(id.clone())),
            InvocationRequest {
                id: id.clone(),
                capability: "storage-probe.run".parse().expect("capability"),
                trace_parent: TRACE_PARENT.parse().expect("traceparent"),
                input: json!({"mode": "quota-denial"}),
                memory: None,
                secret_use: None,
            },
            Default::default(),
        )
        .await
        .expect("the refusal is accounted");
    assert_eq!(result.result.outcome, InvocationOutcome::Denied);
    assert_eq!(result.result.error.as_deref(), Some("probe-write"));
    assert!(
        audit_records(&audit, ("invocation.id", "probe-write"))
            .iter()
            .any(
                |record| record.field("audit.event") == Some("broker.decision")
                    && record.field("decision.allowed") == Some("false")
                    && record.field("decision.reason") == Some("probe-write")
            ),
        "the exact probe-write refusal must be audited"
    );
}
