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
    InvocationOutcome, StorageAccess, StorageConstraints, StorageInterface, StorageScope,
};
use dekopon_core::{Actor, AgentId, InvocationId, PrincipalId, Subject, TransportId};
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
            transport: "example-slack".parse::<TransportId>().expect("transport"),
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

const READ: &str = "storage-probe.read-note";
const WRITE: &str = "storage-probe.write-note";

async fn probe_broker(temporary: &tempfile::TempDir, fence: &str, access: StorageAccess) -> Broker {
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
    .expect("world")
    .with_action_groups([("ops:checks".into(), [READ.parse().unwrap()].into())].into());
    let policy = PolicyEngine::new(
        &[
            r#"@id("probe-prompt")
            permit(principal == Dekopon::Principal::"maintainer",
                   action == Dekopon::Action::"agent.prompt",
                   resource == Dekopon::Agent::"reviewer")
            when { context.via == "gateway" };
            @id("probe-storage")
            permit(principal == Dekopon::Principal::"maintainer",
                   action in Dekopon::Action::"storage-probe:*",
                   resource == Dekopon::Provider::"storage-probe")
            when { context.via == "gateway" && context.agent == "reviewer" };"#,
            fence,
        ]
        .join("\n"),
        &world,
    )
    .expect("policy permits the write in an ordinary message");
    let constraints = ConstraintCatalog::new([READ, WRITE].map(|id| {
        (
            id.parse().expect("capability"),
            ConstraintSet {
                egress_profile: None,
                provider: "storage-probe".parse().expect("provider"),
                constraints: dekopon_capability::ExecutionConstraints {
                    storage: Some(StorageConstraints {
                        isolation: Default::default(),
                        interface: StorageInterface::DurableFiles,
                        access,
                        scope: StorageScope::SharedConversation,
                        retention: Default::default(),
                        namespace: None,
                    }),
                    ..Default::default()
                },
            },
        )
    }))
    .expect("catalog");
    Broker::new(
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
    .expect("broker")
}

#[tokio::test(flavor = "multi_thread")]
async fn cedar_fences_probe_commands_and_storage_enforces_the_granted_access() {
    const FENCE: &str = r#"@id("probe-commands")
        forbid(principal, action, resource)
        when { context has startedBy && context.startedBy == "probe" }
        unless {
            action in Dekopon::Action::"ops:checks" ||
            action == Dekopon::Action::"agent.prompt" ||
            action == Dekopon::Action::"secret.use"
        };"#;
    for (fence, access, outcome, error) in [
        (
            FENCE,
            StorageAccess::ReadWrite,
            InvocationOutcome::Denied,
            Some("policy-denied"),
        ),
        (
            "",
            StorageAccess::ReadWrite,
            InvocationOutcome::Succeeded,
            None,
        ),
        (
            "",
            StorageAccess::ReadOnly,
            InvocationOutcome::Failed,
            Some("storage-io"),
        ),
    ] {
        let temporary = tempfile::tempdir().expect("tempdir");
        let (audit, _guard) = audit_capture();
        let broker = probe_broker(&temporary, fence, access).await;
        let mut probe = claim();
        probe.scope.as_mut().expect("chat scope").trigger = dekopon_broker::Trigger::Probe;

        for (session, can_write) in [(&claim(), true), (&probe, fence.is_empty())] {
            let (capabilities, _, _) = broker
                .session_surface(&gateway(), Some(&attestor_grant()), Some(session))
                .ok()
                .expect("authorized chat session");
            let listed = |id| {
                capabilities
                    .iter()
                    .any(|entry| entry.capability.id.as_str() == id)
            };
            assert!(listed(READ));
            assert_eq!(listed(WRITE), can_write);
        }
        let saved = if outcome == InvocationOutcome::Succeeded {
            "saved"
        } else {
            "empty"
        };
        for (invocation, capability, input, expected, code, stdout) in [
            (
                "before",
                READ,
                json!({}),
                InvocationOutcome::Succeeded,
                None,
                "empty",
            ),
            (
                WRITE,
                WRITE,
                json!({"text":"saved"}),
                outcome,
                error,
                if outcome == InvocationOutcome::Succeeded {
                    "written\n"
                } else {
                    ""
                },
            ),
            (
                "after",
                READ,
                json!({}),
                InvocationOutcome::Succeeded,
                None,
                saved,
            ),
        ] {
            let id = invocation.parse::<InvocationId>().expect("invocation");
            let (host, mut output) = std::os::unix::net::UnixStream::pair().unwrap();
            let result = broker
                .invoke(
                    &gateway(),
                    Some(&attestor_grant()),
                    Some(&probe.clone().bound_to(id.clone())),
                    InvocationRequest {
                        id,
                        capability: capability.parse().expect("capability"),
                        trace_parent: TRACE_PARENT.parse().expect("traceparent"),
                        input,
                        memory: None,
                        secret_use: None,
                    },
                    dekopon_broker_host::asset::AssetInputs {
                        streams: Some(dekopon_broker_host::Streams {
                            stdin: None,
                            stdout: host.into(),
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("accounted invocation")
                .result;
            assert_eq!(result.outcome, expected, "{result:?}");
            assert_eq!(result.error.as_deref(), code, "{result:?}");
            let mut text = String::new();
            std::io::Read::read_to_string(&mut output, &mut text).unwrap();
            assert_eq!(text, stdout);
        }
        if !fence.is_empty() {
            assert!(
                audit_records(&audit, ("invocation.id", WRITE))
                    .iter()
                    .any(
                        |record| record.field("audit.event") == Some("broker.decision")
                            && record.field("decision.allowed") == Some("false")
                            && record.field("decision.reason") == Some("policy-denied")
                    )
            );
        }
    }
}
