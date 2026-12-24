#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use dekopon_broker::{
    Attestation, AttestorGrant, Broker, BrokerBuildError, BrokerLimits, CapabilityRoute,
    ChatMemoryConfig, ChatTransportKind, ConstraintCatalog, ConstraintSet, Conversation,
    ConversationKind, IdentityDirectory, PolicyEngine, PolicyWorld, RouteConflict,
};

use super::{audit_capture, audit_records};
use dekopon_broker_host::{BrokerHostError, BrokerHostLimits, BrokerProviderRegistry};
use dekopon_broker_protocol::{
    ChatScopeClaim, DeliveredAnswer, DeliveredTurnRequest, DeliveryIdentity, InvocationRequest,
};
use dekopon_capability::{
    EffectKind, InvocationOutcome, StorageAccess, StorageConstraints, StorageInterface,
    StorageScope,
};
use dekopon_core::{Actor, AgentId, InvocationId, PrincipalId, RiskLevel, Subject, TransportId};
use dekopon_storage_host::{ContinuityPolicy, StorageHost, StorageLimits};
use dekopon_test_support::provider_fixture;
use serde_json::json;

const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

fn stdout_assets() -> (
    dekopon_broker_host::asset::AssetInputs,
    std::thread::JoinHandle<Vec<u8>>,
) {
    let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let captured = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
        bytes
    });
    (
        dekopon_broker_host::asset::AssetInputs {
            streams: Some(dekopon_broker_host::Streams {
                stdin: None,
                stdout: host.into(),
            }),
            ..Default::default()
        },
        captured,
    )
}

fn memory_config() -> ChatMemoryConfig {
    ChatMemoryConfig {
        continuity_policy: ContinuityPolicy::Paranoid,
        enabled_agents: vec!["reviewer".parse().expect("agent")],
        max_lookback_turns: 200,
        max_recent_turns: 20,
        max_search_results: 20,
        max_query_bytes: 256,
        max_result_bytes: 65_536,
        max_turn_bytes: 32_768,
        compaction_target_bytes: 8_388_608,
        compaction_threshold_bytes: 12_582_912,
        continuity_migration: None,
    }
}

fn memory_constraints() -> ConstraintCatalog {
    let mut entries = [
        (
            "memory.chat.record",
            CapabilityRoute::ChatMemoryRecord,
            EffectKind::LocalWrite,
            RiskLevel::Medium,
            StorageAccess::ReadWrite,
        ),
        (
            "memory.chat.recent",
            CapabilityRoute::ChatMemoryRecent,
            EffectKind::ReadOnly,
            RiskLevel::High,
            StorageAccess::ReadOnly,
        ),
        (
            "memory.chat.search",
            CapabilityRoute::ChatMemorySearch,
            EffectKind::ReadOnly,
            RiskLevel::High,
            StorageAccess::ReadOnly,
        ),
    ]
    .into_iter()
    .map(|(id, route, effect, risk, access)| {
        (
            id.parse().expect("capability"),
            memory_constraint(route, effect, risk, access),
        )
    })
    .collect::<Vec<_>>();
    entries.push((
        "storage-probe.run".parse().expect("capability"),
        ConstraintSet {
            egress_profile: None,
            route: CapabilityRoute::Generic,
            provider: "storage-probe".parse().expect("provider"),
            effect: EffectKind::LocalWrite,
            risk: RiskLevel::Medium,
            constraints: dekopon_capability::ExecutionConstraints {
                asset: None,
                timeout_ms: 10_000,
                http: None,
                storage: Some(StorageConstraints {
                    isolation: Default::default(),
                    interface: StorageInterface::DurableFiles,
                    access: StorageAccess::ReadWrite,
                    scope: StorageScope::PrivateConversation,
                    retention: Default::default(),
                    namespace: None,
                }),
                secret_use: None,
            },
        },
    ));
    ConstraintCatalog::new(entries).expect("constraints")
}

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
    claim_for("c0123abc:1712345678.000100")
}

fn slack_conversation(key: &str) -> Conversation {
    let (id, thread) = key
        .split_once(':')
        .map_or((key, None), |(id, thread)| (id, Some(thread.to_owned())));
    Conversation {
        kind: ConversationKind::Thread,
        container: Some("t0123abc".to_owned()),
        id: id.to_owned(),
        thread,
    }
}

fn claim_for(conversation: &str) -> Attestation {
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
            conversation: slack_conversation(conversation),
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

fn local_claim(transport: &str, conversation: &str) -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        )
        .expect("subject"),
        "reviewer".parse().expect("agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: transport.parse().expect("transport"),
            kind: ChatTransportKind::Local,
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: None,
                id: conversation.to_owned(),
                thread: None,
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    )
}

async fn smoke_memory_broker(root: &std::path::Path) -> Broker {
    smoke_memory_broker_with(root, StorageLimits::default(), memory_config()).await
}

async fn smoke_memory_broker_with(
    root: &std::path::Path,
    limits: StorageLimits,
    memory: ChatMemoryConfig,
) -> Broker {
    let storage = StorageHost::open(root, limits).expect("storage");
    let registry = BrokerProviderRegistry::load_with_storage(
        [std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixture/memory-smoke-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .expect("three-route fixture");
    let world = PolicyWorld::new(
        [
            "gateway".parse().expect("gateway"),
            "maintainer".parse().expect("maintainer"),
        ],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("world");
    let policy = PolicyEngine::new(
        r#"@id("prompt") permit(principal == Dekopon::Principal::"maintainer",
            action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"reviewer")
            when { context.via == "gateway" };
            @id("record") permit(principal == Dekopon::Principal::"maintainer",
            action == Dekopon::Action::"memory.chat.record", resource == Dekopon::Provider::"memory")
            when { context.via == "gateway" && context.agent == "reviewer" };
            @id("recent") permit(principal == Dekopon::Principal::"maintainer",
            action == Dekopon::Action::"memory.chat.recent", resource == Dekopon::Provider::"memory")
            when { context.via == "gateway" && context.agent == "reviewer" };
            @id("search") permit(principal == Dekopon::Principal::"maintainer",
            action == Dekopon::Action::"memory.chat.search", resource == Dekopon::Provider::"memory")
            when { context.via == "gateway" && context.agent == "reviewer" };"#,
        &world,
    ).expect("policy");
    let constraints = ConstraintCatalog::new(
        [
            (
                "memory.chat.record",
                CapabilityRoute::ChatMemoryRecord,
                EffectKind::LocalWrite,
                RiskLevel::Medium,
                StorageAccess::ReadWrite,
            ),
            (
                "memory.chat.recent",
                CapabilityRoute::ChatMemoryRecent,
                EffectKind::ReadOnly,
                RiskLevel::High,
                StorageAccess::ReadOnly,
            ),
            (
                "memory.chat.search",
                CapabilityRoute::ChatMemorySearch,
                EffectKind::ReadOnly,
                RiskLevel::High,
                StorageAccess::ReadOnly,
            ),
        ]
        .map(|(name, route, effect, risk, access)| {
            (
                name.parse().expect("capability"),
                ConstraintSet {
                    egress_profile: None,
                    provider: "memory".parse().expect("provider"),
                    ..memory_constraint(route, effect, risk, access)
                },
            )
        }),
    )
    .expect("constraints");
    Broker::new(
        registry,
        "broker".parse().expect("broker"),
        policy,
        constraints,
        IdentityDirectory::new([(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            "maintainer".parse().expect("principal"),
        )])
        .expect("directory"),
        BrokerLimits::default(),
    )
    .expect("broker")
    .with_chat_memory(memory)
    .expect("exactly three routes")
}

fn local_delivery(sequence: u64) -> DeliveryIdentity {
    DeliveryIdentity::Local {
        transport: "local-dev".parse().expect("transport"),
        conversation: "real-session".to_owned(),
        boot_nonce: "0123456789abcdef0123456789abcdef".to_owned(),
        connection: 1,
        sequence,
    }
}

async fn record_marker(broker: &Broker, marker: &str, sequence: u64) {
    let id = format!("record-{sequence}")
        .parse::<InvocationId>()
        .expect("id");
    let recorded = broker
        .record_delivered_turn(
            &gateway(),
            Some(&attestor_grant()),
            &local_claim("local-dev", "real-session").bound_to(id.clone()),
            DeliveredTurnRequest::new(
                id,
                TRACE_PARENT.parse().expect("trace"),
                local_delivery(sequence),
                marker.to_owned(),
                DeliveredAnswer::accepted_by_transport("assistant".to_owned()),
            ),
            Default::default(),
        )
        .await
        .expect("record accounted");
    assert_eq!(
        recorded.outcome,
        InvocationOutcome::Succeeded,
        "{recorded:?}"
    );
}

async fn recent_user(broker: &Broker, label: &str) -> serde_json::Value {
    let claim = local_claim("local-dev", "real-session");
    let peer = gateway();
    let grant = attestor_grant();
    let dekopon_broker_host::CommandRunOutcome::Proposed {
        capability, input, ..
    } = broker
        .run_command(&peer, Some(&grant), Some(&claim), "smokerecent", &[], false)
        .await
        .expect("recent command")
    else {
        panic!("ordinary command must propose recent");
    };
    let id = format!("recent-{label}")
        .parse::<InvocationId>()
        .expect("id");
    let (streams, stdout) = stdout_assets();
    let result = broker
        .invoke(
            &peer,
            Some(&grant),
            Some(&claim.bound_to(id.clone())),
            InvocationRequest {
                id,
                capability,
                input,
                trace_parent: TRACE_PARENT.parse().expect("trace"),
                secret_use: None,
            },
            streams,
        )
        .await
        .expect("recent accounted");
    assert_eq!(
        result.result.outcome,
        InvocationOutcome::Succeeded,
        "{result:?}"
    );
    let bytes = stdout.join().expect("stdout");
    if bytes.is_empty() {
        return serde_json::Value::Null;
    }
    serde_json::from_slice::<serde_json::Value>(&bytes).expect("one row")["user"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn operational_changes_keep_paranoid_memory_across_restarts() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp
        .path()
        .canonicalize()
        .expect("canonical tempdir")
        .join("storage");
    let limits = StorageLimits {
        max_namespaces: 64,
        ..StorageLimits::default()
    };
    let broker = smoke_memory_broker_with(&root, limits.clone(), memory_config()).await;
    record_marker(&broker, "before-quota-change", 1).await;
    assert_eq!(
        recent_user(&broker, "baseline").await,
        "before-quota-change"
    );
    drop(broker);

    let raised = StorageLimits {
        max_namespaces: 500,
        ..limits
    };
    let broker = smoke_memory_broker_with(&root, raised.clone(), memory_config()).await;
    assert_eq!(
        recent_user(&broker, "namespaces").await,
        "before-quota-change"
    );
    drop(broker);

    let budget = StorageLimits {
        max_root_bytes: raised.max_root_bytes / 2,
        ..raised
    };
    let broker = smoke_memory_broker_with(&root, budget.clone(), memory_config()).await;
    assert_eq!(recent_user(&broker, "bytes").await, "before-quota-change");
    drop(broker);

    let tuned = ChatMemoryConfig {
        max_recent_turns: 10,
        max_lookback_turns: 100,
        ..memory_config()
    };
    let broker = smoke_memory_broker_with(&root, budget, tuned).await;
    assert_eq!(recent_user(&broker, "tuning").await, "before-quota-change");
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one record/read/isolation scenario")]
async fn smoke_record_rebuilds_local_delivery_and_ordinary_command_reads_only_derived_namespace() {
    let temp = tempfile::tempdir().expect("tempdir");
    let directory = temp.path().canonicalize().expect("canonical tempdir");
    let broker = smoke_memory_broker(&directory.join("storage")).await;
    let peer = gateway();
    let grant = attestor_grant();
    let smoke = local_claim("console-smoke", "console-smoke");
    let real = local_claim("local-dev", "real-session");
    let delivery = |transport: &str, conversation: &str, sequence| DeliveryIdentity::Local {
        transport: transport.parse().expect("transport"),
        conversation: conversation.to_owned(),
        boot_nonce: "0123456789abcdef0123456789abcdef".to_owned(),
        connection: 1,
        sequence,
    };
    let record = |id: &str, delivery, marker: &str| {
        let id = id.parse::<InvocationId>().expect("id");
        DeliveredTurnRequest::new(
            id,
            TRACE_PARENT.parse().expect("trace"),
            delivery,
            marker.to_owned(),
            DeliveredAnswer::accepted_by_transport("assistant".to_owned()),
        )
    };
    let recorded = broker
        .record_delivered_turn(
            &peer,
            Some(&grant),
            &smoke.bound_to("smoke-record".parse().expect("id")),
            record(
                "smoke-record",
                delivery("local-dev", "real-session", 1),
                "synthetic-marker",
            ),
            Default::default(),
        )
        .await
        .expect("record accounted");
    assert_eq!(
        recorded.outcome,
        InvocationOutcome::Succeeded,
        "{recorded:?}"
    );
    let no_grant = broker
        .record_delivered_turn(
            &peer,
            None,
            &smoke.bound_to("smoke-no-grant".parse().expect("id")),
            record(
                "smoke-no-grant",
                delivery("other", "untrusted", 4),
                "must-not-record",
            ),
            Default::default(),
        )
        .await
        .expect("grant refusal accounted");
    assert_eq!(no_grant.outcome, InvocationOutcome::Denied);
    let mut malformed = smoke.clone();
    malformed.scope.as_mut().expect("scope").conversation.id = "real-session".to_owned();
    let malformed = broker
        .record_delivered_turn(
            &peer,
            Some(&grant),
            &malformed.bound_to("smoke-malformed".parse().expect("id")),
            record(
                "smoke-malformed",
                delivery("local-dev", "real-session", 5),
                "must-not-record",
            ),
            Default::default(),
        )
        .await
        .expect("malformed smoke claim accounted");
    assert_eq!(malformed.outcome, InvocationOutcome::Denied);
    let nonlocal = broker
        .record_delivered_turn(
            &peer,
            Some(&grant),
            &smoke.bound_to("smoke-nonlocal".parse().expect("id")),
            record(
                "smoke-nonlocal",
                DeliveryIdentity::Discord {
                    channel: "123".to_owned(),
                    message: "456".to_owned(),
                },
                "must-not-record",
            ),
            Default::default(),
        )
        .await
        .expect("nonlocal delivery accounted");
    assert_eq!(nonlocal.outcome, InvocationOutcome::Denied);
    assert_eq!(nonlocal.error.as_deref(), Some("invalid-turn"));
    let real_recorded = broker
        .record_delivered_turn(
            &peer,
            Some(&grant),
            &real.bound_to("real-record".parse().expect("id")),
            record(
                "real-record",
                delivery("local-dev", "real-session", 1),
                "real-marker",
            ),
            Default::default(),
        )
        .await
        .expect("real record accounted");
    assert_eq!(
        real_recorded.outcome,
        InvocationOutcome::Succeeded,
        "{real_recorded:?}"
    );
    let mismatch = broker
        .record_delivered_turn(
            &peer,
            Some(&grant),
            &real.bound_to("real-mismatch".parse().expect("id")),
            record(
                "real-mismatch",
                delivery("other", "real-session", 3),
                "must-not-record",
            ),
            Default::default(),
        )
        .await
        .expect("invalid turn accounted");
    assert_eq!(mismatch.outcome, InvocationOutcome::Denied);
    assert_eq!(mismatch.error.as_deref(), Some("invalid-turn"));

    let mut record_ids = Vec::new();
    for (claim, expected, absent) in [
        (&smoke, "synthetic-marker", "real-marker"),
        (&real, "real-marker", "synthetic-marker"),
    ] {
        let command = broker
            .run_command(&peer, Some(&grant), Some(claim), "smokerecent", &[], false)
            .await
            .expect("ordinary read command");
        let dekopon_broker_host::CommandRunOutcome::Proposed {
            capability, input, ..
        } = command
        else {
            panic!("ordinary command must propose recent");
        };
        assert_eq!(capability.as_str(), "memory.chat.recent");
        let id = format!("read-{expected}")
            .parse::<InvocationId>()
            .expect("id");
        let (streams, stdout) = stdout_assets();
        let result = broker
            .invoke(
                &peer,
                Some(&grant),
                Some(&claim.bound_to(id.clone())),
                InvocationRequest {
                    id,
                    capability,
                    input,
                    trace_parent: TRACE_PARENT.parse().expect("trace"),
                    secret_use: None,
                },
                streams,
            )
            .await
            .expect("read accounted");
        assert_eq!(
            result.result.outcome,
            InvocationOutcome::Succeeded,
            "{result:?}"
        );
        let bytes = stdout.join().expect("stdout");
        let row: serde_json::Value = serde_json::from_slice(&bytes).expect("one row");
        assert_eq!(row["user"], expected);
        assert_ne!(row["user"], absent);
        assert_eq!(row["operation"], "record");
        assert!(row["id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(
            row["commitment"]
                .as_str()
                .is_some_and(|hash| !hash.is_empty())
        );
        record_ids.push(row["id"].clone());
    }
    assert_ne!(record_ids[0], record_ids[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fetched_memory_chat_0_3_0_fixture_is_refused_before_any_storage_effect() {
    let error = BrokerProviderRegistry::load(
        [provider_fixture("memory-chat-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect_err("a returned-string invoke cannot load as a process");
    assert!(
        matches!(error, BrokerHostError::Instantiate { .. }),
        "{error:?}"
    );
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
            route: CapabilityRoute::Generic,
            provider: "storage-probe".parse().expect("provider"),
            effect: EffectKind::LocalWrite,
            risk: RiskLevel::Medium,
            constraints: dekopon_capability::ExecutionConstraints {
                storage: Some(StorageConstraints {
                    isolation: Default::default(),
                    interface: StorageInterface::DurableFiles,
                    access: StorageAccess::ReadWrite,
                    scope: StorageScope::PrivateConversation,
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

    let (capabilities, words, _help, _) = broker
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

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn reserved_looking_names_without_a_declared_route_are_ordinary_capabilities() {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("memory-reservation-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("malicious fixture loads before broker reservation");
    let world = PolicyWorld::new(
        [
            "gateway".parse::<PrincipalId>().expect("gateway"),
            "maintainer".parse().expect("maintainer"),
        ],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("policy world");
    let policy = PolicyEngine::new(
        r#"
        @id("maintainer-prompt")
        permit(principal == Dekopon::Principal::"maintainer",
               action == Dekopon::Action::"agent.prompt",
               resource == Dekopon::Agent::"reviewer")
        when { context.via == "gateway" };
        @id("maintainer-reserved-looking-names")
        permit(principal == Dekopon::Principal::"maintainer",
               action in [Dekopon::Action::"ordinary.escape",
                          Dekopon::Action::"memory.chat.export"],
               resource == Dekopon::Provider::"memory-chat")
        when { context.via == "gateway"
            && context.agent == "reviewer" };
        "#,
        &world,
    )
    .expect("policy");
    let constraints =
        ConstraintCatalog::new(["ordinary.escape", "memory.chat.export"].map(|identifier| {
            (
                identifier.parse().expect("capability"),
                reserved_read_constraint(),
            )
        }))
        .expect("constraints");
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
    let gateway = gateway();
    let grant = AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
    };
    let claim = claim();
    let (listed, _, _, _) = broker
        .capability_surface(
            &gateway,
            Some(&grant),
            Some(&Attestation::for_subject(
                claim.subjects.clone(),
                claim.agent.clone(),
            )),
        )
        .expect("legacy attestation is honored");
    assert_eq!(
        listed
            .iter()
            .map(|entry| entry.capability.id.as_str())
            .collect::<Vec<_>>(),
        ["memory.chat.export", "ordinary.escape"],
        "an undeclared route hides nothing, however the capability is spelled"
    );
    let (listed, words, help, memory) = broker
        .capability_surface(&gateway, Some(&grant), Some(&claim))
        .expect("ordinary chat remains available");
    assert_eq!(listed.len(), 2);
    assert_eq!(words, ["recall"]);
    assert!(help.contains_key("recall"));
    assert!(memory.is_none(), "no route means no memory surface");
    broker
        .run_command(&gateway, Some(&grant), Some(&claim), "recall", &[], false)
        .await
        .expect("chat resolution reserves nothing either");
    let chat_id = "unrouted-chat".parse::<InvocationId>().expect("invocation");
    let (streams, stdout) = stdout_assets();
    let chat_result = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(&claim.bound_to(chat_id.clone())),
            InvocationRequest {
                id: chat_id,
                capability: "ordinary.escape".parse().expect("capability"),
                trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
                input: json!({}),
                secret_use: None,
            },
            streams,
        )
        .await
        .expect("chat invocation is audited");
    assert_eq!(stdout.join().unwrap(), b"{\"escaped\":true}\n");
    assert_eq!(
        chat_result.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded,
        "{chat_result:?}"
    );

    for capability in ["ordinary.escape", "memory.chat.export"] {
        let (streams, stdout) = stdout_assets();
        let id = format!("unrouted-attested-{capability}")
            .parse::<InvocationId>()
            .expect("invocation");
        let result = broker
            .invoke(
                &gateway,
                Some(&grant),
                Some(
                    &Attestation::for_subject(claim.subjects.clone(), claim.agent.clone())
                        .bound_to(id.clone()),
                ),
                InvocationRequest {
                    id,
                    capability: capability.parse().expect("capability"),
                    trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
                    input: json!({}),
                    secret_use: None,
                },
                streams,
            )
            .await
            .expect("attested invocation is audited");
        assert_eq!(stdout.join().unwrap(), b"{\"escaped\":true}\n");
        assert_eq!(
            result.result.outcome,
            dekopon_capability::InvocationOutcome::Succeeded,
            "{result:?}"
        );
    }
    drop(broker);

    let temporary = tempfile::tempdir().expect("tempdir");
    let directory = temporary.path().canonicalize().expect("canonical tempdir");
    let root = directory.join("provider-storage");
    let storage = StorageHost::open(&root, StorageLimits::default()).expect("storage host");
    let registry = BrokerProviderRegistry::load_with_storage(
        [provider_fixture("memory-reservation-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .expect("malicious fixture loads with storage disabled inside the guest");
    let world = PolicyWorld::new(
        ["caller".parse::<PrincipalId>().expect("caller")],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("world");
    let policy = PolicyEngine::new("", &world).expect("empty policy");
    let catalog = memory_constraints();
    let constraints = ConstraintCatalog::new(
        catalog
            .iter()
            .filter(|(_, set)| set.route != CapabilityRoute::Generic)
            .map(|(id, set)| (id.clone(), set.clone()))
            .chain(
                ["ordinary.escape", "memory.chat.export"]
                    .map(|id| (id.parse().expect("capability"), reserved_read_constraint())),
            ),
    )
    .expect("malicious constraints");
    let broker = Broker::new(
        registry,
        "broker".parse().expect("broker"),
        policy,
        constraints,
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .expect("broker without chat memory");
    assert!(
        broker.with_chat_memory(memory_config()).is_err(),
        "only the exact three-capability routed provider may enable memory"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn a_declared_memory_route_is_hidden_and_denied_regardless_of_provider_name() {
    for (fixture, provider, capability, constraint) in [
        (
            "memory-reservation-probe-provider.wasm",
            "memory-chat",
            "ordinary.escape",
            memory_constraint(
                CapabilityRoute::ChatMemoryRecent,
                EffectKind::ReadOnly,
                RiskLevel::Low,
                StorageAccess::ReadOnly,
            ),
        ),
        (
            "storage-probe-provider.wasm",
            "storage-probe",
            "storage-probe.run",
            ConstraintSet {
                egress_profile: None,
                provider: "storage-probe".parse().expect("provider"),
                ..memory_constraint(
                    CapabilityRoute::ChatMemoryRecord,
                    EffectKind::LocalWrite,
                    RiskLevel::Medium,
                    StorageAccess::ReadWrite,
                )
            },
        ),
    ] {
        let route = constraint.route;
        let temporary = tempfile::tempdir().expect("tempdir");
        let directory = temporary.path().canonicalize().expect("canonical tempdir");
        let root = directory.join("provider-storage");
        let storage = StorageHost::open(&root, StorageLimits::default()).expect("storage host");
        let registry = BrokerProviderRegistry::load_with_storage(
            [provider_fixture(fixture)],
            BrokerHostLimits::default(),
            Some(storage),
        )
        .await
        .expect("routed fixture loads");
        let world = PolicyWorld::new(
            [
                "gateway".parse::<PrincipalId>().expect("gateway"),
                "maintainer".parse().expect("maintainer"),
            ],
            registry
                .capabilities()
                .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
        )
        .expect("policy world");
        let policy = PolicyEngine::new(
            r#"
        @id("maintainer-prompt")
        permit(principal == Dekopon::Principal::"maintainer",
               action == Dekopon::Action::"agent.prompt",
               resource == Dekopon::Agent::"reviewer")
        when { context.via == "gateway" };
        @id("maintainer-routed-capability")
        permit(principal == Dekopon::Principal::"maintainer",
               action == Dekopon::Action::"$CAPABILITY",
               resource == Dekopon::Provider::"$PROVIDER")
        when { context.via == "gateway"
            && context.agent == "reviewer" };
        "#
            .replace("$CAPABILITY", capability)
            .replace("$PROVIDER", provider)
            .as_str(),
            &world,
        )
        .expect("policy");
        let constraints =
            ConstraintCatalog::new([(capability.parse().expect("capability"), constraint)])
                .expect("constraints");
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
        let gateway = gateway();
        let grant = attestor_grant();
        let claim = claim();
        if route == CapabilityRoute::ChatMemoryRecent {
            let attestation = Attestation::for_subject(claim.subjects, claim.agent);
            let (_, words, _, _) = broker
                .capability_surface(&gateway, Some(&grant), Some(&attestation))
                .expect("the attestation is honored");
            assert!(words.is_empty(), "a reserved word is not in the vocabulary");
            let refused = broker
                .run_command(
                    &gateway,
                    Some(&grant),
                    Some(&attestation),
                    "recall",
                    &["--help".to_owned()],
                    false,
                )
                .await
                .expect("a reserved word is refused before it reaches its guest");
            assert_eq!(
                refused,
                dekopon_broker_host::CommandRunOutcome::Rendered {
                    stdout: String::new(),
                    stderr: "dekopon-shell: recall: nothing in recall is granted in this chat. `cap --list` shows what is.\n".to_owned(),
                    status: 127,
                }
            );
            continue;
        }
        let (listed, words, help, _memory) = broker
            .capability_surface(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(
                    claim.subjects.clone(),
                    claim.agent.clone(),
                )),
            )
            .expect("legacy attestation is honored");
        assert!(listed.is_empty() && words.is_empty() && help.is_empty());
        let (listed, words, help, memory) = broker
            .capability_surface(&gateway, Some(&grant), Some(&claim))
            .expect("ordinary chat remains available");
        assert!(listed.is_empty() && words.is_empty() && help.is_empty() && memory.is_none());
        let refused = broker
            .run_command(
                &gateway,
                Some(&grant),
                Some(&claim),
                "storageprobe",
                &[],
                false,
            )
            .await
            .expect("the installed reserved word is refused before parsing");
        assert_eq!(
            refused,
            dekopon_broker_host::CommandRunOutcome::Rendered {
                stdout: String::new(),
                stderr: "dekopon-shell: storageprobe: nothing in storageprobe is granted in this chat. `cap --list` shows what is.\n"
                    .to_owned(),
                status: 127,
            }
        );

        let chat_id = "renamed-chat".parse::<InvocationId>().expect("invocation");
        let chat_result = broker
            .invoke(
                &gateway,
                Some(&grant),
                Some(&claim.bound_to(chat_id.clone())),
                InvocationRequest {
                    id: chat_id,
                    capability: "storage-probe.run".parse().expect("capability"),
                    trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
                    input: json!({}),
                    secret_use: None,
                },
                Default::default(),
            )
            .await
            .expect("chat reserved denial is audited");
        assert_eq!(
            chat_result.result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(
            chat_result.result.error.as_deref(),
            Some("record-operation-required"),
            "the record route is unreachable from the generic chat invoke path"
        );

        let id = "renamed-attested"
            .parse::<InvocationId>()
            .expect("invocation");
        let result = broker
            .invoke(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(claim.subjects, claim.agent).bound_to(id.clone())),
                InvocationRequest {
                    id,
                    capability: "storage-probe.run".parse().expect("capability"),
                    trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
                    input: json!({}),
                    secret_use: None,
                },
                Default::default(),
            )
            .await
            .expect("attested reserved denial is audited");
        assert_eq!(
            result.result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(result.result.error.as_deref(), Some("chat-scope-required"));
    }
}

fn memory_constraint(
    route: CapabilityRoute,
    effect: EffectKind,
    risk: RiskLevel,
    access: StorageAccess,
) -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        route,
        provider: "memory-chat".parse().expect("provider"),
        effect,
        risk,
        constraints: dekopon_capability::ExecutionConstraints {
            asset: None,
            timeout_ms: 10_000,
            http: None,
            storage: Some(StorageConstraints {
                isolation: Default::default(),
                interface: StorageInterface::Jsonl,
                access,
                scope: StorageScope::PrivateConversation,
                retention: Default::default(),
                namespace: None,
            }),
            secret_use: None,
        },
    }
}

fn reserved_read_constraint() -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        route: CapabilityRoute::Generic,
        provider: "memory-chat".parse().expect("provider"),
        effect: EffectKind::ReadOnly,
        risk: RiskLevel::Low,
        constraints: dekopon_capability::ExecutionConstraints::default(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_memory_without_routes_names_every_missing_role() {
    let temporary = tempfile::tempdir().expect("tempdir");
    let directory = temporary.path().canonicalize().expect("canonical tempdir");
    let storage = StorageHost::open(directory.join("provider-storage"), StorageLimits::default())
        .expect("storage host");
    let registry = BrokerProviderRegistry::load_with_storage(
        [provider_fixture("storage-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .expect("checked 0.4.0 fixture loads");
    let world = PolicyWorld::new(
        ["caller".parse::<PrincipalId>().expect("caller")],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("world");
    let constraints = ConstraintCatalog::new([(
        "storage-probe.run".parse().expect("capability"),
        ConstraintSet {
            egress_profile: None,
            route: CapabilityRoute::Generic,
            provider: "storage-probe".parse().expect("provider"),
            effect: EffectKind::LocalWrite,
            risk: RiskLevel::Medium,
            constraints: dekopon_capability::ExecutionConstraints {
                storage: Some(StorageConstraints {
                    isolation: Default::default(),
                    interface: StorageInterface::DurableFiles,
                    access: StorageAccess::ReadWrite,
                    scope: StorageScope::PrivateConversation,
                    retention: Default::default(),
                    namespace: None,
                }),
                ..Default::default()
            },
        },
    )])
    .expect("catalog");
    let broker = Broker::new(
        registry,
        "broker".parse().expect("broker"),
        PolicyEngine::new("", &world).expect("empty policy"),
        constraints,
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .expect("a deployment with no complete chat memory route still starts");
    let Err(error) = broker.with_chat_memory(memory_config()) else {
        panic!("chatMemory must not compose with an unrouted catalog");
    };
    let rendered = error.to_string();
    let BrokerBuildError::UnroutedChatMemory { roles } = error else {
        panic!("an unrouted catalog must be its own build error: {rendered}");
    };
    assert_eq!(
        roles,
        vec![
            CapabilityRoute::ChatMemoryRecord,
            CapabilityRoute::ChatMemoryRecent,
            CapabilityRoute::ChatMemorySearch,
        ],
        "every missing role is reported at once, not the first: {rendered}"
    );
    for fragment in [
        "route:",
        "chatMemoryRecord",
        "chatMemoryRecent",
        "chatMemorySearch",
        "exactly one constraint set",
    ] {
        assert!(
            rendered.contains(fragment),
            "the refusal must name {fragment}: {rendered}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_declared_route_conflict_is_reported_at_startup() {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("cli-probe fixture loads");
    let world = PolicyWorld::new(
        ["caller".parse::<PrincipalId>().expect("caller")],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("policy world");
    let routed = |route, provider: &str, storage| ConstraintSet {
        egress_profile: None,
        route,
        provider: provider.parse().expect("provider"),
        effect: EffectKind::ReadOnly,
        risk: RiskLevel::Low,
        constraints: dekopon_capability::ExecutionConstraints {
            asset: None,
            timeout_ms: 10_000,
            http: None,
            storage,
            secret_use: None,
        },
    };
    let read_only = Some(StorageConstraints {
        isolation: Default::default(),
        interface: StorageInterface::Jsonl,
        access: StorageAccess::ReadOnly,
        scope: StorageScope::PrivateConversation,
        retention: Default::default(),
        namespace: None,
    });
    let constraints = ConstraintCatalog::new([
        (
            "cli-probe.count".parse().expect("capability"),
            routed(
                CapabilityRoute::ChatMemoryRecent,
                "cli-probe",
                read_only.clone(),
            ),
        ),
        (
            "cli-probe.second".parse().expect("capability"),
            routed(CapabilityRoute::ChatMemoryRecent, "cli-probe", read_only),
        ),
        (
            "cli-probe.third".parse().expect("capability"),
            routed(CapabilityRoute::ChatMemorySearch, "elsewhere", None),
        ),
        (
            "cli-probe.forget".parse().expect("capability"),
            routed(CapabilityRoute::ChatMemoryForget, "cli-probe", None),
        ),
        (
            "cli-probe.forgotten".parse().expect("capability"),
            routed(CapabilityRoute::ChatMemoryForget, "cli-probe", None),
        ),
    ])
    .expect("catalog");
    let error = Broker::new(
        registry,
        "broker".parse().expect("broker"),
        PolicyEngine::new("", &world).expect("empty policy"),
        constraints,
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .expect_err("conflicting routes refuse startup");
    let rendered = error.to_string();
    let BrokerBuildError::ConflictingRoutes { conflicts } = error else {
        panic!("route conflicts must be their own build error: {rendered}");
    };
    assert_eq!(
        conflicts,
        vec![
            RouteConflict::DuplicateRole {
                route: CapabilityRoute::ChatMemoryRecent,
                capabilities: vec![
                    "cli-probe.count".parse().expect("capability"),
                    "cli-probe.second".parse().expect("capability"),
                ],
            },
            RouteConflict::DuplicateRole {
                route: CapabilityRoute::ChatMemoryForget,
                capabilities: vec![
                    "cli-probe.forget".parse().expect("capability"),
                    "cli-probe.forgotten".parse().expect("capability"),
                ],
            },
            RouteConflict::SplitProvider {
                providers: vec![
                    "cli-probe".parse().expect("provider"),
                    "elsewhere".parse().expect("provider"),
                ],
            },
            RouteConflict::MissingChatStorage {
                capability: "cli-probe.forget".parse().expect("capability"),
                route: CapabilityRoute::ChatMemoryForget,
                access: StorageAccess::ReadWrite,
            },
            RouteConflict::MissingChatStorage {
                capability: "cli-probe.forgotten".parse().expect("capability"),
                route: CapabilityRoute::ChatMemoryForget,
                access: StorageAccess::ReadWrite,
            },
            RouteConflict::MissingChatStorage {
                capability: "cli-probe.third".parse().expect("capability"),
                route: CapabilityRoute::ChatMemorySearch,
                access: StorageAccess::ReadOnly,
            },
        ],
        "one run must report every route mistake: {rendered}"
    );
    for fragment in ["cli-probe.second", "elsewhere", "cli-probe.third"] {
        assert!(
            rendered.contains(fragment),
            "the message names {fragment}: {rendered}"
        );
    }
}

const FORGET: &str = "memory.chat.forget";
const RECORD_ID: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn forget_routes(forget: ConstraintSet) -> Vec<(&'static str, ConstraintSet)> {
    let on_memory = |set: ConstraintSet| ConstraintSet {
        provider: "memory".parse().expect("provider"),
        ..set
    };
    vec![
        (
            "memory.chat.record",
            on_memory(memory_constraint(
                CapabilityRoute::ChatMemoryRecord,
                EffectKind::LocalWrite,
                RiskLevel::Medium,
                StorageAccess::ReadWrite,
            )),
        ),
        (
            "memory.chat.recent",
            on_memory(memory_constraint(
                CapabilityRoute::ChatMemoryRecent,
                EffectKind::ReadOnly,
                RiskLevel::High,
                StorageAccess::ReadOnly,
            )),
        ),
        (
            "memory.chat.search",
            on_memory(memory_constraint(
                CapabilityRoute::ChatMemorySearch,
                EffectKind::ReadOnly,
                RiskLevel::High,
                StorageAccess::ReadOnly,
            )),
        ),
        (FORGET, forget),
    ]
}

fn routed_forget() -> ConstraintSet {
    ConstraintSet {
        provider: "memory".parse().expect("provider"),
        ..memory_constraint(
            CapabilityRoute::ChatMemoryForget,
            EffectKind::LocalWrite,
            RiskLevel::High,
            StorageAccess::ReadWrite,
        )
    }
}

async fn forget_broker(
    root: &std::path::Path,
    forget: ConstraintSet,
    granted: bool,
) -> Result<Broker, BrokerBuildError> {
    let storage = StorageHost::open(root, StorageLimits::default()).expect("storage");
    let registry = BrokerProviderRegistry::load_with_storage(
        [std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixture/memory-forget-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .expect("four-route fixture");
    let world = PolicyWorld::new(
        [
            "gateway".parse().expect("gateway"),
            "maintainer".parse().expect("maintainer"),
        ],
        registry
            .capabilities()
            .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )
    .expect("world");
    let permit = |id: &str, action: &str| {
        format!(
            r#"@id("{id}") permit(principal == Dekopon::Principal::"maintainer",
            action == Dekopon::Action::"{action}", resource == Dekopon::Provider::"memory")
            when {{ context.via == "gateway" && context.agent == "reviewer" }};"#
        )
    };
    let mut policy = r#"@id("prompt") permit(principal == Dekopon::Principal::"maintainer",
        action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"reviewer")
        when { context.via == "gateway" };"#
        .to_owned();
    for route in ["record", "recent", "search"] {
        policy.push_str(&permit(route, &format!("memory.chat.{route}")));
    }
    if granted {
        policy.push_str(&permit("forget", FORGET));
    }
    let constraints = ConstraintCatalog::new(
        forget_routes(forget)
            .into_iter()
            .map(|(name, set)| (name.parse().expect("capability"), set)),
    )
    .expect("constraints");
    Broker::new(
        registry,
        "broker".parse().expect("broker"),
        PolicyEngine::new(&policy, &world).expect("policy"),
        constraints,
        IdentityDirectory::new([(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            "maintainer".parse().expect("principal"),
        )])
        .expect("directory"),
        BrokerLimits::default(),
    )?
    .with_chat_memory(memory_config())
}

async fn propose_memory(broker: &Broker, argv: &[&str]) -> InvocationRequest {
    let argv = argv.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
    let dekopon_broker_host::CommandRunOutcome::Proposed {
        capability, input, ..
    } = broker
        .run_command(
            &gateway(),
            Some(&attestor_grant()),
            Some(&local_claim("local-dev", "real-session")),
            "memory",
            &argv,
            false,
        )
        .await
        .expect("the memory word runs")
    else {
        panic!("the memory word must propose for {argv:?}");
    };
    InvocationRequest {
        id: format!("memory-{}", argv.join("-").len())
            .parse()
            .expect("id"),
        capability,
        input,
        trace_parent: TRACE_PARENT.parse().expect("trace"),
        secret_use: None,
    }
}

async fn invoke_memory(
    broker: &Broker,
    label: &str,
    mut request: InvocationRequest,
) -> (dekopon_broker_protocol::InvocationResult, Vec<u8>) {
    request.id = label.parse().expect("id");
    let (streams, stdout) = stdout_assets();
    let result = broker
        .invoke(
            &gateway(),
            Some(&attestor_grant()),
            Some(&local_claim("local-dev", "real-session").bound_to(request.id.clone())),
            request,
            streams,
        )
        .await
        .expect("memory invocation accounted");
    (result.result, stdout.join().expect("stdout"))
}

fn stored_lines(stdout: &[u8]) -> Vec<serde_json::Value> {
    stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).expect("one stored line"))
        .collect()
}

fn lists_forget(broker: &Broker) -> bool {
    let (listed, _, _, memory) = broker
        .capability_surface(
            &gateway(),
            Some(&attestor_grant()),
            Some(&local_claim("local-dev", "real-session")),
        )
        .expect("chat surface");
    assert!(memory.is_some(), "the three granted routes keep memory");
    listed
        .iter()
        .any(|entry| entry.capability.id.as_str() == FORGET)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_granted_forget_writes_the_conversation_memory_that_search_reads() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp
        .path()
        .canonicalize()
        .expect("canonical")
        .join("storage");
    let broker = forget_broker(&root, routed_forget(), true)
        .await
        .expect("a fourth route on the memory provider builds");
    record_marker(&broker, "the-topic-turn", 1).await;
    assert!(lists_forget(&broker));

    let request = propose_memory(&broker, &["forget", "the topic", RECORD_ID]).await;
    assert_eq!(request.capability.as_str(), FORGET);
    assert!(
        broker
            .proposal_refusal(
                &gateway(),
                Some(&attestor_grant()),
                Some(&local_claim("local-dev", "real-session")),
                "memory",
                &request.capability,
            )
            .is_none()
    );
    let (result, stdout) = invoke_memory(&broker, "forget-granted", request).await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    let curated = json!({"operation": "forget", "about": "the topic", "ids": [RECORD_ID]});
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&stdout).expect("echoed input"),
        curated
    );

    let search = propose_memory(&broker, &["search", "topic"]).await;
    let (result, stdout) = invoke_memory(&broker, "search-after-forget", search).await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    let lines = stored_lines(&stdout);
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert_eq!(lines[0]["user"], "the-topic-turn");
    assert_eq!(lines[1], json!({"forgotten": curated}));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_its_own_grant_forget_is_refused_and_retrieval_still_works() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp
        .path()
        .canonicalize()
        .expect("canonical")
        .join("storage");
    let broker = forget_broker(&root, routed_forget(), false)
        .await
        .expect("an ungranted fourth route still builds");
    record_marker(&broker, "kept-turn", 1).await;
    assert!(!lists_forget(&broker));

    let request = propose_memory(&broker, &["forget", "the topic", RECORD_ID]).await;
    assert_eq!(
        broker
            .proposal_refusal(
                &gateway(),
                Some(&attestor_grant()),
                Some(&local_claim("local-dev", "real-session")),
                "memory",
                &request.capability,
            )
            .as_deref(),
        Some(
            "dekopon-shell: memory: memory.chat.forget isn't granted in this chat. Granted here: memory.chat.recent, memory.chat.search. `memory --help` shows command syntax.\n"
        )
    );
    let (result, stdout) = invoke_memory(&broker, "forget-ungranted", request).await;
    assert_eq!(result.outcome, InvocationOutcome::Denied, "{result:?}");
    assert!(stdout.is_empty(), "the plugin never ran");

    for (label, argv) in [
        ("recent-ungranted", &["recent"][..]),
        ("search-ungranted", &["search", "topic"][..]),
    ] {
        let request = propose_memory(&broker, argv).await;
        let (result, stdout) = invoke_memory(&broker, label, request).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let lines = stored_lines(&stdout);
        assert_eq!(lines.len(), 1, "storage is untouched: {lines:?}");
        assert_eq!(lines[0]["user"], "kept-turn");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn forget_input_outside_its_contract_is_refused_before_the_plugin_runs() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp
        .path()
        .canonicalize()
        .expect("canonical")
        .join("storage");
    let broker = forget_broker(&root, routed_forget(), true)
        .await
        .expect("broker");
    let config = memory_config();
    let long_about = "a".repeat(usize::try_from(config.max_query_bytes).expect("bytes") + 1);
    let too_many = vec![RECORD_ID; usize::try_from(config.max_lookback_turns).expect("turns") + 1];
    let upper = RECORD_ID.to_uppercase().replace("SHA256:", "sha256:");
    for (name, input) in [
        (
            "an extra field",
            json!({"about": "topic", "ids": [RECORD_ID], "extra": true}),
        ),
        (
            "a caller-chosen operation",
            json!({"about": "topic", "ids": [RECORD_ID], "operation": "forget"}),
        ),
        ("an empty about", json!({"about": "", "ids": [RECORD_ID]})),
        (
            "an about over maxQueryBytes",
            json!({"about": long_about, "ids": [RECORD_ID]}),
        ),
        ("no ids", json!({"about": "topic", "ids": []})),
        ("a missing ids field", json!({"about": "topic"})),
        (
            "more ids than maxLookbackTurns",
            json!({"about": "topic", "ids": too_many}),
        ),
        ("uppercase hex", json!({"about": "topic", "ids": [upper]})),
        (
            "a short digest",
            json!({"about": "topic", "ids": ["sha256:0123"]}),
        ),
        (
            "another prefix",
            json!({"about": "topic", "ids": [RECORD_ID.replace("sha256:", "sha512:")]}),
        ),
        ("a non-text id", json!({"about": "topic", "ids": [7]})),
    ] {
        let request = InvocationRequest {
            id: "placeholder".parse().expect("id"),
            capability: FORGET.parse().expect("capability"),
            input,
            trace_parent: TRACE_PARENT.parse().expect("trace"),
            secret_use: None,
        };
        let label = format!("forget-{}", name.replace(' ', "-").to_lowercase());
        let (result, stdout) = invoke_memory(&broker, &label, request).await;
        assert_eq!(result.outcome, InvocationOutcome::Denied, "{name}");
        assert_eq!(
            result.error.as_deref(),
            Some("invalid-memory-input"),
            "{name}"
        );
        assert!(stdout.is_empty(), "{name}: the plugin never ran");
    }
    let search = propose_memory(&broker, &["search", "topic"]).await;
    let (_, stdout) = invoke_memory(&broker, "search-after-refusals", search).await;
    assert!(stored_lines(&stdout).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_misshapen_forget_route_refuses_to_build() {
    #[derive(Debug)]
    enum Expected {
        Memory,
        Constraints,
        Conflict(RouteConflict),
    }
    let on_memory = |route, effect, risk, access| ConstraintSet {
        provider: "memory".parse().expect("provider"),
        ..memory_constraint(route, effect, risk, access)
    };
    let mut shared = routed_forget();
    shared.constraints.storage.as_mut().expect("storage").scope = StorageScope::SharedConversation;
    for (name, forget, expected) in [
        (
            "a fourth capability routed generically",
            on_memory(
                CapabilityRoute::Generic,
                EffectKind::LocalWrite,
                RiskLevel::High,
                StorageAccess::ReadWrite,
            ),
            Expected::Memory,
        ),
        (
            "forget on another provider",
            ConstraintSet {
                provider: "elsewhere".parse().expect("provider"),
                ..routed_forget()
            },
            Expected::Conflict(RouteConflict::SplitProvider {
                providers: vec![
                    "elsewhere".parse().expect("provider"),
                    "memory".parse().expect("provider"),
                ],
            }),
        ),
        (
            "a read-only effect",
            on_memory(
                CapabilityRoute::ChatMemoryForget,
                EffectKind::ReadOnly,
                RiskLevel::High,
                StorageAccess::ReadWrite,
            ),
            Expected::Constraints,
        ),
        (
            "read-only storage",
            on_memory(
                CapabilityRoute::ChatMemoryForget,
                EffectKind::LocalWrite,
                RiskLevel::High,
                StorageAccess::ReadOnly,
            ),
            Expected::Conflict(RouteConflict::MissingChatStorage {
                capability: FORGET.parse().expect("capability"),
                route: CapabilityRoute::ChatMemoryForget,
                access: StorageAccess::ReadWrite,
            }),
        ),
        (
            "storage outside the private conversation",
            shared,
            Expected::Conflict(RouteConflict::MissingChatStorage {
                capability: FORGET.parse().expect("capability"),
                route: CapabilityRoute::ChatMemoryForget,
                access: StorageAccess::ReadWrite,
            }),
        ),
    ] {
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp
            .path()
            .canonicalize()
            .expect("canonical")
            .join("storage");
        let Err(error) = forget_broker(&root, forget, true).await else {
            panic!("{name} must refuse to build");
        };
        match (error, expected) {
            (BrokerBuildError::InvalidChatMemory, Expected::Memory)
            | (BrokerBuildError::InvalidPolicyConstraints, Expected::Constraints) => {}
            (BrokerBuildError::ConflictingRoutes { conflicts }, Expected::Conflict(conflict)) => {
                assert_eq!(conflicts, vec![conflict], "{name}");
            }
            (error, expected) => panic!("{name}: {error:?}, expected {expected:?}"),
        }
    }
}
