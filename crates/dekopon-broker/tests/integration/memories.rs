#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use std::{collections::BTreeMap, path::Path, time::Duration};

use dekopon_broker::{
    Access, Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerBuildError,
    BrokerLimits, ChatScopeClaim, ChatTransportKind, ConstraintCatalog, ConstraintSet,
    Conversation, ConversationKind, IdentityDirectory, InvocationRequest, MemoryProblem,
    PolicyEngine, PolicyWorld, Trigger,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_broker_protocol::OpenMemory;
use dekopon_capability::{
    EffectKind, ExecutionConstraints, InvocationOutcome, StorageAccess, StorageConstraints,
    StorageInterface, StorageRetention, StorageScope,
};
use dekopon_core::{Actor, AttestedSubject, CapabilityId, MemoryName, PrincipalId, RiskLevel};
use dekopon_storage_host::{StorageHost, StorageLimits};
use dekopon_test_support::provider_fixture;
use serde_json::{Value, json};

use crate::{audit_capture, audit_records};

const READ: &str = "storage-probe.read-note";
const WRITE: &str = "storage-probe.write-note";
const ALICE: &str = "drn:slack:user:t0123abc:u9xyz";
const BOB: &str = "drn:slack:user:t0123abc:u8xyz";
const SPACE: &str = "drn:slack:channel:t0123abc:cspace";
const DIRECT: (ConversationKind, &str) = (ConversationKind::DirectMessage, "d0123abc");
const ROOM: (ConversationKind, &str) = (ConversationKind::Channel, "cspace");

#[derive(Clone)]
struct Setup {
    read: (StorageScope, Option<&'static str>),
    write: (StorageScope, Option<&'static str>),
    memories: Value,
    permits: String,
}

impl Setup {
    fn before(scope: StorageScope, namespace: &'static str) -> Self {
        Self {
            read: (scope, Some(namespace)),
            write: (scope, Some(namespace)),
            memories: json!({}),
            permits: r#"@id("probe") permit(principal, action, resource == Dekopon::Provider::"storage-probe");"#
                .to_owned(),
        }
    }

    fn named(memories: Value, permits: &[(&str, &[&str], &str)]) -> Self {
        Self {
            read: (StorageScope::Memory, None),
            write: (StorageScope::Memory, None),
            memories,
            permits: permits
                .iter()
                .map(|(who, capabilities, memory)| {
                    let actions = capabilities
                        .iter()
                        .map(|capability| format!(r#"Dekopon::Action::"{capability}""#))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        r#"@id("{who}-{memory}") permit(principal == Dekopon::Principal::"{who}", action in [{actions}], resource == Dekopon::Memory::"{memory}");"#
                    )
                })
                .collect(),
        }
    }
}

fn catalog(
    setup: &Setup,
    retention: StorageRetention,
) -> Result<ConstraintCatalog, BrokerBuildError> {
    let set =
        |(scope, namespace): (StorageScope, Option<&str>), effect, risk, access| ConstraintSet {
            egress_profile: None,
            provider: "storage-probe".parse().unwrap(),
            effect,
            risk,
            constraints: ExecutionConstraints {
                storage: Some(StorageConstraints {
                    isolation: Default::default(),
                    interface: StorageInterface::DurableFiles,
                    access,
                    scope,
                    retention,
                    namespace: namespace.map(|namespace| namespace.parse().unwrap()),
                }),
                ..Default::default()
            },
        };
    let memories: BTreeMap<MemoryName, _> = serde_json::from_value(setup.memories.clone()).unwrap();
    ConstraintCatalog::new([
        (
            READ.parse().unwrap(),
            set(
                setup.read,
                EffectKind::ReadOnly,
                RiskLevel::Low,
                StorageAccess::ReadOnly,
            ),
        ),
        (
            WRITE.parse().unwrap(),
            set(
                setup.write,
                EffectKind::LocalWrite,
                RiskLevel::Medium,
                StorageAccess::ReadWrite,
            ),
        ),
    ])
    .unwrap()
    .with_memories(memories)
}

async fn broker(root: &Path, setup: &Setup) -> Broker {
    let storage = StorageHost::open(root, StorageLimits::default()).unwrap();
    let registry = BrokerProviderRegistry::load_with_storage(
        [provider_fixture("storage-probe-provider.wasm")],
        BrokerHostLimits::default(),
        Some(storage),
    )
    .await
    .unwrap();
    let principal = |name: &str| name.parse::<PrincipalId>().unwrap();
    let catalog = catalog(setup, StorageRetention::Keep).unwrap();
    let takers = [(READ, setup.read), (WRITE, setup.write)]
        .into_iter()
        .filter(|(_, (scope, _))| *scope == StorageScope::Memory)
        .map(|(capability, _)| capability.parse::<CapabilityId>().unwrap());
    let world = PolicyWorld::new(
        ["alice", "bob", "gateway", "room"].map(principal),
        [READ, WRITE].map(|capability| {
            (
                capability.parse().unwrap(),
                "storage-probe".parse().unwrap(),
            )
        }),
    )
    .unwrap()
    .with_memories(
        setup
            .memories
            .as_object()
            .unwrap()
            .keys()
            .map(|name| name.parse().unwrap()),
        takers,
    );
    let policy = PolicyEngine::new(
        &format!(
            r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
               {}"#,
            setup.permits
        ),
        &world,
    )
    .unwrap();
    Broker::new(
        registry,
        "broker-test".parse().unwrap(),
        policy,
        catalog,
        IdentityDirectory::new(
            [(ALICE, "alice"), (BOB, "bob"), (SPACE, "room")]
                .map(|(subject, name)| (subject.parse().unwrap(), principal(name))),
        )
        .unwrap(),
        BrokerLimits::default(),
    )
    .unwrap()
}

fn gateway() -> (AuthenticatedContext, AttestorGrant) {
    let principal: PrincipalId = "gateway".parse().unwrap();
    (
        AuthenticatedContext::new(principal.clone(), Actor::Service { principal }).unwrap(),
        AttestorGrant {
            namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
        },
    )
}

fn claim(who: &str, (kind, id): (ConversationKind, &str)) -> Attestation {
    Attestation::for_chat(
        AttestedSubject::one(who.parse().unwrap()).unwrap(),
        "reviewer".parse().unwrap(),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "example-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind,
                container: Some("t0123abc".to_owned()),
                id: id.to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: if who == SPACE {
                Trigger::Wake
            } else {
                Trigger::Message
            },
            delivery: None,
        },
    )
}

async fn invoke(
    broker: &Broker,
    claim: &Attestation,
    memory: Option<&str>,
    text: Option<&str>,
) -> Result<String, String> {
    let request = InvocationRequest {
        id: "note".parse().unwrap(),
        capability: if text.is_some() { WRITE } else { READ }.parse().unwrap(),
        trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
            .parse()
            .unwrap(),
        input: text.map_or_else(|| json!({}), |text| json!({ "text": text })),
        memory: memory.map(|memory| memory.parse().unwrap()),
        secret_use: None,
    };
    let (gateway, grant) = gateway();
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let capture = tokio::task::spawn_blocking(move || {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut stdout, &mut text).unwrap();
        text
    });
    let result = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(&claim.clone().bound_to(request.id.clone())),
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
        .unwrap()
        .result;
    let output = capture.await.unwrap();
    match result.outcome {
        InvocationOutcome::Succeeded => Ok(output),
        InvocationOutcome::Denied | InvocationOutcome::Failed => Err(result
            .detail
            .map_or_else(|| result.error.unwrap(), |detail| detail.message)),
    }
}

fn open(broker: &Broker, claim: &Attestation) -> Vec<(String, StorageAccess)> {
    let (gateway, grant) = gateway();
    broker
        .session_memories(&gateway, Some(&grant), Some(claim))
        .into_iter()
        .map(|OpenMemory { name, access, .. }| (name.to_string(), access))
        .collect()
}

fn house_and_team() -> Setup {
    Setup::named(
        json!({
            "house": { "about": "how the house runs" },
            "team": { "about": "what the team decided" },
        }),
        &[
            ("alice", &[READ, WRITE], "house"),
            ("alice", &[READ, WRITE], "team"),
            ("bob", &[READ], "house"),
        ],
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn each_person_opens_what_the_rules_say_and_no_write_reaches_a_read_only_memory() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let broker = broker(&root, &house_and_team()).await;
    let (alice, bob) = (claim(ALICE, DIRECT), claim(BOB, DIRECT));

    for memory in ["house", "team"] {
        invoke(
            &broker,
            &alice,
            Some(memory),
            Some(&format!("{memory} note")),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        invoke(&broker, &alice, Some("team"), None).await.unwrap(),
        "team note"
    );
    assert_eq!(
        invoke(&broker, &bob, Some("house"), None).await.unwrap(),
        "house note"
    );
    assert_eq!(
        open(&broker, &alice),
        [
            ("house".to_owned(), StorageAccess::ReadWrite),
            ("team".to_owned(), StorageAccess::ReadWrite)
        ]
    );
    assert_eq!(
        open(&broker, &bob),
        [("house".to_owned(), StorageAccess::ReadOnly)]
    );

    let refused = invoke(&broker, &bob, Some("house"), Some("changed"))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        "storage-probe.write-note can't open a memory named house here. Open here:\n- house (read-only): how the house runs"
    );
    assert_eq!(
        invoke(&broker, &alice, Some("house"), None).await.unwrap(),
        "house note"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_a_closed_and_a_missing_name_are_told_only_the_memories_open_here() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let broker = broker(&root, &house_and_team()).await;
    let bob = claim(BOB, DIRECT);
    let closed = invoke(&broker, &bob, Some("team"), None).await.unwrap_err();
    let unknown = invoke(&broker, &bob, Some("tame"), None).await.unwrap_err();
    assert_eq!(closed, unknown.replace("tame", "team"));
    assert_eq!(
        closed,
        "storage-probe.read-note can't open a memory named team here. Open here:\n- house (read-only): how the house runs"
    );
    assert_eq!(
        invoke(&broker, &bob, None, None).await.unwrap_err(),
        "storage-probe.read-note needs the name of a memory. Open here:\n- house (read-only): how the house runs"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_audit_names_the_memory_that_was_asked_for() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let broker = broker(&root, &house_and_team()).await;
    let (capture, _guard) = audit_capture();
    let bob = claim(BOB, DIRECT);
    for name in ["house", "team", "tame"] {
        drop(invoke(&broker, &bob, Some(name), None).await);
    }
    let decided = audit_records(&capture, ("audit.event", "broker.decision"))
        .iter()
        .map(|record| {
            (
                record.field("memory").unwrap().to_owned(),
                record.field("decision.allowed").unwrap() == "true",
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        decided,
        [("house", true), ("team", false), ("tame", false)]
            .map(|(name, allowed)| (name.to_owned(), allowed))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_written_before_the_change_opens_under_its_new_name() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    for (scope, namespace, config) in [
        (
            StorageScope::Agent,
            "turso-team",
            json!({ "agent": "reviewer" }),
        ),
        (StorageScope::Instance, "turso", json!({ "per": "person" })),
        (
            StorageScope::Instance,
            "turso",
            json!({ "per": "person", "agent": "reviewer" }),
        ),
    ] {
        let root = root.join(format!("{scope:?}-{}", config.as_object().unwrap().len()));
        let alice = claim(ALICE, DIRECT);
        let before = broker(&root, &Setup::before(scope, namespace)).await;
        invoke(&before, &alice, None, Some("written before"))
            .await
            .unwrap();
        drop(before);

        let mut asking = alice;
        if config.get("agent").is_some() {
            asking.agent = "helper".parse().unwrap();
        }
        let mut memory = config;
        memory["about"] = json!("what was there");
        memory["namespace"] = json!(namespace);
        let after = broker(
            &root,
            &Setup::named(
                json!({ "old": memory }),
                &[("alice", &[READ, WRITE], "old")],
            ),
        )
        .await;
        assert_eq!(
            invoke(&after, &asking, Some("old"), None).await.unwrap(),
            "written before"
        );
    }
}

// `write-note` is declared as `python.sqlite-eval` is: instance storage in the namespace `turso`.
#[tokio::test(flavor = "multi_thread")]
async fn a_capability_with_instance_storage_keeps_the_persons_database_a_memory_also_opens() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let before = Setup::before(StorageScope::Instance, "turso");
    let (alice, bob) = (claim(ALICE, DIRECT), claim(BOB, DIRECT));
    let old = broker(&root, &before).await;
    invoke(&old, &alice, None, Some("alice's")).await.unwrap();
    drop(old);

    let mut setup = Setup::named(
        json!({ "mine": { "about": "your own", "per": "person", "namespace": "turso" } }),
        &[("alice", &[READ], "mine"), ("bob", &[READ], "mine")],
    );
    setup.write = before.write;
    setup.permits.push_str(
        r#"@id("instance") permit(principal, action == Dekopon::Action::"storage-probe.write-note", resource == Dekopon::Provider::"storage-probe");"#,
    );
    let broker = broker(&root, &setup).await;
    assert_eq!(
        invoke(&broker, &alice, Some("mine"), None).await.unwrap(),
        "alice's"
    );
    assert_eq!(
        invoke(&broker, &bob, Some("mine"), None).await.unwrap(),
        "empty"
    );
    invoke(&broker, &alice, None, Some("newer")).await.unwrap();
    assert_eq!(
        invoke(&broker, &alice, Some("mine"), None).await.unwrap(),
        "newer"
    );
    assert_eq!(
        invoke(&broker, &alice, Some("mine"), Some("lost"))
            .await
            .unwrap_err(),
        "storage-probe.write-note doesn't open a memory here, so nothing ran. The operator has to give it storage scope `memory`."
    );
    assert_eq!(
        invoke(&broker, &alice, Some("mine"), None).await.unwrap(),
        "newer"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn in_one_room_a_memory_is_open_only_to_the_person_and_room_both_permitted() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let broker = broker(
        &root,
        &Setup::named(
            json!({
                "house": { "about": "how the house runs" },
                "mine": { "about": "your own", "per": "person", "namespace": "turso" },
                "team": { "about": "what the team decided" },
            }),
            &[
                ("alice", &[READ, WRITE], "house"),
                ("alice", &[READ, WRITE], "mine"),
                ("alice", &[READ, WRITE], "team"),
                ("room", &[READ, WRITE], "house"),
                ("room", &[READ, WRITE], "mine"),
            ],
        ),
    )
    .await;
    let (alice, bob) = (claim(ALICE, ROOM), claim(BOB, ROOM));
    let names = |claim| {
        open(&broker, claim)
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&alice), ["house", "mine"]);
    assert!(names(&bob).is_empty());
    invoke(&broker, &alice, Some("house"), Some("from the room"))
        .await
        .unwrap();
    assert_eq!(
        invoke(&broker, &bob, Some("house"), None)
            .await
            .unwrap_err(),
        "storage-probe.read-note can't open a memory named house here. No memory is open here."
    );

    invoke(
        &broker,
        &claim(ALICE, DIRECT),
        Some("mine"),
        Some("alice's"),
    )
    .await
    .unwrap();
    assert_eq!(
        invoke(&broker, &alice, Some("mine"), None).await.unwrap(),
        "alice's"
    );
    let wake = claim(SPACE, ROOM);
    assert_eq!(names(&wake), ["house"]);
    assert_eq!(
        invoke(&broker, &wake, Some("mine"), None)
            .await
            .unwrap_err(),
        "storage-probe.read-note can't open a memory named mine here. Open here:\n- house: how the house runs"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capability_is_offered_only_where_some_memory_is_open_to_it() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let broker = broker(&root, &house_and_team()).await;
    let (gateway, grant) = gateway();
    let bob = claim(BOB, DIRECT);
    let offered = broker
        .session_surface(&gateway, Some(&grant), Some(&bob))
        .unwrap_or_else(|_| panic!("session surface refused"))
        .0
        .iter()
        .map(|capability| capability.capability.id.to_string())
        .collect::<Vec<_>>();
    assert_eq!(offered, [READ]);
    let preview = broker
        .preview_session(
            &broker.chat_partition().unwrap(),
            &gateway,
            &grant,
            &bob,
            &[],
        )
        .unwrap();
    let previewed = preview
        .tools
        .iter()
        .map(|(capability, tool)| (capability.as_str(), &tool.grant))
        .collect::<Vec<_>>();
    assert_eq!(previewed, [(READ, &Access::Allowed)]);
}

#[test]
fn every_problem_with_the_configured_memories_is_reported_together() {
    let setup = Setup::named(
        json!({
            "adrift": { "about": "", "namespace": "turso" },
            "bare": { "about": "", "per": "person" },
        }),
        &[],
    );
    let Err(BrokerBuildError::InvalidMemories { problems }) =
        catalog(&setup, StorageRetention::IdleTtl(Duration::from_secs(30)))
    else {
        panic!("the memories are refused");
    };
    assert_eq!(
        problems,
        [
            MemoryProblem::NamespaceAlone {
                memory: "adrift".parse().unwrap()
            },
            MemoryProblem::NamespaceMissing {
                memory: "bare".parse().unwrap()
            },
            MemoryProblem::Retention {
                capability: READ.parse().unwrap()
            },
            MemoryProblem::Retention {
                capability: WRITE.parse().unwrap()
            },
        ]
    );
}
