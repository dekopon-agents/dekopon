#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests build runtimes and fail loudly"
)]

use std::io::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, BrokerInvocationFailure,
    BrokerInvocationOutput, BrokerProviderRegistry, CommitHold, StorageRejection,
    asset::AssetInputs,
};
use dekopon_broker_protocol::HeldWrite;
use dekopon_capability::{
    ConversationLevel, ExecutionConstraints, ProposedInvocation, StorageAccess, StorageConstraints,
    StorageInterface, StorageIsolation, StorageScope, broker::AuthorizationGate,
};
use dekopon_core::{Actor, CallUsage, InvocationId, TraceId};
use dekopon_storage_host::{
    GrantContinuity, StorageFailureClass, StorageGrant, StorageGrantRequest, StorageHost,
    StorageLimits,
};
use serde_json::json;
use tokio::sync::oneshot;

#[path = "fixture/workspace_component.rs"]
mod workspace_component;

use workspace_component::{CAPABILITY, MEMORY_BYTES, PATH, PROVIDER, SECOND_PATH, Writes};

struct Host {
    _directory: tempfile::TempDir,
    _component: tempfile::NamedTempFile,
    registry: BrokerProviderRegistry,
    storage: StorageHost,
    invocations: AtomicU64,
}

impl Host {
    async fn new(writes: Writes) -> Self {
        Self::with_limits(writes, StorageLimits::default()).await
    }

    async fn with_limits(writes: Writes, limits: StorageLimits) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut component = tempfile::NamedTempFile::new().unwrap();
        component
            .write_all(workspace_component::wat(writes).as_bytes())
            .unwrap();
        let storage = StorageHost::open(
            directory.path().canonicalize().unwrap().join("storage"),
            limits,
        )
        .unwrap();
        let registry = BrokerProviderRegistry::load_with_options(
            [component.path()],
            BrokerHostLimits {
                max_memory_bytes: MEMORY_BYTES,
                ..BrokerHostLimits::default()
            },
            Some(storage.clone()),
            &BrokerHostOptions {
                max_total_memory_bytes: Some(MEMORY_BYTES),
                ..BrokerHostOptions::default()
            },
        )
        .await
        .unwrap();
        Self {
            _directory: directory,
            _component: component,
            registry,
            storage,
            invocations: AtomicU64::new(0),
        }
    }

    fn grant(&self) -> (InvocationId, StorageGrant) {
        let sequence = self.invocations.fetch_add(1, Ordering::Relaxed);
        let invocation: InvocationId = format!("held-{sequence}").parse().unwrap();
        let request = StorageGrantRequest::new(
            invocation.clone(),
            CAPABILITY.parse().unwrap(),
            PROVIDER.parse().unwrap(),
            StorageInterface::Workspace,
            StorageAccess::ReadWrite,
            StorageScope::SharedConversation,
            "ergo".parse().unwrap(),
            "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
            "slack",
            "scientist-slack",
            "c0cdh8pfhkk",
            "unused",
            GrantContinuity::Relaxed,
        )
        .with_workspace(
            ConversationLevel::Thread,
            StorageIsolation::Shared,
            Some("1765100000.000100".to_owned()),
        );
        (invocation, self.storage.grant(request).unwrap())
    }

    async fn put(
        &self,
        text: &str,
        timeout_ms: u64,
        hold: Option<CommitHold>,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        let (invocation, grant) = self.grant();
        let authorized = AuthorizationGate::new()
            .authorize(
                ProposedInvocation::new(
                    invocation,
                    CAPABILITY.parse().unwrap(),
                    Actor::Agent {
                        agent: "ergo".parse().unwrap(),
                    },
                    TraceId::new(*b"held-commit-test").unwrap(),
                    json!({ "text": text }),
                ),
                PROVIDER.parse().unwrap(),
                "held-decision".to_owned(),
                "held-broker".parse().unwrap(),
                "a".repeat(64),
                ExecutionConstraints {
                    asset: None,
                    timeout_ms,
                    http: None,
                    storage: Some(StorageConstraints {
                        isolation: StorageIsolation::Shared,
                        interface: StorageInterface::Workspace,
                        access: StorageAccess::ReadWrite,
                        scope: StorageScope::SharedConversation,
                        retention: Default::default(),
                        namespace: None,
                    }),
                    secret_use: None,
                },
            )
            .unwrap();
        self.registry
            .invoke_with_storage(
                authorized,
                None,
                Some(grant),
                Default::default(),
                AssetInputs {
                    hold,
                    ..Default::default()
                },
            )
            .await
    }

    fn workspace(&self) -> dekopon_storage_host::WorkspaceSession {
        self.storage.begin_workspace(self.grant().1).unwrap()
    }

    fn read(&self) -> Option<String> {
        self.read_at(PATH)
    }

    fn read_at(&self, path: &str) -> Option<String> {
        let file = self.workspace().pool().open(path).ok()?;
        Some(String::from_utf8(file.read_at(0, 1024).unwrap()).unwrap())
    }
}

fn written(text: &str) -> Option<String> {
    Some(json!({ "text": text }).to_string())
}

fn hold() -> (
    CommitHold,
    oneshot::Receiver<Option<CallUsage>>,
    oneshot::Sender<HeldWrite>,
) {
    let (held, signal) = oneshot::channel();
    let (write, decision) = oneshot::channel();
    (
        CommitHold {
            held,
            write: decision,
        },
        signal,
        write,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_write_publishes_on_commit_and_not_before() {
    let host = Host::new(Writes::Staged).await;
    host.put("old", 30_000, None).await.unwrap();
    let (hold, signal, write) = hold();
    let (put, held) = tokio::join!(host.put("new", 30_000, Some(hold)), async {
        let held = signal.await.unwrap();
        assert_eq!(host.read(), written("old"));
        write.send(HeldWrite::Commit).unwrap();
        held
    });
    let put = put.unwrap();
    assert!(held.is_some_and(|usage| usage.fuel > 0 && usage.peak_memory_bytes > 0));
    assert_eq!(put.usage, held);
    assert_eq!(put.storage.map(|evidence| evidence.syncs), Some(0));
    assert_eq!(host.read(), written("new"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_commit_releases_guest_memory_and_uncommitted_files() {
    let host = Host::new(Writes::Staged).await;
    let (hold, signal, write) = hold();
    let (consumer, (files, producer)) =
        tokio::join!(host.put("consumer", 30_000, Some(hold)), async {
            signal.await.unwrap();
            let files = host.workspace().pool().usage().files;
            let producer = host.put("producer", 30_000, None).await;
            write.send(HeldWrite::Discard).unwrap();
            (files, producer)
        });
    assert_eq!(
        files, 1,
        "only the file committed by the guest stays staged"
    );
    producer.expect("a producer can use all the Wasm memory while the consumer waits");
    consumer.unwrap();
    assert_eq!(host.read(), written("producer"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discarded_or_abandoned_hold_keeps_the_old_file() {
    let host = Host::new(Writes::Staged).await;
    host.put("old", 30_000, None).await.unwrap();
    for discard in [true, false] {
        let (hold, signal, write) = hold();
        let (put, ()) = tokio::join!(host.put("new", 30_000, Some(hold)), async {
            signal.await.unwrap();
            if discard {
                write.send(HeldWrite::Discard).unwrap();
            } else {
                drop(write);
            }
        });
        let storage = if discard {
            put.unwrap().storage
        } else {
            let failure = put.unwrap_err();
            assert!(matches!(*failure.error, BrokerHostError::PeerDisconnected));
            failure.storage
        };
        assert_eq!(storage.map(|evidence| evidence.syncs), Some(0));
        assert_eq!(host.read(), written("old"), "discard: {discard}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unanswered_hold_is_discarded_when_the_invocation_deadline_passes() {
    let host = Host::new(Writes::Staged).await;
    host.put("old", 30_000, None).await.unwrap();
    let (hold, signal, write) = hold();
    let (put, ()) = tokio::join!(host.put("new", 1_000, Some(hold)), async {
        signal.await.unwrap();
    });
    let failure = put.unwrap_err();
    assert!(
        matches!(*failure.error, BrokerHostError::Timeout { .. }),
        "{failure}"
    );
    assert!(write.is_closed());
    assert_eq!(host.read(), written("old"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_cannot_publish_fails_the_invocation() {
    let host = Host::new(Writes::Staged).await;
    let (hold, signal, write) = hold();
    let (put, ()) = tokio::join!(host.put("new", 30_000, Some(hold)), async {
        signal.await.unwrap();
        host.workspace().pool().create_directory(PATH).unwrap();
        write.send(HeldWrite::Commit).unwrap();
    });
    let failure = put.unwrap_err();
    assert!(
        matches!(*failure.error, BrokerHostError::Storage { .. }),
        "{failure}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_component_commits_two_files_in_one_host_call_and_publishes_them_only_on_commit() {
    let host = Host::new(Writes::Batch).await;
    let put = host.put("old", 30_000, None).await.unwrap();
    let evidence = put.storage.unwrap();
    assert_eq!(evidence.operations, 1);
    for (decision, expected) in [(HeldWrite::Discard, "old"), (HeldWrite::Commit, "new")] {
        let (hold, signal, write) = hold();
        let (put, ()) = tokio::join!(host.put("new", 30_000, Some(hold)), async {
            signal.await.unwrap();
            assert_eq!(host.read_at(SECOND_PATH), written("old"));
            write.send(decision).unwrap();
        });
        assert_eq!(
            put.unwrap().storage.map(|evidence| evidence.operations),
            Some(1)
        );
        assert_eq!(host.read_at(PATH), written(expected));
        assert_eq!(host.read_at(SECOND_PATH), written(expected));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_entry_quota_denial_reaches_the_guest_but_a_write_limit_rejects_the_call() {
    let mut limits = StorageLimits {
        max_write_bytes_per_call: 32,
        ..StorageLimits::default()
    };
    limits.fs.per_pool.max_files = 1;
    let host = Host::with_limits(Writes::Batch, limits).await;
    let denied = host.put("a", 30_000, None).await.unwrap_err();
    assert!(matches!(
        *denied.error,
        BrokerHostError::ProviderFailure { status: 7, .. }
    ));
    assert_eq!(denied.storage.unwrap().quota_denials, 1);
    let rejected = host.put("longer", 30_000, None).await.unwrap_err();
    assert!(matches!(
        *rejected.error,
        BrokerHostError::StorageCallRejected {
            reason: StorageRejection::Class(StorageFailureClass::Quota),
            ..
        }
    ));
    assert_eq!(host.workspace().pool().usage().files, 0);
}
