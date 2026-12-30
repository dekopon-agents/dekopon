#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests build runtimes and fail loudly"
)]

use std::io::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, BrokerInvocationFailure,
    BrokerInvocationOutput, BrokerProviderRegistry, StorageRejection, asset::AssetInputs,
};
use dekopon_capability::{
    ConversationLevel, ExecutionConstraints, ProposedInvocation, StorageAccess, StorageConstraints,
    StorageInterface, StorageIsolation, StorageScope, broker::AuthorizationGate,
};
use dekopon_core::{Actor, InvocationId, TraceId};
use dekopon_storage_host::{
    StorageBounds, StorageFailureClass, StorageGrant, StorageGrantRequest, StorageHost,
    StorageLimits,
};
use serde_json::json;
use tokio::sync::{oneshot, watch};
use tracing_subscriber::prelude::*;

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
        Self::with_limits(writes, StorageLimits::default(), StorageBounds::default()).await
    }

    async fn with_limits(writes: Writes, limits: StorageLimits, bounds: StorageBounds) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut component = tempfile::NamedTempFile::new().unwrap();
        component
            .write_all(workspace_component::wat(writes).as_bytes())
            .unwrap();
        let storage = StorageHost::open_with_bounds(
            directory.path().canonicalize().unwrap().join("storage"),
            limits,
            bounds,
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
        let invocation: InvocationId = format!("commit-{sequence}").parse().unwrap();
        let request = StorageGrantRequest::new(
            invocation.clone(),
            CAPABILITY.parse().unwrap(),
            PROVIDER.parse().unwrap(),
            StorageInterface::Workspace,
            StorageAccess::ReadWrite,
            StorageScope::SharedConversation,
            "ergo".parse().unwrap(),
            "slack",
            "scientist-slack",
            "c0cdh8pfhkk",
            "unused",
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
        cancel: Option<watch::Receiver<bool>>,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        self.invoke(
            text,
            timeout_ms,
            AssetInputs {
                cancel,
                ..Default::default()
            },
        )
        .await
    }

    async fn invoke(
        &self,
        text: &str,
        timeout_ms: u64,
        assets: AssetInputs,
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
                    TraceId::new(*b"wrkspc-commit-ts").unwrap(),
                    json!({ "text": text }),
                ),
                PROVIDER.parse().unwrap(),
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
            .invoke_with_storage(authorized, None, Some(grant), Default::default(), assets)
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

struct DelayWorker {
    caller: std::thread::ThreadId,
    ready: parking_lot::Mutex<Option<oneshot::Sender<mpsc::SyncSender<()>>>>,
}

impl DelayWorker {
    fn watches(
        &self,
        id: &tracing::span::Id,
        ctx: &tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
    ) -> bool {
        std::thread::current().id() != self.caller
            && ctx.metadata(id).unwrap().name() == "provider.invoke"
    }
}

impl tracing_subscriber::Layer<tracing_subscriber::Registry> for DelayWorker {
    fn on_exit(
        &self,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
    ) {
        if !self.watches(id, &ctx) {
            return;
        }
        let Some(ready) = self.ready.lock().take() else {
            return;
        };
        let (release, wait) = mpsc::sync_channel(1);
        ready.send(release).unwrap();
        wait.recv_timeout(Duration::from_secs(30)).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_workspace_worker_outliving_its_caller_preserves_timeout_and_disconnect() {
    let mut failures = Vec::new();
    for writes in [
        Writes::Staged,
        Writes::Queue(workspace_component::BATCH_INVOKE),
    ] {
        let host = Host::new(writes).await;
        host.put("old", 30_000, None).await.unwrap();
        let pool = host.workspace().pool();
        let files = pool.usage().files;
        for disconnect in [false, true] {
            let (ready, waiting) = oneshot::channel();
            let _guard = tracing_subscriber::registry()
                .with(DelayWorker {
                    caller: std::thread::current().id(),
                    ready: parking_lot::Mutex::new(Some(ready)),
                })
                .set_default();
            let (cancel, signal) = tokio::sync::watch::channel(false);
            let assets = AssetInputs {
                cancel: Some(signal),
                ..Default::default()
            };
            let call = host.invoke("aborted", 30_000, assets);
            tokio::pin!(call);
            let release = tokio::select! {
                result = &mut call => panic!("expected a pending workspace call, got {result:?}"),
                release = waiting => release.unwrap(),
            };
            assert!(pool.usage().files > files);
            if disconnect {
                cancel.send(true).unwrap();
            } else {
                tokio::time::advance(Duration::from_secs(30)).await;
            }
            let failure = call.await.unwrap_err();
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while pool.usage().files != files {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the worker drops every reservation");
            if !matches!(
                (disconnect, &*failure.error),
                (true, BrokerHostError::PeerDisconnected)
                    | (false, BrokerHostError::Timeout { .. })
            ) {
                failures.push(failure.error);
            }
            assert_eq!(host.read(), written("old"));
        }
        host.put("retry", 30_000, None).await.unwrap();
        assert_eq!(host.read(), written("retry"));
    }
    assert!(failures.is_empty(), "{failures:?}");
}

struct DelayAfter {
    calls: AtomicUsize,
    worker: DelayWorker,
}

impl tracing_subscriber::Layer<tracing_subscriber::Registry> for DelayAfter {
    fn on_exit(
        &self,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
    ) {
        if self.worker.watches(id, &ctx) && self.calls.fetch_sub(1, Ordering::Relaxed) == 1 {
            self.worker.on_exit(id, ctx);
        }
    }
}

fn pause_after(
    calls: usize,
) -> (
    tracing::subscriber::DefaultGuard,
    oneshot::Receiver<mpsc::SyncSender<()>>,
) {
    let (ready, waiting) = oneshot::channel();
    let guard = tracing_subscriber::registry()
        .with(DelayAfter {
            calls: AtomicUsize::new(calls),
            worker: DelayWorker {
                caller: std::thread::current().id(),
                ready: parking_lot::Mutex::new(Some(ready)),
            },
        })
        .set_default();
    (guard, waiting)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_cannot_publish_fails_the_invocation() {
    let host = Host::new(Writes::Staged).await;
    let (_guard, waiting) = pause_after(4);
    let (put, ()) = tokio::join!(host.put("new", 30_000, None), async {
        let release = waiting.await.unwrap();
        host.workspace().pool().create_directory(PATH).unwrap();
        release.send(()).unwrap();
    });
    let failure = put.unwrap_err();
    assert!(
        matches!(*failure.error, BrokerHostError::Storage { .. }),
        "{failure}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_component_commits_two_files_in_one_host_call_and_publishes_them_only_on_commit() {
    let host = Host::new(Writes::Queue(workspace_component::BATCH_INVOKE)).await;
    let put = host.put("old", 30_000, None).await.unwrap();
    assert_eq!(put.storage.unwrap().operations, 1);
    let assert_both = |text| {
        assert_eq!(host.read_at(PATH), written(text));
        assert_eq!(host.read_at(SECOND_PATH), written(text));
    };

    let (cancel, signal) = watch::channel(false);
    let (guard, waiting) = pause_after(1);
    let (put, release) = tokio::join!(host.put("new", 30_000, Some(signal)), async {
        let release = waiting.await.unwrap();
        cancel.send(true).unwrap();
        release
    });
    let failure = put.unwrap_err();
    release.send(()).unwrap();
    drop(guard);
    assert!(matches!(*failure.error, BrokerHostError::PeerDisconnected));
    assert_both("old");

    let (_guard, waiting) = pause_after(1);
    let (put, ()) = tokio::join!(host.put("new", 30_000, None), async {
        let release = waiting.await.unwrap();
        assert_both("old");
        release.send(()).unwrap();
    });
    assert_eq!(put.unwrap().storage.unwrap().operations, 1);
    assert_both("new");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_entry_quota_denial_reaches_the_guest_but_a_write_limit_rejects_the_call() {
    let bounds = StorageBounds {
        write_bytes_per_call: 36,
        ..StorageBounds::default()
    };
    let mut limits = StorageLimits::default();
    limits.fs.per_pool.max_files = 1;
    let host = Host::with_limits(
        Writes::Queue(workspace_component::BATCH_INVOKE),
        limits,
        bounds,
    )
    .await;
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

#[tokio::test(flavor = "multi_thread")]
async fn a_component_reads_its_private_file_before_the_directory_lands() {
    let host = Host::new(Writes::Queue(QUEUE_INVOKE)).await;
    let observer = host.workspace();
    let (_guard, waiting) = pause_after(3);
    let (put, ()) = tokio::join!(host.put("private", 30_000, None), async {
        let release = waiting.await.unwrap();
        assert_eq!(observer.stat(PATH).unwrap(), None);
        assert_eq!(observer.stat("out/x").unwrap(), None);
        release.send(()).unwrap();
    });
    assert_eq!(put.unwrap().storage.unwrap().operations, 3);
    let listing = observer.list(PATH, None, 10).unwrap();
    assert_eq!(listing.entries.len(), 1);
    assert_eq!(listing.entries[0].name, "x");
    assert_eq!(
        observer.open("out/x").unwrap().read_at(0, 1024).unwrap(),
        written("private").unwrap().as_bytes()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_component_condition_refused_at_finish_names_the_changed_path() {
    let host = Host::new(Writes::Queue(CONDITIONAL_INVOKE)).await;
    let other = host.workspace();
    let replace = || {
        let mut file = other
            .stage(PATH, dekopon_storage_host::StageFrom::Empty)
            .unwrap();
        file.write_at(0, b"same").unwrap();
        file.publish().unwrap();
    };
    replace();
    let (_guard, waiting) = pause_after(2);
    let (put, ()) = tokio::join!(host.put("conditional", 30_000, None), async {
        let release = waiting.await.unwrap();
        replace();
        release.send(()).unwrap();
    });
    let failure = put.unwrap_err();
    assert_eq!(
        failure.error.workspace_failure_detail(),
        Some(dekopon_core::ProviderFailureDetail::new("changed", "/out"))
    );
    assert_eq!(host.read().as_deref(), Some("same"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_workspace_component_is_refused_at_load() {
    let mut component = tempfile::NamedTempFile::new().unwrap();
    let legacy = workspace_component::wat(Writes::Staged)
        .replace("workspace@0.2.0", "workspace@0.1.3")
        .replace(" (case \"changed\")", "")
        .replace(" (param \"expect\" $expect)", "")
        .replace("$commit (param i32 i32 i32 i32)", "$commit (param i32 i32)")
        .replace("i32.const 0 i32.const 0 i32.const 2176", "i32.const 2176");
    let legacy = legacy
        .lines()
        .filter(|line| !line.contains("$ex") && !line.contains("$file"))
        .collect::<Vec<_>>()
        .join("\n");
    component.write_all(legacy.as_bytes()).unwrap();
    let error = BrokerProviderRegistry::load([component.path()], BrokerHostLimits::default())
        .await
        .unwrap_err();
    assert!(matches!(error, BrokerHostError::Instantiate { .. }));
    assert_eq!(
        error.to_string(),
        format!(
            "update provider {}: component imports instance `dekopon:storage/workspace@0.1.3`, but a matching implementation was not found in the linker",
            component.path().display()
        )
    );
}

const QUEUE_INVOKE: &str = r#"            (local $i i32)
            i32.const 2308 i32.const 1024 i32.store
            i32.const 2312 i32.const {path_len} i32.store
            i32.const 2332 i32.const 1 i32.store8
            i32.const 2336 i32.const 1056 i32.store
            i32.const 2340 i32.const 5 i32.store
            i32.const 2344 local.get 2 i32.store
            i32.const 2348 local.get 3 i32.store
            i32.const 2352 i32.const 1 i32.store8
            i32.const 2304 i32.const 2 i32.const 2112 call $queue
            i32.const 2112 i32.load8_u if i32.const 8 call $failed return end
            i32.const 1056 i32.const 5 i32.const 2048 call $open
            i32.const 2048 i32.load8_u if i32.const 9 call $failed return end
            i32.const 2056 i32.load i64.const 0 i32.const 1024 i32.const 2240 call $read
            i32.const 2240 i32.load8_u if i32.const 10 call $failed return end
            i32.const 2252 i32.load local.get 3 i32.ne if i32.const 11 call $failed return end
            loop $compare
                i32.const 2248 i32.load local.get $i i32.add i32.load8_u
                local.get 2 local.get $i i32.add i32.load8_u
                i32.ne if i32.const 12 call $failed return end
                local.get $i i32.const 1 i32.add local.tee $i local.get 3 i32.lt_u br_if $compare
            end"#;

const CONDITIONAL_INVOKE: &str = r#"            i32.const 1024 i32.const {path_len} i32.const 2048 call $open
            i32.const 2048 i32.load8_u if i32.const 9 call $failed return end
            i32.const 2304 i32.const 1 i32.store8
            i32.const 2308 i32.const 1024 i32.store
            i32.const 2312 i32.const {path_len} i32.store
            i32.const 2316 local.get 2 i32.store
            i32.const 2320 local.get 3 i32.store
            i32.const 2324 i32.const 2 i32.store8
            i32.const 2328 i32.const 2056 i32.load i32.store
            i32.const 2304 i32.const 1 i32.const 2112 call $queue
            i32.const 2112 i32.load8_u if i32.const 8 call $failed return end"#;
