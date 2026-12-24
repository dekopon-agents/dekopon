use super::*;
use crate::transport::TransportError;
use dekopon_agent::attachment::GeneratedAssetStore;
use dekopon_core::TaskOutcome;
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use std::sync::atomic::AtomicUsize;

struct Gate {
    fetches: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    bytes: &'static [u8],
}

impl Gate {
    fn open(bytes: &'static [u8]) -> Arc<Self> {
        Self::with_permits(bytes, tokio::sync::Semaphore::MAX_PERMITS)
    }

    fn stalled(bytes: &'static [u8]) -> Arc<Self> {
        Self::with_permits(bytes, 0)
    }

    fn with_permits(bytes: &'static [u8], permits: usize) -> Arc<Self> {
        Arc::new(Self {
            fetches: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(permits),
            bytes,
        })
    }

    fn fetches(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }
}

impl AssetFetcher for Gate {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            self.entered.notify_one();
            self.release
                .acquire()
                .await
                .expect("gate stays open")
                .forget();
            Ok(self.bytes.to_vec())
        })
    }
}

fn access(name: &str) -> AssetAccess {
    AssetAccess::persistent(
        ConversationKey::private(
            &"reviewer".parse().unwrap(),
            "dev",
            name,
            &"drn:tel:number::15550000001".parse().unwrap(),
        ),
        1,
        Arc::new(AssetFence::new()),
    )
}

fn store(budget: usize) -> Arc<AssetStore> {
    Arc::new(AssetStore::with_retention(
        8,
        Duration::from_secs(600),
        budget,
    ))
}

fn register(store: &AssetStore, access: &AssetAccess, size: Option<u64>) -> u64 {
    register_as(store, access, "input.png", "image/png", size)
}

fn register_as(
    store: &AssetStore,
    access: &AssetAccess,
    name: &str,
    mime: &str,
    size: Option<u64>,
) -> u64 {
    store
        .assets_for_access(
            access,
            vec![PendingAsset {
                name: name.into(),
                mime: mime.into(),
                size,
                source: Some(AssetSourceRef::Telegram {
                    file_id: "file".into(),
                }),
            }],
            Instant::now(),
        )
        .arrived[0]
}

fn session(store: &Arc<AssetStore>, access: &AssetAccess, gate: &Arc<Gate>) -> SessionAssets {
    SessionAssets::new(
        Arc::clone(store),
        access.clone(),
        Some(Arc::clone(gate) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    )
}

fn received(bytes: &[u8], encoding: AssetEncoding) -> (OwnedFd, NewAsset) {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut file, bytes).unwrap();
    (
        std::fs::File::open(file.path()).unwrap().into(),
        NewAsset {
            descriptor: 0,
            content_type: "image/png".to_owned(),
            encoding,
            bytes: bytes.len() as u64,
            sha256: "0".repeat(64),
            derivation: None,
        },
    )
}

fn downloading(store: &AssetStore) -> usize {
    store
        .entries
        .lock()
        .values()
        .flat_map(|entry| &entry.assets)
        .filter(|row| match row.state {
            Attachment::Downloading(_) => true,
            Attachment::Registered
            | Attachment::Resident(_)
            | Attachment::Evicted
            | Attachment::NotStored(_)
            | Attachment::PlatformGone => false,
        })
        .count()
}

async fn settle(store: &AssetStore, fixture_owned: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let tasks_empty = {
                let mut tasks = store.downloads.tasks.lock();
                while tasks.try_join_next().is_some() {}
                tasks.is_empty()
            };
            if tasks_empty
                && store.downloads.permits.available_permits()
                    == MAX_CONCURRENT_DOWNLOADS - fixture_owned
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("download tasks end");
}

async fn assert_idle(store: &AssetStore, bytes: usize) {
    settle(store, 0).await;
    assert_eq!(
        store.downloads.permits.available_permits(),
        MAX_CONCURRENT_DOWNLOADS
    );
    assert_eq!(downloading(store), 0);
    assert_eq!(store.retention.lock().bytes, bytes);
}

async fn stays_pending(future: &mut ResolveFuture<'_>) {
    assert!(
        tokio::time::timeout(Duration::from_millis(20), future)
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_asset_resolves_from_a_scoped_thread_outside_the_runtime() {
    let store = store(1024);
    let access = access("cold");
    let fetched_id = register(&store, &access, Some(10));
    let input_id = register(&store, &access, Some(10));
    let gate = Gate::open(b"pixels");
    let session = session(&store, &access, &gate);
    tokio::task::spawn_blocking(move || {
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let fetched = session.fetch(fetched_id).expect("a cold model fetch");
                    assert_eq!(fetched.data.read().unwrap(), b"pixels");
                    let resolved = session
                        .runtime
                        .block_on(session.resolve_input(input_id))
                        .expect("a cold provider input");
                    assert_eq!(resolved.row.bytes, Some(6));
                    assert_eq!(resolved.blob.read().unwrap(), b"pixels");
                })
                .join()
                .unwrap();
        });
    })
    .await
    .unwrap();
    assert_eq!(gate.fetches(), 2);
    assert_idle(&store, 6).await;
}

#[tokio::test(start_paused = true)]
async fn a_stalled_download_from_a_scoped_thread_times_out_with_the_fetch_timeout_text() {
    let store = store(1024);
    let access = access("deadline");
    let id = register(&store, &access, None);
    let gate = Gate::stalled(b"late");
    let session = session(&store, &access, &gate);
    let fetch = tokio::task::spawn_blocking(move || {
        std::thread::scope(|scope| scope.spawn(|| session.fetch(id)).join().unwrap())
    });
    gate.entered.notified().await;
    tokio::time::advance(ASSET_FETCH_TIMEOUT).await;
    assert_eq!(
        fetch.await.unwrap().unwrap_err(),
        format!("chat-asset:{id} could not be read (fetch-timeout).")
    );
    assert_idle(&store, 0).await;
    assert!(store.pin(&access, id, Recency::Keep).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_sole_waiter_while_it_waits_for_a_permit_returns_the_entry_to_registered() {
    let store = store(1024);
    let access = access("permit");
    let id = register(&store, &access, None);
    let gate = Gate::open(b"bytes");
    let session = session(&store, &access, &gate);
    let held = store
        .downloads
        .permits
        .acquire_many(MAX_CONCURRENT_DOWNLOADS as u32)
        .await
        .unwrap();
    let mut pending = session.resolve_input(id);
    stays_pending(&mut pending).await;
    assert_eq!(downloading(&store), 1);
    drop(pending);
    settle(&store, MAX_CONCURRENT_DOWNLOADS).await;
    drop(held);
    assert_idle(&store, 0).await;
    assert_eq!(gate.fetches(), 0);
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_sole_waiter_mid_download_aborts_the_task_and_frees_its_permit() {
    let store = store(1024);
    let access = access("streaming");
    let id = register(&store, &access, None);
    let gate = Gate::stalled(b"bytes");
    let session = session(&store, &access, &gate);
    let pending = session.resolve_input(id);
    let mut pending = pending;
    stays_pending(&mut pending).await;
    gate.entered.notified().await;
    assert_eq!(
        store.downloads.permits.available_permits(),
        MAX_CONCURRENT_DOWNLOADS - 1
    );
    drop(pending);
    assert_idle(&store, 0).await;
    assert_eq!(gate.fetches(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_waiter_leaves_the_other_waiter_its_download() {
    let store = store(1024);
    let access = access("two");
    let id = register(&store, &access, None);
    let gate = Gate::stalled(b"shared");
    let session = session(&store, &access, &gate);
    let mut first = session.resolve_input(id);
    let mut second = session.resolve_input(id);
    stays_pending(&mut first).await;
    stays_pending(&mut second).await;
    drop(first);
    gate.release.add_permits(1);
    let resolved = second.await.unwrap();
    assert_eq!(resolved.blob.read().unwrap(), b"shared");
    assert_eq!(resolved.row.bytes, Some(6));
    assert_eq!(gate.fetches(), 1);
    drop(resolved);
    assert_idle(&store, 6).await;
}

#[tokio::test(start_paused = true)]
async fn cancelling_every_waiter_lets_a_later_resolve_download_again() {
    let store = store(1024);
    let access = access("retry");
    let id = register(&store, &access, None);
    let gate = Gate::stalled(b"again");
    let session = session(&store, &access, &gate);
    let mut first = session.resolve_input(id);
    let mut second = session.resolve_input(id);
    stays_pending(&mut first).await;
    stays_pending(&mut second).await;
    drop((first, second));
    assert_idle(&store, 0).await;
    gate.release.add_permits(1);
    let resolved = session.resolve_input(id).await.unwrap();
    assert_eq!(resolved.blob.read().unwrap(), b"again");
    assert_eq!(gate.fetches(), 2);
    drop(resolved);
    assert_idle(&store, 5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_racing_a_completion_never_publishes_twice_or_strands_a_download() {
    let store = store(1024);
    let access = access("race");
    let gate = Gate::open(b"race");
    let session = session(&store, &access, &gate);
    for round in 0..32_usize {
        let id = register(&store, &access, None);
        let asset = store.get_access(&access, id, Instant::now()).unwrap();
        assert_eq!(
            store
                .retention
                .lock()
                .publication_count(&access.key, &asset),
            0
        );
        let before = gate.fetches();
        let mut pending = session.resolve_input(id);
        let _raced =
            tokio::time::timeout(Duration::from_micros(round as u64 * 50), &mut pending).await;
        drop(pending);
        let resolved = session.resolve_input(id).await.unwrap();
        assert_eq!(resolved.row.bytes, Some(4));
        assert_eq!(resolved.blob.read().unwrap(), b"race");
        assert_idle(&store, 4).await;
        assert_eq!(
            store
                .retention
                .lock()
                .publication_count(&access.key, &asset),
            1,
            "each round publishes its asset exactly once"
        );
        assert!((1..=2).contains(&(gate.fetches() - before)));
    }
    assert_idle(&store, 4).await;
}

#[tokio::test]
async fn an_idle_one_shot_releases_its_bytes_before_a_live_resident_is_evicted() {
    let store = store(6);
    let expired = AssetAccess::one_shot(access("expired").key.conversation, String::new());
    let live = access("live");
    let kept = register(&store, &live, Some(3));
    drop(store.admit(&live, kept, b"kkk").unwrap());
    let stale = register(&store, &expired, Some(3));
    drop(store.admit(&expired, stale, b"sss").unwrap());
    let now = Instant::now();
    store.assets_for_access(&live, Vec::new(), now + Duration::from_secs(300));
    store.assets_for_access(&live, Vec::new(), now + Duration::from_secs(600));
    assert!(store.get_access(&expired, stale, Instant::now()).is_none());
    let generated = SessionAssets::new(
        Arc::clone(&store),
        live.clone(),
        None,
        Handle::current(),
        NativeInputs::ALL,
    );
    let (descriptor, metadata) = received(b"ggg", AssetEncoding::Identity);
    generated
        .register(descriptor, &metadata, "image.edit", "invocation")
        .unwrap();
    assert!(store.pin(&live, kept, Recency::Keep).unwrap().is_some());
    assert_eq!(store.retention.lock().bytes, 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn five_generated_base64_images_spend_their_decoded_length_against_the_model_budget() {
    use super::retention_tests::{FetchScript, NoScripts};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
    use tracing_subscriber::prelude::*;

    let store = store(64 * 1024 * 1024);
    let session = Arc::new(SessionAssets::new(
        Arc::clone(&store),
        access("decoded"),
        None,
        Handle::current(),
        NativeInputs::ALL,
    ));
    let raw = vec![0; dekopon_core::asset::MAX_DECODED_ASSET_BYTES];
    let encoded = STANDARD.encode(&raw);
    for _ in 0..5 {
        let (descriptor, metadata) = received(encoded.as_bytes(), AssetEncoding::Base64);
        session
            .register(descriptor, &metadata, "image.edit", "invocation")
            .unwrap();
    }
    assert!(5 * raw.len() <= dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES);
    assert!(4 * encoded.len() > dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES);
    tokio::task::spawn_blocking(move || {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let model = FetchScript {
            calls: AtomicUsize::new(0),
            fetches: 9,
            last: Mutex::new(vec![]),
        };
        run_prompt_session(
            &model,
            &NoScripts,
            SessionInputs::new(
                "show each image",
                PromptLimits {
                    max_steps: 11,
                    max_capability_calls: 0,
                },
            )
            .with_assets(session.as_ref()),
            &[],
        )
        .0
        .unwrap();
        let charged = raw.len().to_string();
        for id in 1..=5_u64 {
            let id = id.to_string();
            assert_eq!(
                capture
                    .events_where(
                        "dekopon_agent::audit",
                        &[
                            ("audit.event", "agent.asset.fetched"),
                            ("asset.id", &id),
                            ("asset.bytes", &charged)
                        ]
                    )
                    .len(),
                1
            );
            assert!(
                capture
                    .events_where(
                        "dekopon_agent::audit",
                        &[("audit.event", "agent.asset.refused"), ("asset.id", &id)]
                    )
                    .is_empty()
            );
        }
    })
    .await
    .unwrap();
}

#[test]
fn a_download_spawned_after_runtime_shutdown_refuses_instead_of_deadlocking() {
    use std::task::{Context, Poll, Waker};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let handle = runtime.handle().clone();
    drop(runtime);
    let store = store(1024);
    let access = access("shutdown");
    let id = register(&store, &access, None);
    let session = SessionAssets::new(
        Arc::clone(&store),
        access,
        Some(Gate::open(b"never") as Arc<dyn AssetFetcher>),
        handle,
        NativeInputs::ALL,
    );
    let (done, finished) = std::sync::mpsc::channel();
    let _detached = std::thread::spawn(move || {
        let mut pending = session.resolve_input(id);
        let polled = pending
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        done.send(matches!(polled, Poll::Ready(Err(_)))).unwrap();
    });
    assert!(
        finished
            .recv_timeout(Duration::from_secs(5))
            .expect("resolve returns instead of deadlocking")
    );
}

#[test]
fn a_second_completion_keeps_the_resident_length_and_charges_once() {
    let store = store(1024);
    let access = access("twice");
    let id = register(&store, &access, Some(3));
    drop(store.admit(&access, id, b"aaa").unwrap());
    let second = store.admit(&access, id, b"bbbbb").unwrap();
    assert_eq!(second.read().unwrap(), b"aaa");
    assert_eq!(store.get_inventory(&access)[0].size, Some(3));
    assert_eq!(store.retention.lock().bytes, 3);
}

#[tokio::test]
async fn a_panicking_session_task_surfaces_only_its_class() {
    let error = tokio::task::spawn(async { panic!("asset store exploded") })
        .await
        .unwrap_err();
    assert!(matches!(
        TaskOutcome::from_join_error(error),
        TaskOutcome::Panicked
    ));
}

fn evict_with_pressure(store: &AssetStore, access: &AssetAccess, id: u64) {
    drop(store.admit(access, id, b"aaa").unwrap());
    let pressure = register(store, access, Some(3));
    drop(store.admit(access, pressure, b"bbb").unwrap());
    assert_eq!(
        store.pin(access, id, Recency::Keep),
        Err(BlobError::Reclaimed)
    );
}

struct FencedFetcher {
    access: AssetAccess,
    inner: Arc<dyn AssetFetcher>,
    calls: AtomicUsize,
}

impl AssetFetcher for FencedFetcher {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        limit: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        assert_eq!(
            self.access
                .with_active(|key| (key.generation, key.grant.as_str().to_owned())),
            Some((Some(1), "current-grant".into()))
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.fetch(source, limit)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_platform_refetch_uses_the_full_slack_uri_and_live_grant_once() {
    use crate::{
        config::SlackExperience,
        transport::{ChatTransport, slack::SlackTransport},
    };
    let peer = dekopon_test_support::LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\naaa",
    );
    let uri = format!("{}/prefix/files/F-private?download=1", peer.url());
    let transport = SlackTransport::new(
        "slack".into(),
        format!("{}/prefix", peer.url()),
        "fixture-app".into(),
        "fixture-bot".into(),
        SlackExperience::Classic,
    )
    .unwrap();
    let store = store(3);
    let mut access = access("slack-refetch");
    access.fence = Some(Arc::new(
        AssetFence::new().with_grant("current-grant".into()),
    ));
    access.key.grant = Arc::clone(&access.fence.as_ref().unwrap().grant);
    let id = store
        .assets_for_access(
            &access,
            vec![PendingAsset {
                name: "photo.png".into(),
                mime: "image/png".into(),
                size: Some(3),
                source: Some(AssetSourceRef::Slack {
                    file_id: "F-private".into(),
                    url: uri.clone(),
                }),
            }],
            Instant::now(),
        )
        .arrived[0];
    evict_with_pressure(&store, &access, id);
    let guarded = Arc::new(FencedFetcher {
        access: access.clone(),
        inner: transport.asset_fetcher().unwrap(),
        calls: AtomicUsize::new(0),
    });
    let session = SessionAssets::new(
        store,
        access,
        Some(Arc::clone(&guarded) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    );
    tokio::task::spawn_blocking(move || {
        let fetched = session.fetch(id).unwrap();
        assert_eq!(fetched.data.id(), id);
        assert_eq!(fetched.data.read().unwrap(), b"aaa");
    })
    .await
    .unwrap();
    assert_eq!(guarded.calls.load(Ordering::SeqCst), 1);
    let request = peer.request_text();
    let target = request
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    assert_eq!(format!("{}{}", peer.url(), target), uri);
    assert!(peer.recorded().is_empty());
    peer.join();
}

#[tokio::test]
async fn two_evicted_uses_join_one_download_and_keep_is_only_a_probe() {
    let store = store(3);
    let access = access("join-refetch");
    let id = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, id);
    let gate = Gate::stalled(b"aaa");
    let session = session(&store, &access, &gate);
    let used = store.retention.lock().index_snapshot();
    assert_eq!(
        store.pin(&access, id, Recency::Keep),
        Err(BlobError::Reclaimed)
    );
    assert_eq!(store.retention.lock().index_snapshot(), used);
    assert_eq!(gate.fetches(), 0);
    let first = session.resolve_input(id);
    let second = session.resolve_input(id);
    let release = async {
        gate.entered.notified().await;
        gate.release.add_permits(1);
    };
    let (first, second, ()) = tokio::join!(first, second, release);
    assert_eq!(first.unwrap().blob.read().unwrap(), b"aaa");
    assert_eq!(second.unwrap().blob.read().unwrap(), b"aaa");
    assert_eq!(gate.fetches(), 1);
}

#[tokio::test]
async fn a_retired_refetch_refuses_revoked_without_downloading() {
    let store = store(3);
    let access = access("revoked-refetch");
    let id = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, id);
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    access.fence.as_ref().unwrap().deactivate();
    assert_eq!(
        session
            .resolve_input(id)
            .await
            .map(|resolved| resolved.blob)
            .unwrap_err(),
        ChatAssetRefusal::Revoked
    );
    assert_eq!(gate.fetches(), 0);
}

struct ServiceFailure {
    error: fn() -> TransportError,
    calls: AtomicUsize,
}
impl ServiceFailure {
    fn new(error: fn() -> TransportError) -> Self {
        Self {
            error,
            calls: AtomicUsize::new(0),
        }
    }
}
impl AssetFetcher for ServiceFailure {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let error = (self.error)();
        Box::pin(async { Err(error) })
    }
}

#[tokio::test]
async fn platform_refusal_codes_name_platform_gone_and_other_codes_stay_retryable() {
    use crate::transport::MediaRefusal;
    fn service(code: &'static str) -> TransportError {
        TransportError::Service { code: code.into() }
    }
    fn typed(status: u16) -> TransportError {
        TransportError::AssetRefused {
            cause: match status {
                404 => MediaRefusal::Gone,
                status => MediaRefusal::Download { status },
            },
        }
    }
    type Failure = fn() -> TransportError;
    let failures: [(&str, Failure); 13] = [
        ("404", || service("404")),
        ("410", || service("410")),
        ("401", || service("401")),
        ("403", || service("403")),
        ("http-404", || service("http-404")),
        ("http-410", || service("http-410")),
        ("http-401", || service("http-401")),
        ("http-403", || service("http-403")),
        ("500", || service("500")),
        ("typed-gone", || typed(404)),
        ("typed-401", || typed(401)),
        ("typed-403", || typed(403)),
        ("typed-500", || typed(500)),
    ];
    for (code, error) in failures {
        let store = store(3);
        let access = access(code);
        let id = register(&store, &access, Some(3));
        evict_with_pressure(&store, &access, id);
        let session = SessionAssets::new(
            Arc::clone(&store),
            access.clone(),
            Some(Arc::new(ServiceFailure::new(error))),
            Handle::current(),
            NativeInputs::ALL,
        );
        let expected = if code.ends_with("500") {
            ChatAssetRefusal::Unavailable
        } else {
            ChatAssetRefusal::PlatformGone
        };
        assert_eq!(
            session
                .resolve_input(id)
                .await
                .map(|resolved| resolved.blob)
                .unwrap_err(),
            expected
        );
        assert_eq!(
            store.pin(&access, id, Recency::Keep),
            Err(BlobError::Reclaimed)
        );
        let listed = session
            .list(TextReader::Absent)
            .any(|line| line.starts_with(&format!("chat-asset:{id} —")));
        assert_eq!(listed, expected == ChatAssetRefusal::Unavailable);
        let gate = Gate::open(b"aaa");
        let retry = self::session(&store, &access, &gate)
            .resolve_input(id)
            .await;
        if code.ends_with("500") {
            assert_eq!(retry.unwrap().blob.read().unwrap(), b"aaa");
            assert_eq!(gate.fetches(), 1);
        } else {
            assert_eq!(
                retry.map(|resolved| resolved.blob).unwrap_err(),
                ChatAssetRefusal::PlatformGone
            );
            assert_eq!(gate.fetches(), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_refetch_timeout_leaves_evicted_and_the_next_use_retries() {
    let store = store(3);
    let access = access("timeout-refetch");
    let id = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, id);
    let gate = Gate::stalled(b"aaa");
    let session = session(&store, &access, &gate);
    assert_eq!(
        session
            .resolve_input(id)
            .await
            .map(|resolved| resolved.blob)
            .unwrap_err(),
        ChatAssetRefusal::Unavailable
    );
    assert_eq!(
        store.pin(&access, id, Recency::Keep),
        Err(BlobError::Reclaimed)
    );
    gate.release.add_permits(1);
    assert_eq!(
        session
            .resolve_input(id)
            .await
            .unwrap()
            .blob
            .read()
            .unwrap(),
        b"aaa"
    );
    assert_eq!(gate.fetches(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn generated_intake_is_silent_and_use_names_eviction_or_oversize() {
    let store = store(3);
    let access = access("generated-refusal");
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    let (fd, metadata) = received(b"aaa", AssetEncoding::Identity);
    let generated = session
        .register(fd, &metadata, "asset.draw", "one")
        .unwrap();
    let pressure = register(&store, &access, Some(3));
    drop(store.admit(&access, pressure, b"bbb").unwrap());
    assert_eq!(
        session
            .resolve_input(generated)
            .await
            .map(|resolved| resolved.blob)
            .unwrap_err(),
        ChatAssetRefusal::Evicted
    );
    let (fd, metadata) = received(b"toolarge", AssetEncoding::Identity);
    let not_stored = session
        .register(fd, &metadata, "asset.draw", "two")
        .unwrap();
    assert_eq!(
        session
            .resolve_input(not_stored)
            .await
            .map(|resolved| resolved.blob)
            .unwrap_err(),
        ChatAssetRefusal::AssetTooLarge {
            asset: not_stored,
            size: 8,
            limit: 3
        }
    );
    assert_eq!(
        session.list(TextReader::Absent).collect::<Vec<_>>(),
        [format!(
            "chat-asset:{pressure} — input.png (image/png, 3 B)"
        )]
    );
    let text = tokio::task::spawn_blocking(move || session.fetch(generated).unwrap_err())
        .await
        .unwrap();
    assert!(text.contains("evicted"), "{text}");
    assert_eq!(gate.fetches(), 0);
}

struct HistoryModel {
    inner: dekopon_model::blocking::BlockingModel,
    id: u64,
    calls: AtomicUsize,
}
impl dekopon_model::model::ChatModel for HistoryModel {
    fn complete(
        &self,
        messages: &[dekopon_model::model::ModelMessage],
        tools: &[dekopon_model::model::ModelTool],
        options: &dekopon_model::model::CompletionOptions,
        on_event: &mut (dyn FnMut(dekopon_model::TurnEvent) -> std::ops::ControlFlow<()> + Send),
    ) -> Result<dekopon_model::model::AssistantTurn, dekopon_model::error::InferenceError> {
        use dekopon_model::model::{AssistantTurn, ModelFunctionCall, ModelToolCall};
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let (name, arguments) = match call {
            0 => ("fetch_chat_asset", serde_json::json!({"id": self.id})),
            1 => ("bash", serde_json::json!({"command": "evict"})),
            _ => return self.inner.complete(messages, tools, options, on_event),
        };
        Ok(AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: format!("call-{call}").into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: name.into(),
                    arguments: arguments.to_string(),
                },
            }],
            None,
        ))
    }
}

struct HistoryPressure {
    store: Arc<AssetStore>,
    access: AssetAccess,
    id: u64,
}
impl dekopon_agent::prompt::ScriptRuntime for HistoryPressure {
    fn capability_calls_used(&self) -> u32 {
        0
    }
    fn run_script(&self, script: &str, _participant: Option<&str>) -> dekopon_shell::ScriptOutcome {
        assert_eq!(script, "evict");
        evict_with_pressure(&self.store, &self.access, self.id);
        dekopon_shell::ScriptOutcome {
            output: String::new(),
            exit_code: dekopon_process::ExitCode::SUCCESS,
            truncated: false,
            capability_calls: 0,
            steps: 1,
            whole: None,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn encoding_a_history_image_refills_bytes_or_reports_platform_gone() {
    use dekopon_model::{blocking::BlockingModel, inference::ModelClient, openai::OpenAiClient};
    use tracing_subscriber::prelude::*;
    for gone in [false, true] {
        let store = store(3);
        let access = access("history-refetch");
        let id = register(&store, &access, Some(3));
        drop(store.admit(&access, id, b"aaa").unwrap());
        let gate = Gate::open(b"aaa");
        let mut session = session(&store, &access, &gate);
        let service = Arc::new(ServiceFailure::new(|| TransportError::Service {
            code: "404".into(),
        }));
        if gone {
            session.fetcher = Some(Arc::clone(&service) as Arc<dyn AssetFetcher>);
        }
        let response = br#"{"choices":[{"message":{"role":"assistant","content":"seen"},"finish_reason":"stop"}]}"#;
        let response = [format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).into_bytes(), response.to_vec()].concat();
        let peer = dekopon_test_support::LoopbackServer::once(&response);
        let model = OpenAiClient::new(peer.url(), "fixture", None, Duration::from_secs(5), &[])
            .unwrap()
            .with_streaming(false);
        let (_, cancel) = tokio::sync::watch::channel(false);
        let model = BlockingModel::new(
            Arc::new(ModelClient::OpenAiCompatible(model)),
            Handle::current(),
            cancel,
            Duration::from_secs(5),
        );
        tokio::task::spawn_blocking(move || {
            let capture = dekopon_test_support::CaptureLayer::workspace();
            let _guard = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let model = HistoryModel {
                inner: model,
                id,
                calls: AtomicUsize::new(0),
            };
            let runtime = HistoryPressure { store, access, id };
            dekopon_agent::prompt::run_prompt_session(
                &model,
                &runtime,
                dekopon_agent::prompt::SessionInputs::new(
                    "show the photo, then use the script",
                    dekopon_agent::prompt::PromptLimits {
                        max_steps: 3,
                        max_capability_calls: 0,
                    },
                )
                .with_assets(&session),
                &[],
            )
            .0
            .unwrap();
            assert_eq!(model.calls.load(Ordering::SeqCst), 3);
            let text = peer.request_text();
            let body: serde_json::Value =
                serde_json::from_str(text.split_once("\r\n\r\n").unwrap().1).unwrap();
            let part = body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .find(|part| {
                    part["type"] == "image_url"
                        || part["text"]
                            .as_str()
                            .is_some_and(|text| text.contains("was released"))
                })
                .unwrap();
            if gone {
                assert_eq!(service.calls.load(Ordering::SeqCst), 1);
                assert_eq!(part["type"], "text");
                assert!(part["text"].as_str().unwrap().contains("was released"));
                assert!(capture.records().iter().any(|record| {
                    record.field("audit.event") == Some("agent.asset.refused")
                        && record
                            .field("reason")
                            .unwrap_or_default()
                            .contains("platform-gone")
                }));
                let events = capture.events_where(
                    "dekopon_gatewayd::audit",
                    &[
                        ("audit.event", "gateway.asset.refetch"),
                        ("outcome", "platform-gone"),
                    ],
                );
                assert_eq!(events.len(), 1);
            } else {
                assert_eq!(part["type"], "image_url");
                assert_eq!(part["image_url"]["url"], "data:image/png;base64,YWFh");
                assert_eq!(gate.fetches(), 1);
            }
            assert!(peer.recorded().is_empty());
            peer.join();
        })
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inventory_accounting_matches_the_fitted_note_and_distinct_uses() {
    use dekopon_agent::prompt::{PromptLimits, SessionInputs, run_prompt_session};
    use tracing_subscriber::prelude::*;
    let store = store(6);
    let access = access("inventory-metrics");
    let first = register(&store, &access, Some(3));
    let second = register(&store, &access, Some(3));
    drop(store.admit(&access, first, b"aaa").unwrap());
    drop(store.admit(&access, second, b"bbb").unwrap());
    let failed = register(&store, &access, Some(7));
    assert_eq!(
        store.admit(&access, failed, b"ccccccc"),
        Err(BlobError::TooLarge)
    );
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    let registered = Registered {
        inventory: store.inventory(&access),
        arrived: vec![second],
    };
    let note = reference_note(&registered, NativeInputs::ALL, TextReader::AssetCat, 16384);
    session.inventory.lock().note(&note, &registered);
    tokio::task::spawn_blocking(move || {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let numeric = NumericEvents::default();
        let _guard = tracing_subscriber::registry()
            .with(numeric.clone())
            .with(capture.clone())
            .set_default();
        let model = dekopon_test_support::ScriptedStreamModel::scripted(
            vec![],
            dekopon_model::model::AssistantTurn::new(Some("seen".into()), vec![], None),
        );
        model.release_next();
        Handle::current()
            .block_on(session.resolve_input(first))
            .unwrap();
        Handle::current()
            .block_on(session.resolve_input(first))
            .unwrap();
        assert_eq!(
            Handle::current()
                .block_on(session.resolve_input(failed))
                .map(|resolved| resolved.blob)
                .unwrap_err(),
            ChatAssetRefusal::AssetTooLarge {
                asset: failed,
                size: 7,
                limit: 6
            }
        );
        let bytes = note.text.len();
        run_prompt_session(
            &model,
            &super::retention_tests::NoScripts,
            SessionInputs::new(
                &note.text,
                PromptLimits {
                    max_steps: 1,
                    max_capability_calls: 0,
                },
            )
            .with_assets(&session),
            &[],
        )
        .0
        .unwrap();
        let records = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "accounting.model.turn")],
        );
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].field("asset.inventory.count"), Some("3"));
        assert_eq!(
            records[0].field("asset.inventory.bytes"),
            Some(bytes.to_string().as_str())
        );
        assert_eq!(records[0].field("asset.inventory.referenced"), Some("1"));
        assert_eq!(records[0].field("asset.inventory.omitted"), Some("0"));
        let events = numeric.0.lock();
        let event = events
            .iter()
            .find(|event| event.name == "accounting.model.turn")
            .unwrap();
        assert_eq!(event.numbers.get("asset.inventory.count"), Some(&3));
        assert_eq!(
            event.numbers.get("asset.inventory.bytes"),
            Some(&(bytes as u64))
        );
        assert_eq!(event.numbers.get("asset.inventory.referenced"), Some(&1));
        assert_eq!(event.numbers.get("asset.inventory.omitted"), Some(&0));
    })
    .await
    .unwrap();
}

#[derive(Clone, Default)]
struct NumericEvents(Arc<Mutex<Vec<NumericEvent>>>);
#[derive(Default)]
struct NumericEvent {
    name: String,
    numbers: std::collections::BTreeMap<String, u64>,
}
impl tracing::field::Visit for NumericEvent {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "audit.event" {
            self.name = value.to_owned();
        }
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.numbers.insert(field.name().into(), value);
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.numbers
            .insert(field.name().into(), u64::try_from(value).unwrap());
    }
    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for NumericEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = NumericEvent::default();
        event.record(&mut fields);
        self.0.lock().push(fields);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn asset_mutation_records_are_once_numeric_and_exclude_slack_sources() {
    use tracing_subscriber::prelude::*;
    let store = store(3);
    let access = access("store-records");
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    tokio::task::spawn_blocking(move || {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let numeric = NumericEvents::default();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .with(numeric.clone())
            .set_default();
        let secret_url = "https://files.slack.com/files-pri/T-private/F-secret?token=bearer";
        let id = store
            .assets_for_access(
                &access,
                vec![PendingAsset {
                    name: "private.png".into(),
                    mime: "image/png".into(),
                    size: Some(3),
                    source: Some(AssetSourceRef::Slack {
                        file_id: "F-secret".into(),
                        url: secret_url.into(),
                    }),
                }],
                Instant::now(),
            )
            .arrived[0];
        evict_with_pressure(&store, &access, id);
        let resolved = Handle::current()
            .block_on(session.resolve_input(id))
            .unwrap();
        assert_eq!(resolved.blob.read().unwrap(), b"aaa");
        let (fd, metadata) = received(b"oversize", AssetEncoding::Identity);
        session
            .register(fd, &metadata, "asset.draw", "one")
            .unwrap();
        for (name, count) in [
            ("gateway.asset.evicted", 2),
            ("gateway.asset.refetch", 1),
            ("gateway.asset.store_failed", 1),
        ] {
            let records = capture.events_where("dekopon_gatewayd::audit", &[("audit.event", name)]);
            assert_eq!(records.len(), count, "{name}");
            let events = numeric.0.lock();
            let events: Vec<_> = events.iter().filter(|event| event.name == name).collect();
            assert_eq!(events.len(), count);
            for event in events {
                assert_eq!(event.numbers.get("asset.store.budget_bytes"), Some(&3));
                assert!(event.numbers.contains_key("asset.store.bytes"));
                if name != "gateway.asset.refetch" {
                    assert!(event.numbers.contains_key("asset.bytes"));
                }
            }
        }
        assert_eq!(
            capture.events_where(
                "dekopon_gatewayd::audit",
                &[("audit.event", "gateway.asset.refetch")]
            )[0]
            .field("outcome"),
            Some("refetched")
        );
        for sensitive in [secret_url, "F-secret", "T-private", "bearer"] {
            assert!(!capture.text().contains(sensitive));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_refetch_readmission_names_store_failed_and_does_not_retry_storage() {
    let store = store(3);
    let access = access("readmission");
    let id = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, id);
    let pressure = store.inventory(&access).last().unwrap().id;
    let pin = store
        .pin(&access, pressure, Recency::Keep)
        .unwrap()
        .unwrap();
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    for _ in 0..2 {
        assert_eq!(
            session
                .resolve_input(id)
                .await
                .map(|resolved| resolved.blob)
                .unwrap_err(),
            ChatAssetRefusal::StoreFailed
        );
    }
    assert_eq!(gate.fetches(), 1);
    assert_eq!(pin.read().unwrap(), b"bbb");
}

#[tokio::test]
async fn a_refetch_waiting_for_a_permit_rechecks_revocation_before_the_transport() {
    use tracing_subscriber::prelude::*;
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let store = store(3);
    let access = access("queued-revocation");
    let id = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, id);
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    let permits = store.downloads.permits.acquire_many(2).await.unwrap();
    let mut use_asset = session.resolve_input(id);
    assert!(futures_util::poll!(&mut use_asset).is_pending());
    tokio::task::yield_now().await;
    access.fence.as_ref().unwrap().deactivate();
    drop(permits);
    assert_eq!(
        use_asset.await.map(|resolved| resolved.blob).unwrap_err(),
        ChatAssetRefusal::Revoked
    );
    assert_eq!(gate.fetches(), 0);
    let records = capture.events_where(
        "dekopon_gatewayd::audit",
        &[("audit.event", "gateway.asset.refetch")],
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].field("outcome"), Some("revoked"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_larger_refill_cannot_sneak_duplicate_history_images_past_the_request_budget() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    let store = store(64 * 1024 * 1024);
    let access = access("changed-length");
    let id = register(&store, &access, Some(3));
    drop(store.admit(&access, id, b"aaa").unwrap());
    let gate = Gate::open(b"aaaa");
    let session = session(&store, &access, &gate);
    tokio::task::spawn_blocking(move || {
        let original = session.fetch(id).unwrap();
        let text_bytes = 256 * 1024;
        let mut parts = Vec::new();
        for index in 0..5 {
            let size = dekopon_core::asset::MAX_DECODED_ASSET_BYTES
                - if index == 0 { text_bytes + 3 } else { 0 };
            let carried = register(&store, &access, Some(size as u64));
            drop(
                store
                    .admit(&access, carried, &vec![index as u8; size])
                    .unwrap(),
            );
            let image = session.fetch(carried).unwrap();
            parts.push(ContentPart::Image {
                mime: image.mime,
                data: image.data,
            });
        }
        {
            let mut entries = store.entries.lock();
            let row = row_mut(&mut entries, &access.key, id).unwrap();
            store
                .retention
                .lock()
                .evict((access.key.clone(), id), row)
                .unwrap();
        }
        for _ in 0..2 {
            parts.push(ContentPart::Image {
                mime: original.mime.clone(),
                data: original.data.clone(),
            });
        }
        let mut messages = vec![
            ModelMessage::user_with_parts(parts),
            ModelMessage::tool("text", "t".repeat(text_bytes)),
        ];
        let request = session.prepare_request(&mut messages, text_bytes);
        let parts = messages[0].parts().unwrap();
        for part in &parts[5..] {
            match part {
                ContentPart::Text(text) => assert!(text.contains("40 MiB decoded asset limit")),
                ContentPart::Image { .. }
                | ContentPart::File { .. }
                | ContentPart::Audio { .. } => {
                    panic!("the larger refill must not cross the byte budget")
                }
            }
        }
        assert_eq!(request.pins.len(), 5);
        assert_eq!(gate.fetches(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn revoked_resident_unknown_and_history_uses_emit_no_refetch_record() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    use tracing_subscriber::prelude::*;
    let store = store(3);
    let access = access("revoked-resident");
    let id = register(&store, &access, Some(3));
    drop(store.admit(&access, id, b"aaa").unwrap());
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    tokio::task::spawn_blocking(move || {
        let image = session.fetch(id).unwrap();
        let original = vec![ModelMessage::user_with_parts(vec![ContentPart::Image {
            mime: image.mime,
            data: image.data,
        }])];
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        access.fence.as_ref().unwrap().deactivate();
        for number in [id, 999] {
            let refusal = session.fetch(number).unwrap_err();
            assert_eq!(refusal.matches("revoked").count(), 1);
        }
        for _ in 0..2 {
            session.prepare_request(&mut original.clone(), 0);
        }
        assert!(
            capture
                .events_where(
                    "dekopon_gatewayd::audit",
                    &[("audit.event", "gateway.asset.refetch")]
                )
                .is_empty()
        );
        assert_eq!(gate.fetches(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn resident_generated_history_bytes_are_pinned_before_an_earlier_inbound_refill() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    let store = store(3);
    let access = access("preserve-generated");
    let id = register(&store, &access, Some(3));
    drop(store.admit(&access, id, b"aaa").unwrap());
    let gate = Gate::open(b"aaa");
    let session = session(&store, &access, &gate);
    tokio::task::spawn_blocking(move || {
        let inbound = session.fetch(id).unwrap();
        let (fd, metadata) = received(b"bbb", AssetEncoding::Identity);
        let generated = session
            .register(fd, &metadata, "asset.draw", "one")
            .unwrap();
        let generated = session.fetch(generated).unwrap();
        let mut messages = vec![ModelMessage::user_with_parts(vec![
            ContentPart::Image {
                mime: inbound.mime,
                data: inbound.data,
            },
            ContentPart::Image {
                mime: generated.mime,
                data: generated.data,
            },
        ])];
        let request = session.prepare_request(&mut messages, 0);
        let parts = messages[0].parts().unwrap();
        match &parts[1] {
            ContentPart::Image { data, .. } => assert_eq!(data.read().unwrap(), b"bbb"),
            ContentPart::Text(_) | ContentPart::File { .. } | ContentPart::Audio { .. } => {
                panic!("resident generated image must survive")
            }
        }
        assert!(matches!(&parts[0], ContentPart::Text(text) if text.contains("store-failed")));
        assert_eq!(request.pins.len(), 1);
        assert_eq!(gate.fetches(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn platform_gone_is_cached_across_later_history_requests() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    let store = store(3);
    let access = access("gone-history");
    let id = register(&store, &access, Some(3));
    drop(store.admit(&access, id, b"aaa").unwrap());
    let service = Arc::new(ServiceFailure::new(|| TransportError::Service {
        code: "404".into(),
    }));
    let session = SessionAssets::new(
        Arc::clone(&store),
        access.clone(),
        Some(Arc::clone(&service) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    );
    tokio::task::spawn_blocking(move || {
        let image = session.fetch(id).unwrap();
        let original = vec![ModelMessage::user_with_parts(vec![ContentPart::Image { mime: image.mime, data: image.data }])];
        evict_with_pressure(&store, &access, id);
        for _ in 0..3 {
            let mut messages = original.clone();
            session.prepare_request(&mut messages, 0);
            assert!(matches!(&messages[0].parts().unwrap()[0], ContentPart::Text(text) if text.contains("platform-gone")));
        }
        assert_eq!(service.calls.load(Ordering::SeqCst), 1);
    }).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn history_refills_share_one_total_fetch_deadline() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    let store = store(3);
    let access = access("history-deadline");
    let first = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, first);
    let second = register(&store, &access, Some(3));
    evict_with_pressure(&store, &access, second);
    let gate = Gate::stalled(b"aaa");
    let session = session(&store, &access, &gate);
    let mut messages = vec![ModelMessage::user_with_parts(
        [first, second]
            .into_iter()
            .map(|id| ContentPart::Image {
                mime: "image/png".into(),
                data: session.reference(id, 3),
            })
            .collect(),
    )];
    let start = tokio::time::Instant::now();
    let prepare = tokio::task::spawn_blocking(move || session.prepare_request(&mut messages, 0));
    gate.entered.notified().await;
    tokio::time::advance(ASSET_FETCH_TIMEOUT).await;
    let request = prepare.await.unwrap();
    assert!(request.pins.is_empty());
    assert_eq!(tokio::time::Instant::now() - start, ASSET_FETCH_TIMEOUT);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_larger_history_refill_counts_retained_text_against_the_same_byte_budget() {
    use dekopon_model::model::{ContentPart, ModelMessage};
    struct FullSizeImage(AtomicUsize);
    impl AssetFetcher for FullSizeImage {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(vec![b'z'; dekopon_core::asset::MAX_DECODED_ASSET_BYTES]) })
        }
    }
    let store = store(64 * 1024 * 1024);
    let access = access("text-and-refill");
    let fetcher = Arc::new(FullSizeImage(AtomicUsize::new(0)));
    let session = SessionAssets::new(
        Arc::clone(&store),
        access.clone(),
        Some(Arc::clone(&fetcher) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    );
    tokio::task::spawn_blocking(move || {
        let text_bytes = 256 * 1024;
        let mut parts = Vec::new();
        let mut smaller = 0;
        for index in 0..5 {
            let size = dekopon_core::asset::MAX_DECODED_ASSET_BYTES - if index == 4 { text_bytes } else { 0 };
            let id = register(&store, &access, Some(size as u64));
            drop(store.admit(&access, id, &vec![index as u8; size]).unwrap());
            let image = session.fetch(id).unwrap();
            parts.push(ContentPart::Image { mime: image.mime, data: image.data });
            smaller = id;
        }
        {
            let mut entries = store.entries.lock();
            let row = row_mut(&mut entries, &access.key, smaller).unwrap();
            store.retention.lock().evict((access.key.clone(), smaller), row).unwrap();
        }
        let mut messages = vec![ModelMessage::user_with_parts(parts), ModelMessage::tool("text", "t".repeat(text_bytes))];
        let request = session.prepare_request(&mut messages, text_bytes);
        let parts = messages[0].parts().unwrap();
        assert!(matches!(&parts[4], ContentPart::Text(text) if text.contains("40 MiB decoded asset limit")));
        assert_eq!(request.pins.len(), 4);
        assert_eq!(messages[1].content().unwrap().len(), text_bytes);
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 1);
    }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn documents_and_pictures_fetch_up_to_one_hundred_mib() {
    use dekopon_agent::attachment::{ChatAssetRefusal, ChatAssetSource as _};
    struct Limits(parking_lot::Mutex<Vec<u64>>);
    impl AssetFetcher for Limits {
        fn fetch(
            &self,
            source: &AssetSourceRef,
            max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            self.0.lock().push(max_bytes);
            let png =
                matches!(source, AssetSourceRef::WhatsApp { mime, .. } if mime == "image/png");
            let bytes = if png {
                b"\x89PNG\r\n\x1a\n".to_vec()
            } else {
                b"%PDF-1.7\n".to_vec()
            };
            Box::pin(async move { Ok(bytes) })
        }
    }
    const DOCUMENT: u64 = 100 * 1024 * 1024;
    let store = store(1 << 30);
    let access = access("document-limit");
    let fetcher = Arc::new(Limits(parking_lot::Mutex::new(Vec::new())));
    let session = SessionAssets::new(
        Arc::clone(&store),
        access.clone(),
        Some(Arc::clone(&fetcher) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    );
    let pending = |name: &str, mime: &str, size| PendingAsset {
        name: name.into(),
        mime: mime.into(),
        size: Some(size),
        source: Some(AssetSourceRef::WhatsApp {
            media_id: name.into(),
            mime: mime.into(),
        }),
    };
    let mut ids: Vec<u64> = store
        .assets_for_access(
            &access,
            vec![
                pending("fits.pdf", "application/pdf", DOCUMENT),
                pending("over.pdf", "application/pdf", DOCUMENT + 1),
                pending("photo.png", "image/png", 8),
                pending("over.png", "image/png", DOCUMENT + 1),
            ],
            Instant::now(),
        )
        .inventory
        .iter()
        .map(|asset| asset.id)
        .collect();
    ids.sort_unstable();
    let [fits, over, photo, over_photo] = ids[..] else {
        panic!("four registered assets");
    };
    assert!(session.resolve_input(fits).await.is_ok());
    assert!(matches!(
        session.resolve_input(over).await,
        Err(ChatAssetRefusal::AssetTooLarge { asset, size, limit: DOCUMENT }) if asset == over && size == DOCUMENT + 1
    ));
    drop(session.resolve_input(photo).await);
    let refused = session.resolve_input(over_photo).await.err().unwrap();
    assert_eq!(
        refused.note(),
        format!(
            "The gateway cannot read chat-asset:{over_photo}. It is at least 104857601 bytes, over the 104857600 byte limit. Ask for a smaller copy or an extract from the original."
        )
    );
    let looked = tokio::task::spawn_blocking(move || session.fetch(over_photo).unwrap_err())
        .await
        .unwrap();
    assert_eq!(looked, refused.note());
    assert_eq!(*fetcher.0.lock(), [DOCUMENT, DOCUMENT]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_picture_too_large_to_look_at_still_reaches_a_command() {
    const BIG: usize = 15 * 1024 * 1024;
    const REFUSED: &str = "cannot be opened: a picture over 8.0 MB is too large to look at. Have a command make a smaller copy or a crop, then open that.";
    for reported in [Some(BIG as u64), None] {
        let store = store(1 << 30);
        let access = access("large-picture");
        let id = register(&store, &access, reported);
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.resize(BIG, 0);
        let gate = Gate::open(Box::leak(png.into_boxed_slice()));
        let session = Arc::new(session(&store, &access, &gate));
        let viewer = Arc::clone(&session);
        let refusal = tokio::task::spawn_blocking(move || viewer.fetch(id).unwrap_err())
            .await
            .unwrap();
        assert_eq!(refusal, format!("chat-asset:{id} {REFUSED}"));
        assert_eq!(gate.fetches(), usize::from(reported.is_none()));
        let input = session.resolve_input(id).await.unwrap();
        assert_eq!(input.blob.read().unwrap().len(), BIG);
        assert_eq!(gate.fetches(), 1);
        assert_eq!(
            session.list(TextReader::Absent).collect::<Vec<_>>(),
            [format!(
                "chat-asset:{id} — input.png (image/png, 15.0 MB) — too large to look at (over 8.0 MB); a command can take it as chat-asset:{id}"
            )]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gif_is_refused_for_looking_before_any_download_and_still_reaches_a_command() {
    const GIF: &[u8] = include_bytes!("../../tests/fixtures/media/cat-gallop-animated.gif");
    let document = dekopon_model::asset::MAX_ATTACHMENT_BYTES as u64;
    for (reported, size) in [
        (Some(GIF.len() as u64), kibibytes(GIF.len() as u64)),
        (Some(MAX_VIEWED_IMAGE_BYTES + 1), "8.0 MB".to_owned()),
        (None, "size unknown".to_owned()),
    ] {
        let store = store(1 << 30);
        let access = access("gif");
        let id = register_as(&store, &access, "input.gif", "image/gif", reported);
        let gate = Gate::open(GIF);
        let session = Arc::new(session(&store, &access, &gate));
        let look = || {
            let viewer = Arc::clone(&session);
            tokio::task::spawn_blocking(move || viewer.fetch(id).unwrap_err())
        };
        let refused = format!(
            "chat-asset:{id} cannot be opened: a GIF can't be looked at while it moves. Have a command make a still of its frames, then open that."
        );
        assert_eq!(look().await.unwrap(), refused);
        assert_eq!(gate.fetches(), 0);
        assert_eq!(
            session.list(TextReader::Absent).collect::<Vec<_>>(),
            [format!(
                "chat-asset:{id} — input.gif (image/gif, {size}) — a GIF can't be looked at while it moves; a command can take it as chat-asset:{id}"
            )]
        );
        let input = session.resolve_input(id).await.unwrap();
        assert_eq!(input.blob.read().unwrap(), GIF);
        assert_eq!(gate.fetches(), 1);
        assert_eq!(look().await.unwrap(), refused);
    }
    let store = store(1 << 30);
    let access = access("gif-no-command-can-take");
    let id = register_as(
        &store,
        &access,
        "input.gif",
        "image/gif",
        Some(document + 1),
    );
    let gate = Gate::open(GIF);
    let session = session(&store, &access, &gate);
    let input = session.resolve_input(id).await.err().unwrap().note();
    let looked = tokio::task::spawn_blocking(move || session.fetch(id).unwrap_err())
        .await
        .unwrap();
    assert_eq!(looked, input);
    assert_eq!(gate.fetches(), 0);
}

#[test]
fn a_command_can_take_any_picture_or_document_up_to_the_document_ceiling() {
    let document = dekopon_model::asset::MAX_ATTACHMENT_BYTES as u64;
    for mime in [
        "image/png",
        "image/heic",
        "image/avif",
        "image/svg+xml",
        "Image/JPEG; quality=high",
        " image/webp",
        "application/pdf",
        "text/plain; charset=utf-8",
        "video/mp4",
        "imagefile",
    ] {
        assert_eq!(byte_limit(mime, None), document, "{mime}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn heard_audio_from_any_transport_keeps_the_eight_mib_ceiling() {
    const LIMIT: usize = dekopon_core::asset::MAX_DECODED_ASSET_BYTES;
    let store = store(1 << 30);
    let access = access("slack-audio");
    let id = store
        .assets_for_access(
            &access,
            vec![PendingAsset {
                name: "clip.ogg".into(),
                mime: "audio/ogg".into(),
                size: None,
                source: Some(AssetSourceRef::Slack {
                    file_id: "F0123".into(),
                    url: "https://files.example.internal/clip.ogg".into(),
                }),
            }],
            Instant::now(),
        )
        .arrived[0];
    let gate = Gate::open(Box::leak(vec![b'O'; LIMIT + 1].into_boxed_slice()));
    let mut session = session(&store, &access, &gate);
    session.native_inputs.audio = [dekopon_model::model::AudioFormat::Ogg]
        .into_iter()
        .collect();
    let refusal = tokio::task::spawn_blocking(move || session.fetch(id).unwrap_err())
        .await
        .unwrap();
    assert_eq!(
        refusal,
        format!(
            "The gateway cannot read chat-asset:{id}. It is at least {} bytes, over the {LIMIT} byte limit. Ask for a smaller copy or an extract from the original.",
            LIMIT + 1
        )
    );
    assert_eq!(gate.fetches(), 1);
}

#[tokio::test]
async fn asset_ls_uses_session_numbers_and_omits_unavailable_files_without_pinning() {
    let store = store(3);
    let chat = access("chat");
    let job = access("job");
    let gate = Gate::open(b"abc");
    let reader = session(&store, &chat, &gate);
    let worker = session(&store, &job, &gate);
    let input = register(&store, &chat, Some(3));
    drop(store.admit(&chat, input, b"aaa").unwrap());
    let (fd, metadata) = received(b"bbb", AssetEncoding::Identity);
    let output = worker.register(fd, &metadata, "image.draw", "one").unwrap();
    let alias = reader.job_asset(&job, output).unwrap();
    assert_ne!(output, alias);
    let (fd, metadata) = received(b"oversize", AssetEncoding::Identity);
    reader.register(fd, &metadata, "image.draw", "two").unwrap();
    register(&store, &chat, Some(4));
    assert!(
        reader
            .register_thread_attachment(PendingAsset {
                name: "invisible".into(),
                mime: "text/plain".into(),
                size: None,
                source: None,
            })
            .is_some()
    );
    let index = store.retention.lock().index_snapshot();
    let list = || reader.list(TextReader::Absent).collect::<Vec<_>>();
    assert_eq!(
        list(),
        [
            format!("chat-asset:{alias} — image.draw output (image/png, 3 B)"),
            format!("chat-asset:{input} — input.png (image/png, 3 B)"),
        ]
    );
    assert_eq!(store.retention.lock().index_snapshot(), index);
    worker.remove(output).unwrap();
    assert_eq!(
        list(),
        [format!("chat-asset:{input} — input.png (image/png, 3 B)")]
    );
    chat.fence.as_ref().unwrap().deactivate();
    assert!(list().is_empty());
    assert_eq!(gate.fetches(), 0);
}

#[tokio::test]
async fn asset_ls_names_a_job_derivation_only_by_its_local_source_number() {
    let store = store(100);
    let chat = access("chat");
    let job = access("job");
    let gate = Gate::open(b"abc");
    let reader = session(&store, &chat, &gate);
    let worker = session(&store, &job, &gate);
    let unrelated = register(&store, &chat, Some(3));
    let source = register(&store, &job, Some(3));
    assert_eq!(unrelated, source);
    drop(store.admit(&job, source, b"abc").unwrap());
    let (fd, mut metadata) = received(b"xyz", AssetEncoding::Identity);
    metadata.derivation = Some(Derivation {
        source,
        key: "convert".into(),
        stdout: String::new(),
    });
    let output = worker
        .register(fd, &metadata, "image.convert", "one")
        .unwrap();
    let alias = reader.job_asset(&job, output).unwrap();
    let line = || {
        reader
            .list(TextReader::Absent)
            .find(|line| line.starts_with(&format!("chat-asset:{alias} —")))
            .unwrap()
    };
    let expected = format!("chat-asset:{alias} — image.convert output (image/png, 3 B)");
    assert_eq!(line(), expected);
    let local = reader.job_asset(&job, source).unwrap();
    assert_eq!(
        line(),
        format!("{expected} — derived from chat-asset:{local}")
    );
}

#[tokio::test]
async fn asset_ls_keeps_a_restored_filename_on_one_line_and_uses_the_turns_reader() {
    let store = store(100);
    let chat = access("restored");
    let file = PendingAsset {
        name: "a\nb.py".into(),
        mime: "text/x-python".into(),
        size: None,
        source: Some(AssetSourceRef::Telegram {
            file_id: "file".into(),
        }),
    }
    .registered(7, SystemTime::now());
    store.restore(&chat, vec![file], 8, Instant::now());
    let reader = session(&store, &chat, &Gate::open(b""));
    assert_eq!(
        reader.list(TextReader::AssetCat).collect::<Vec<_>>(),
        [
            "chat-asset:7 — a b.py (text/x-python, size unknown) — read with `asset cat chat-asset:7`"
        ]
    );
}

#[test]
fn a_file_is_typed_by_its_bytes_before_its_name() {
    for (name, head, mime) in [
        ("diff.txt", &b"--- a\n+++ b\n"[..], "text/plain"),
        ("main.ts", b"export {}", "text/plain"),
        ("notes.md", b"# hi", "text/markdown"),
        ("rows.csv", b"a,b", "text/csv"),
        ("logo.svg", b"<svg/>", "image/svg+xml"),
        ("Makefile", b"all:\n", "text/plain"),
        ("lies.txt", b"\x89PNG\r\n\x1a\n", "image/png"),
        ("lies.txt", b"\x00\x01", "application/octet-stream"),
        ("clip.mp3", b"ID3\x04\x00", "audio/mpeg"),
        (
            "fix.diff",
            "--- a\n+++ b\n+an em dash — here\n".as_bytes(),
            "text/plain",
        ),
        ("job.py", b"print()", "text/plain"),
        ("noise.bin", b"\x9c\xff\x13\xfe", "application/octet-stream"),
        ("cut.txt", "é".as_bytes().split_at(1).0, "text/plain"),
    ] {
        assert_eq!(media_type(name, head), mime, "{name}");
    }
}

fn register_slack(store: &AssetStore, access: &AssetAccess, name: &str, mime: &str) -> u64 {
    store
        .assets_for_access(
            access,
            vec![PendingAsset {
                name: name.into(),
                mime: mime.into(),
                size: None,
                source: Some(AssetSourceRef::Slack {
                    file_id: "F0123".into(),
                    url: "https://files.example.internal/file".into(),
                }),
            }],
            Instant::now(),
        )
        .arrived[0]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_the_chat_gave_no_type_is_typed_by_its_first_download() {
    for mime in [
        "",
        "application/octet-stream",
        "Application/Octet-Stream; x=y",
    ] {
        let store = store(1024);
        let access = access("untyped");
        let read = register_slack(&store, &access, "notes.txt", mime);
        let viewed = register_slack(&store, &access, "notes.txt", mime);
        let gate = Gate::open("one — two".as_bytes());
        let session = Arc::new(session(&store, &access, &gate));
        let input = session.resolve_input(read).await.unwrap();
        assert_eq!(input.row.content_type, "text/plain", "{mime}");
        let viewer = Arc::clone(&session);
        let shown = tokio::task::spawn_blocking(move || viewer.fetch(viewed))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(shown.mime, "text/plain", "{mime}");
        assert_eq!(shown.data.read().unwrap(), "one — two".as_bytes());
        assert_eq!(gate.fetches(), 2);
        assert_eq!(
            session.list(TextReader::AssetCat).collect::<Vec<_>>(),
            [viewed, read].map(|id| format!("chat-asset:{id} — notes.txt (text/plain, 11 B)"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recording_the_chat_gave_no_type_can_be_heard() {
    let store = store(1024);
    let access = access("untyped-audio");
    let id = register_slack(&store, &access, "clip.mp3", "application/octet-stream");
    let gate = Gate::open(b"ID3\x04\x00");
    let mut session = session(&store, &access, &gate);
    session.native_inputs.listener = AudioFormats::ALL;
    let heard = tokio::task::spawn_blocking(move || session.listen(id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(heard.format, AudioFormat::Mp3);
    assert_eq!(gate.fetches(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_binary_file_and_a_type_the_chat_knows_keep_their_refusal() {
    for (name, mime, bytes, fetches) in [
        (
            "noise.bin",
            "application/octet-stream",
            &b"\x9c\xff\x13\xfe"[..],
            1,
        ),
        ("notes.txt", "application/zip", b"plain text", 0),
    ] {
        let store = store(1024);
        let access = access("refused");
        let id = register_slack(&store, &access, name, mime);
        let gate = Gate::open(bytes);
        let session = Arc::new(session(&store, &access, &gate));
        let viewer = Arc::clone(&session);
        let refusal = tokio::task::spawn_blocking(move || viewer.fetch(id).unwrap_err())
            .await
            .unwrap();
        assert_eq!(
            refusal,
            format!("chat-asset:{id} cannot be opened: not a type the gateway can show you.")
        );
        assert_eq!(gate.fetches(), fetches, "{name}");
        let input = session.resolve_input(id).await.unwrap();
        assert_eq!(input.row.content_type, mime);
    }
}

#[tokio::test]
async fn a_provider_output_keeps_the_type_it_declared() {
    let store = store(1024);
    let access = access("generated");
    let session = session(&store, &access, &Gate::open(b""));
    let (fd, mut metadata) = received(b"plain text", AssetEncoding::Identity);
    metadata.content_type = "application/octet-stream".into();
    let id = session.register(fd, &metadata, "file.make", "one").unwrap();
    let input = session.resolve_input(id).await.unwrap();
    assert_eq!(input.row.content_type, "application/octet-stream");
}

struct Slow {
    entered: tokio::sync::Notify,
    takes: Duration,
}

impl Slow {
    fn taking(seconds: u64) -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Notify::new(),
            takes: Duration::from_secs(seconds),
        })
    }
}

impl AssetFetcher for Slow {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        Box::pin(async {
            self.entered.notify_one();
            tokio::time::sleep(self.takes).await;
            Ok(b"aaa".to_vec())
        })
    }
}

fn slow_session(store: &Arc<AssetStore>, access: &AssetAccess, slow: &Arc<Slow>) -> SessionAssets {
    SessionAssets::new(
        Arc::clone(store),
        access.clone(),
        Some(Arc::clone(slow) as Arc<dyn AssetFetcher>),
        Handle::current(),
        NativeInputs::ALL,
    )
}

fn evicted(store: &AssetStore, access: &AssetAccess, bytes: &[u8]) -> u64 {
    let id = register(store, access, Some(3));
    drop(store.admit(access, id, bytes).unwrap());
    let mut entries = store.entries.lock();
    let row = row_mut(&mut entries, &access.key, id).unwrap();
    store
        .retention
        .lock()
        .evict((access.key.clone(), id), row)
        .unwrap();
    id
}

fn history(session: &SessionAssets, ids: &[u64]) -> Vec<dekopon_model::model::ModelMessage> {
    vec![dekopon_model::model::ModelMessage::user_with_parts(
        ids.iter()
            .map(|&id| dekopon_model::model::ContentPart::Image {
                mime: "image/png".into(),
                data: session.reference(id, 3),
            })
            .collect(),
    )]
}

async fn hold_both_places(store: &Arc<AssetStore>, slow: &Arc<Slow>) -> JoinSet<()> {
    let mut others = JoinSet::new();
    for name in ["other-one", "other-two"] {
        let access = access(name);
        let id = register(store, &access, None);
        let session = slow_session(store, &access, slow);
        others.spawn(async move { drop(session.resolve_input(id).await) });
        slow.entered.notified().await;
    }
    others
}

async fn until_downloading(store: &AssetStore, count: usize) {
    while downloading(store) != count {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_a_place_does_not_spend_a_history_files_download_time() {
    let store = store(1024);
    let _others = hold_both_places(&store, &Slow::taking(50)).await;
    let access = access("third");
    let id = evicted(&store, &access, b"aaa");
    let slow = Slow::taking(20);
    let session = slow_session(&store, &access, &slow);
    let mut messages = history(&session, &[id]);
    let prepare = tokio::task::spawn_blocking(move || session.prepare_request(&mut messages, 0));
    until_downloading(&store, 3).await;
    tokio::time::advance(Duration::from_secs(50)).await;
    slow.entered.notified().await;
    tokio::time::advance(Duration::from_secs(20)).await;
    assert_eq!(prepare.await.unwrap().pins.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_file_that_never_gets_a_place_says_others_were_ahead_after_sixty_seconds() {
    use dekopon_model::model::ContentPart;
    const QUEUED: &str = "is unavailable: queued: other files were ahead of it and its wait for a download ran out; ask for it again, it does not need to be resent.";
    let store = store(1024);
    let _held = store
        .downloads
        .permits
        .acquire_many(MAX_CONCURRENT_DOWNLOADS as u32)
        .await
        .unwrap();
    let access = access("third");
    let id = evicted(&store, &access, b"aaa");
    let session = slow_session(&store, &access, &Slow::taking(0));
    let mut messages = history(&session, &[id]);
    let start = tokio::time::Instant::now();
    let prepare = tokio::task::spawn_blocking(move || {
        session.prepare_request(&mut messages, 0);
        messages
    });
    until_downloading(&store, 1).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    let messages = prepare.await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert!(
        matches!(&messages[0].parts().unwrap()[0], ContentPart::Text(text) if *text == format!("chat-asset:{id} {QUEUED}"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_command_file_gives_up_its_wait_for_a_place_after_sixty_seconds() {
    let store = store(1024);
    let _held = store
        .downloads
        .permits
        .acquire_many(MAX_CONCURRENT_DOWNLOADS as u32)
        .await
        .unwrap();
    let access = access("third");
    let id = register(&store, &access, None);
    let session = slow_session(&store, &access, &Slow::taking(0));
    let start = tokio::time::Instant::now();
    let refusal = session.resolve_input(id).await.err().unwrap();
    assert_eq!(refusal, ChatAssetRefusal::Queued);
    assert_eq!(start.elapsed(), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn one_requests_files_share_a_minute_of_waiting_and_a_minute_of_downloading() {
    for (takes, downloading_for, second_waits, pins) in [(20, 20, 10, 1), (3600, 60, 0, 0)] {
        let store = store(1024);
        let permits = Arc::clone(&store.downloads.permits);
        let _held = permits.acquire().await.unwrap();
        let ahead = permits.acquire().await.unwrap();
        let access = access("shared-wait");
        let ids = [
            evicted(&store, &access, b"aaa"),
            evicted(&store, &access, b"bbb"),
        ];
        let slow = Slow::taking(takes);
        let session = slow_session(&store, &access, &slow);
        let mut messages = history(&session, &ids);
        let start = tokio::time::Instant::now();
        let prepare =
            tokio::task::spawn_blocking(move || session.prepare_request(&mut messages, 0));
        until_downloading(&store, 1).await;
        tokio::time::advance(Duration::from_secs(50)).await;
        drop(ahead);
        slow.entered.notified().await;
        let mut behind = std::pin::pin!(permits.acquire());
        assert!(futures_util::poll!(behind.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(downloading_for)).await;
        let _behind = behind.await.unwrap();
        if second_waits > 0 {
            until_downloading(&store, 1).await;
            tokio::time::advance(Duration::from_secs(second_waits)).await;
        }
        assert_eq!(prepare.await.unwrap().pins.len(), pins);
        assert_eq!(
            start.elapsed(),
            Duration::from_secs(50 + downloading_for + second_waits)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn stop_ends_a_history_files_wait_for_a_place_at_once() {
    let store = store(1024);
    let _held = store
        .downloads
        .permits
        .acquire_many(MAX_CONCURRENT_DOWNLOADS as u32)
        .await
        .unwrap();
    let access = access("stopped");
    let id = evicted(&store, &access, b"aaa");
    let (stop, signal) = CancelSignal::pair();
    let session = slow_session(&store, &access, &Slow::taking(0)).stopped_by(signal);
    let mut messages = history(&session, &[id]);
    let start = tokio::time::Instant::now();
    let prepare = tokio::task::spawn_blocking(move || session.prepare_request(&mut messages, 0));
    until_downloading(&store, 1).await;
    stop.cancel();
    assert!(prepare.await.unwrap().pins.is_empty());
    assert_eq!(start.elapsed(), Duration::ZERO);
    settle(&store, MAX_CONCURRENT_DOWNLOADS).await;
}
