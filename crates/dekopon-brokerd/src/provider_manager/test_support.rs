use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering},
};

use axum::{
    Router,
    body::Body,
    extract::{Path as AxumPath, State},
    http::{HeaderMap as AxumHeaderMap, HeaderValue as AxumHeaderValue, Response},
    routing::get,
};
use tokio::sync::oneshot;
use tracing::{
    field::{Field, Visit},
    span::{Attributes, Id},
};
use tracing_subscriber::{
    layer::{Context, SubscriberExt as _},
    registry::LookupSpan,
    util::SubscriberInitExt as _,
};

use super::*;

#[derive(Default)]
pub(super) struct SyncCompileState {
    pub(super) stages: BTreeMap<PathBuf, usize>,
}

struct SyncCompileStages(Arc<parking_lot::Mutex<SyncCompileState>>);
struct TrackedSource(PathBuf);

#[derive(Default)]
struct StageFields {
    path: String,
    stage: String,
}

impl Visit for StageFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "path" => self.path = format!("{value:?}"),
            "stage" => self.stage = format!("{value:?}"),
            _ => {}
        }
    }
}

impl<S> tracing_subscriber::Layer<S> for SyncCompileStages
where
    S: tracing::Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let mut fields = StageFields::default();
        attributes.record(&mut fields);
        if attributes.metadata().name() == "provider.compile" {
            let source = self
                .0
                .lock()
                .stages
                .keys()
                .find(|source| fields.path.contains(&source.display().to_string()))
                .cloned();
            if let Some(source) = source
                && let Some(span) = context.span(id)
            {
                span.extensions_mut().insert(TrackedSource(source));
            }
        } else if attributes.metadata().name() == "provider.load_stage"
            && fields.stage == "\"compile\""
            && let Some(source) =
                context
                    .span(id)
                    .and_then(|span| span.parent())
                    .and_then(|parent| {
                        parent
                            .extensions()
                            .get::<TrackedSource>()
                            .map(|tracked| tracked.0.clone())
                    })
            && let Some(count) = self.0.lock().stages.get_mut(&source)
        {
            *count += 1;
        }
    }
}

pub(super) fn sync_compile_probe() -> Arc<parking_lot::Mutex<SyncCompileState>> {
    static PROBE: OnceLock<Arc<parking_lot::Mutex<SyncCompileState>>> = OnceLock::new();
    Arc::clone(PROBE.get_or_init(|| {
        let state = Arc::new(parking_lot::Mutex::new(SyncCompileState::default()));
        tracing_subscriber::registry()
            .with(SyncCompileStages(Arc::clone(&state)))
            .init();
        state
    }))
}

#[derive(Clone)]
pub(super) struct RegistryState {
    manifest: Arc<Vec<u8>>,
    pub(super) manifest_digest: String,
    pub(super) component: Arc<Vec<u8>>,
    pub(super) manifests: Arc<AtomicUsize>,
    pub(super) blobs: Arc<AtomicUsize>,
    pub(super) heads: Arc<AtomicUsize>,
    competing_blob: Option<PathBuf>,
    pub(super) manifest_failures: Arc<parking_lot::Mutex<BTreeMap<String, (StatusCode, Duration)>>>,
    pub(super) manifest_failure_bytes: Arc<AtomicUsize>,
    pub(super) blob_head: Arc<parking_lot::Mutex<Option<(StatusCode, u64)>>>,
    pub(super) token_status: Arc<parking_lot::Mutex<Option<StatusCode>>>,
}

pub(super) struct TestRegistry {
    pub(super) authority: String,
    pub(super) state: RegistryState,
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), io::Error>>,
}

impl TestRegistry {
    pub(super) async fn start(component: Vec<u8>) -> Self {
        Self::start_with_competing_blob(component, None).await
    }

    pub(super) fn manifest(component: &[u8]) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "artifactType": PROVIDER_ARTIFACT_TYPE,
            "annotations": {"org.opencontainers.image.description": "description ".repeat(256)},
            "config": {
                "mediaType": OCI_EMPTY_CONFIG_MEDIA_TYPE,
                "digest": OCI_EMPTY_CONFIG_DIGEST,
                "size": 2,
                "data": OCI_EMPTY_CONFIG_DATA
            },
            "layers": [{
                "mediaType": PROVIDER_LAYER_MEDIA_TYPE,
                "digest": prefixed_sha256(component),
                "size": component.len(),
                "annotations": {"org.opencontainers.image.title": "provider.wasm"}
            }]
        }))
        .expect("manifest fixture encodes")
    }

    pub(super) async fn start_with_competing_blob(
        component: Vec<u8>,
        competing_blob: Option<PathBuf>,
    ) -> Self {
        let manifest = Self::manifest(&component);
        let state = RegistryState {
            manifest_digest: prefixed_sha256(&manifest),
            manifest: Arc::new(manifest),
            component: Arc::new(component),
            manifests: Arc::new(AtomicUsize::new(0)),
            blobs: Arc::new(AtomicUsize::new(0)),
            heads: Arc::new(AtomicUsize::new(0)),
            competing_blob,
            manifest_failures: Arc::default(),
            manifest_failure_bytes: Arc::default(),
            blob_head: Arc::default(),
            token_status: Arc::default(),
        };
        let app = Router::new()
            .route("/v2/{*path}", get(registry_response))
            .route("/token", get(registry_token_response))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind registry fixture");
        let authority = listener.local_addr().expect("registry address").to_string();
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    drop(receiver.await);
                })
                .await
        });
        Self {
            authority,
            state,
            shutdown,
            task,
        }
    }

    pub(super) async fn stop(self) {
        self.shutdown.send(()).expect("registry still running");
        self.task
            .await
            .expect("registry task joins")
            .expect("registry serves cleanly");
    }
}

fn registry_token() -> String {
    "t".repeat(2048)
}

async fn registry_response(
    AxumPath(path): AxumPath<String>,
    State(state): State<RegistryState>,
    method: Method,
    headers: AxumHeaderMap,
) -> Response<Body> {
    if state.token_status.lock().is_some()
        && headers
            .get(AUTHORIZATION)
            .is_none_or(|value| value != format!("Bearer {}", registry_token()).as_str())
    {
        let host = headers
            .get(reqwest::header::HOST)
            .unwrap()
            .to_str()
            .unwrap();
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(
                WWW_AUTHENTICATE,
                format!("Bearer realm=\"http://{host}/token\""),
            )
            .body(Body::empty())
            .unwrap();
    }
    if path.contains("/manifests/") {
        state.manifests.fetch_add(1, Ordering::Relaxed);
        let failure = state.manifest_failures.lock().get(&path).copied();
        if let Some((status, delay)) = failure {
            tokio::time::sleep(delay).await;
            return Response::builder()
                .status(status)
                .body(Body::from(vec![
                    0;
                    state
                        .manifest_failure_bytes
                        .load(Ordering::Relaxed)
                ]))
                .unwrap();
        }
        let mut response = Response::new(Body::from(state.manifest.as_ref().clone()));
        response.headers_mut().insert(
            reqwest::header::CONTENT_TYPE,
            AxumHeaderValue::from_static(OCI_MANIFEST_MEDIA_TYPE),
        );
        response.headers_mut().insert(
            reqwest::header::HeaderName::from_static(DOCKER_CONTENT_DIGEST),
            AxumHeaderValue::from_str(&state.manifest_digest).expect("digest header"),
        );
        return response;
    }
    if path.contains("/blobs/") {
        if method == Method::HEAD {
            state.heads.fetch_add(1, Ordering::Relaxed);
            let (status, length) = state
                .blob_head
                .lock()
                .unwrap_or((StatusCode::OK, state.component.len() as u64));
            return Response::builder()
                .status(status)
                .header(CONTENT_LENGTH, length)
                .body(Body::empty())
                .unwrap();
        }
        let previous = state.blobs.fetch_add(1, Ordering::Relaxed);
        if previous == 0
            && let Some(path) = &state.competing_blob
        {
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .expect("publish competing blob")
                .write_all(&state.component)
                .expect("write competing blob");
        }
        return Response::new(Body::from(state.component.as_ref().clone()));
    }
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Body::empty())
        .expect("404 fixture")
}

async fn registry_token_response(State(state): State<RegistryState>) -> Response<Body> {
    let status = state
        .token_status
        .lock()
        .unwrap_or(StatusCode::UNAUTHORIZED);
    Response::builder()
        .status(status)
        .body(Body::from(
            serde_json::json!({"token": registry_token()}).to_string(),
        ))
        .unwrap()
}

pub(super) fn assert_refused_import(error: &ProviderManagerError, expected: &str, import: &str) {
    let ProviderManagerError::Host(
        host @ BrokerHostError::Instantiate {
            stage: dekopon_broker_host::InstantiationStage::Link { provider },
            ..
        },
    ) = error
    else {
        panic!("{error:?}");
    };
    assert_eq!(provider, expected);
    assert_eq!(
        host.to_string(),
        format!(
            "update provider {expected}: component imports instance `{import}`, but a matching implementation was not found in the linker"
        )
    );
}

pub(super) fn cli_probe_component() -> Vec<u8> {
    example_component("cli-probe")
}

pub(super) fn example_component(name: &str) -> Vec<u8> {
    fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(format!("examples/providers/{name}-provider.wasm")),
    )
    .expect("checked example component")
}

pub(super) fn plant_blob(store: &Path, bytes: &[u8]) -> PathBuf {
    let path = store.join("blobs/sha256").join(format!(
        "{}.wasm",
        hex_digest(Sha256::digest(bytes).as_slice())
    ));
    fs::write(&path, bytes).expect("plant blob");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure blob");
    path
}

pub(super) fn blob_names(store: &Path) -> Vec<String> {
    let mut names = fs::read_dir(store.join("blobs/sha256"))
        .expect("blob directory")
        .map(|entry| {
            entry
                .expect("blob entry")
                .file_name()
                .into_string()
                .expect("UTF-8 blob name")
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

pub(super) fn write_set(path: &Path, sources: &[String]) {
    let providers = sources
        .iter()
        .map(|source| DesiredProvider {
            source: source.clone(),
        })
        .collect();
    let set = ProviderSet {
        api_version: ProviderSetApiVersion::V1Alpha1,
        providers,
    };
    fs::write(path, serde_yaml::to_string(&set).expect("set encodes")).expect("write provider set");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure provider set");
}

pub(super) async fn test_manager(
    directory: &Path,
    authority: &str,
    sources: &[String],
) -> (ProviderManager, ProviderManagerPaths) {
    fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    let paths = ProviderManagerPaths {
        provider_set: Some(directory.join("providers.yaml")),
        lock_file: directory.join("providers.lock.yaml"),
        store: directory.join("store"),
    };
    write_set(
        paths.provider_set.as_deref().expect("provider set path"),
        sources,
    );
    let manager = ProviderManager::new(ProviderManagerOptions {
        paths: paths.clone(),
        plaintext_loopback_registries: vec![authority.to_owned()],
    })
    .await
    .expect("manager fixture");
    (manager, paths)
}

pub(super) async fn local_precompile_fixture(
    directory: &Path,
    names: &[&str],
) -> (ProviderManager, ProviderManagerPaths) {
    let components = names
        .iter()
        .map(|name| {
            let bytes = fs::read(
                PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../..")
                    .join(format!("examples/providers/{name}-provider.wasm")),
            )
            .expect("checked component");
            (*name, bytes)
        })
        .collect::<Vec<_>>();
    local_locked_fixture(directory, &components).await
}

pub(super) async fn local_locked_fixture(
    directory: &Path,
    components: &[(&str, Vec<u8>)],
) -> (ProviderManager, ProviderManagerPaths) {
    fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    let paths = ProviderManagerPaths {
        provider_set: None,
        lock_file: directory.join("providers.lock.yaml"),
        store: directory.join("store"),
    };
    let store = ProviderStore::open(&paths.store, socket::current_uid(), true).expect("store");
    let providers = components
        .iter()
        .map(|(name, bytes)| {
            let digest = prefixed_sha256(bytes);
            let path = store.blob_path(&digest).expect("blob path");
            fs::write(&path, bytes).expect("install component");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure blob");
            let manifest_digest = format!("sha256:{}", "a".repeat(64));
            LockedProvider {
                source: format!("ghcr.io/example/{name}@{manifest_digest}"),
                resolved_version: None,
                manifest_digest,
                component_digest: digest,
                component_bytes: bytes.len() as u64,
                provider_id: name.parse().expect("provider id"),
                legacy_access: serde::de::IgnoredAny,
            }
        })
        .collect();
    let lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers,
    };
    fs::write(&paths.lock_file, encode_lock(&lock, None).expect("lock")).expect("write lock");
    fs::set_permissions(&paths.lock_file, fs::Permissions::from_mode(0o600)).expect("secure lock");
    let manager = ProviderManager::new(ProviderManagerOptions {
        paths: paths.clone(),
        plaintext_loopback_registries: Vec::new(),
    })
    .await
    .expect("manager");
    (manager, paths)
}
