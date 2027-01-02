use std::{fs, os::unix::fs::PermissionsExt as _, path::Path};

use serde_json::json;
use sha2::{Digest as _, Sha256};

use super::{config, current_uid, socket};

mod asset_config;
mod attestation;
mod ca_reload;
mod chat_memory;
mod config_check;
mod config_files;
mod host_limits;
mod http_hosts;
mod live_edit_refusals;
mod memory_grants;
mod observe_generation;
mod peer_access;
mod policy_config;
mod policy_reload;
mod provider_config;
mod provider_reload;
mod provider_usage;
mod reload_categories;
mod reload_diagnostics;
mod reload_polling;
mod restart;
mod secret_map_check;
mod secret_reload;
mod shutdown;
mod socket_binding;
mod storage_config;
mod storage_reload;
mod telemetry_config;
mod workflow_refusals;

pub(crate) fn digest_outcome(
    reply: dekopon_broker_protocol::Generation,
) -> (String, dekopon_broker_protocol::GenerationOutcome) {
    (reply.digest, reply.outcome)
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Reload {
    Applied,
    Unchanged,
    Refused,
}

pub(crate) async fn reloaded(owner: &super::Coordination) -> (String, Reload) {
    let before = owner.active();
    owner.reload().await;
    let after = owner.active();
    let outcome = if !std::sync::Arc::ptr_eq(&before, &after) {
        Reload::Applied
    } else if owner.state.lock().reported.is_some() {
        Reload::Refused
    } else {
        Reload::Unchanged
    };
    (after.digest.clone(), outcome)
}

async fn polled_past(client: &dekopon_broker_protocol::BrokerClient, old: &str) -> String {
    let bound = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let (digest, outcome) = digest_outcome(client.observe_generation().await.unwrap());
        assert_eq!(outcome, dekopon_broker_protocol::GenerationOutcome::Active);
        if digest != old {
            return digest;
        }
        assert!(
            std::time::Instant::now() < bound,
            "the broker never applied its own edit"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

pub(super) const POLICIES: &str = r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "gateway" };

@id("chat-agent-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "gateway"
    && context.agent == "chat-agent" };
"#;

fn probe_capabilities() -> serde_json::Value {
    json!({
        "cli-probe": {
            "constraints": {"timeoutMs": 30_000},
            "capabilities": {"cli-probe.upper": {}}
        }
    })
}

pub(super) fn write_owner_only(path: &Path, contents: &[u8]) {
    // A serving broker polls while a test edits, so a file appears whole or not at all.
    let name = path
        .file_name()
        .expect("fixture file name")
        .to_string_lossy();
    let staged = path.with_file_name(format!(".{name}.staged"));
    fs::write(&staged, contents).expect("write fixture");
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o600)).expect("secure fixture");
    fs::rename(staged, path).expect("publish fixture");
}

pub(crate) async fn candidate_or_refusal(
    config_path: impl Into<super::ConfigPaths>,
    mode: super::Mode<'_>,
) -> (Option<super::Candidate>, super::CheckReport) {
    let config = config_path.into();
    let (loaded, report) =
        super::load_candidate(&config.broker, config.gateway.as_deref(), mode).await;
    let candidate = match loaded {
        Some(super::Loaded::Candidate(candidate)) => Some(*candidate),
        Some(super::Loaded::Unchanged(_) | super::Loaded::Diff(_)) => {
            panic!("this load expects a candidate or a refusal")
        }
        None => None,
    };
    (candidate, report)
}

pub(super) fn write_config(path: &Path, document: &serde_json::Value) {
    dekopon_broker_host::enable_test_component_memoization();
    write_owner_only(
        path,
        &serde_json::to_vec(document).expect("config serializes"),
    );
}

fn attested_document(uid: u32) -> serde_json::Value {
    json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "socketPath": "broker.sock",
        "policiesPath": "policies.cedar",
        "providers": ["cli-probe.wasm"],
        "identities": [
            {
                "uid": uid,
                "principal": "caller",
                "actor": {"type": "agent", "agent": "brokerd-test"}
            },
            {
                "uid": uid + 1,
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            },
            {
                "uid": uid + 2,
                "principal": "console",
                "actor": {"type": "service", "principal": "console"}
            }
        ],
        "principals": {
            "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}
        },
        "capabilities": probe_capabilities()
    })
}

fn provider_config(uid: u32, providers: serde_json::Value) -> serde_json::Value {
    json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "socketPath": "broker.sock",
        "providers": providers,
        "identities": [{
            "uid": uid,
            "principal": "caller",
            "actor": {"type": "agent", "agent": "brokerd-test"}
        }],
    })
}

fn example_path(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(name)
}

struct ResidentFixture {
    root: tempfile::TempDir,
    path: std::path::PathBuf,
    cedar: std::path::PathBuf,
    document: serde_json::Value,
    active: super::Candidate,
    live: std::path::PathBuf,
}

impl ResidentFixture {
    async fn boot() -> Self {
        Self::boot_with(|_, _| {}).await
    }

    async fn boot_with(configure: impl FnOnce(&Path, &mut serde_json::Value)) -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = root.path().join("broker.yaml");
        let cedar = root.path().join("policies.cedar");
        let component =
            fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
        write_owner_only(&root.path().join("cli-probe.wasm"), &component);
        write_owner_only(&cedar, POLICIES.as_bytes());
        let mut document = attested_document(current_uid());
        document["identities"] = json!([{
            "uid": current_uid(),
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]);
        let mut storage =
            serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
        storage["rootPath"] = json!("provider-storage");
        document["storage"] = storage;
        document["assets"] = json!({"rootPath": "assets", "maxInFlightBytes": 1_048_576});
        configure(root.path(), &mut document);
        write_config(&path, &document);
        let (active, report) = candidate_or_refusal(&path, super::Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let live = root.path().join("assets/live");
        write_owner_only(&live, b"active asset");
        Self {
            root,
            path,
            cedar,
            document,
            active: active.expect("boot with storage and assets"),
            live,
        }
    }
}

pub(super) fn generation_invocation(
    id: &str,
    piped: bool,
) -> dekopon_broker_protocol::InvocationRequest {
    use dekopon_broker_protocol::InvocationRequest;
    InvocationRequest {
        id: id.parse().unwrap(),
        capability: "cli-probe.upper".parse().unwrap(),
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
            .parse()
            .unwrap(),
        memory: None,
        secret_use: None,
        input: json!({"text": "hello", "piped": piped}),
    }
}

thread_local! {
    pub(super) static READ_ONLY_MOUNT: std::cell::RefCell<Option<std::path::PathBuf>> = const { std::cell::RefCell::new(None) };
}

fn serve_notes(root: &Path, document: &mut serde_json::Value) {
    write_owner_only(
        &root.join("storage-probe.wasm"),
        &fs::read(example_path(
            "examples/providers/storage-probe-provider.wasm",
        ))
        .unwrap(),
    );
    document["providers"] = json!(["storage-probe.wasm"]);
    let storage = |access| json!({"storage": {"interface": "durable-files", "access": access, "scope": "memory"}});
    document["capabilities"] = json!({"storage-probe": {
        "constraints": {"timeoutMs": 30_000},
        "capabilities": {
            "storage-probe.read-note": {"constraints": storage("read-only")},
            "storage-probe.write-note": {"constraints": storage("read-write")}
        }
    }});
}

pub(super) struct ManagedBroker {
    pub(super) directory: tempfile::TempDir,
    provider: &'static str,
    component_digest: String,
    component_bytes: usize,
}

impl ManagedBroker {
    pub(super) fn new() -> Self {
        Self::of("cli-probe")
    }

    pub(super) fn of(provider: &'static str) -> Self {
        let uid = current_uid();
        let directory = tempfile::tempdir().expect("create managed broker fixture");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        write_owner_only(
            &directory.path().join("policies.cedar"),
            POLICIES.as_bytes(),
        );
        let component = fs::read(example_path(&format!(
            "examples/providers/{provider}-provider.wasm"
        )))
        .expect("checked provider component");
        let component_digest =
            Sha256::digest(&component)
                .iter()
                .fold(String::new(), |mut text, byte| {
                    use std::fmt::Write as _;
                    write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
                    text
                });
        let sha = directory.path().join("store/blobs/sha256");
        fs::create_dir_all(&sha).expect("create store");
        for private in [
            directory.path().join("store"),
            directory.path().join("store/blobs"),
            sha.clone(),
        ] {
            fs::set_permissions(private, fs::Permissions::from_mode(0o700))
                .expect("private store directory");
        }
        write_owner_only(&sha.join(format!("{component_digest}.wasm")), &component);
        let mut document = attested_document(uid);
        document["identities"] = json!([document["identities"][0].clone()]);
        document
            .as_object_mut()
            .expect("config object")
            .remove("providers");
        document["providerSet"] = json!({
            "lockPath": "providers.lock.yaml",
            "storePath": "store"
        });
        document["compileOnLoad"] = json!(true);
        write_config(&directory.path().join("broker.yaml"), &document);
        Self {
            directory,
            provider,
            component_digest,
            component_bytes: component.len(),
        }
    }

    pub(super) fn gateway() -> Self {
        let fixture = Self::new();
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
        document["identities"] = json!([{
            "uid": current_uid(),
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]);
        write_config(&fixture.config(), &document);
        write_owner_only(
            &fixture.directory.path().join("policies.cedar"),
            POLICIES
                .replace(
                    "context.via == \"gateway\"",
                    "context.via == \"dekopon-gatewayd\"",
                )
                .as_bytes(),
        );
        fixture
    }

    pub(super) fn config(&self) -> std::path::PathBuf {
        self.directory.path().join("broker.yaml")
    }

    fn lock(&self) -> std::path::PathBuf {
        self.directory.path().join("providers.lock.yaml")
    }

    pub(super) fn socket(&self) -> std::path::PathBuf {
        self.directory.path().join("broker.sock")
    }

    pub(super) fn publish_lock(&self, revision: char) {
        let provider = self.provider;
        let staged = self.directory.path().join("providers.lock.yaml.staged");
        write_owner_only(
            &staged,
            format!(
                "apiVersion: dekopon.dev/provider-lock/v1alpha1\nproviders:\n  - source: ghcr.io/example/{provider}:1.0.0\n    resolvedVersion: 1.0.0\n    manifestDigest: sha256:{}\n    componentDigest: sha256:{}\n    componentBytes: {}\n    providerId: {provider}\n",
                revision.to_string().repeat(64),
                self.component_digest,
                self.component_bytes
            )
            .as_bytes(),
        );
        fs::rename(staged, self.lock()).expect("atomic lock replacement");
    }

    pub(super) fn serve<F>(
        &self,
        shutdown: F,
    ) -> tokio::task::JoinHandle<Result<(), super::BrokerdError>>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(super::serve(
            self.config(),
            shutdown,
            super::ShutdownDeadline::default(),
            LOCK_POLL,
        ))
    }

    pub(super) async fn ready(
        &self,
        task: &tokio::task::JoinHandle<Result<(), super::BrokerdError>>,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            let parent = fs::symlink_metadata(self.directory.path()).unwrap();
            loop {
                assert!(!task.is_finished(), "broker exited before binding");
                if fs::symlink_metadata(self.socket()).is_ok_and(|socket| {
                    dekopon_broker_protocol::secure_socket(&socket, current_uid(), &parent)
                }) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("broker binds its socket");
    }
}

pub(super) const LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(50);

pub(super) async fn stopped_within(
    task: tokio::task::JoinHandle<Result<(), super::BrokerdError>>,
) -> Result<(), super::BrokerdError> {
    tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .expect("the broker stops within the drain")
        .expect("broker task")
}

pub(super) async fn connect(broker: &ManagedBroker) -> tokio::net::UnixStream {
    tokio::net::UnixStream::connect(broker.socket())
        .await
        .expect("the broker accepts connections")
}

pub(super) async fn answered(mut call: tokio::net::UnixStream) {
    use dekopon_broker_protocol::{
        BrokerResponse, FrameLimits, RequestEnvelope, ResponseEnvelope, read_frame, write_frame,
    };

    let limits = FrameLimits::default();
    write_frame(
        &mut call,
        &RequestEnvelope::capabilities(None, None),
        limits,
    )
    .await
    .expect("send the request");
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        read_frame::<_, ResponseEnvelope>(&mut call, limits),
    )
    .await
    .expect("the broker answers without waiting for another call")
    .expect("read the response");
    assert!(matches!(
        response.response,
        BrokerResponse::Capabilities { .. }
    ));
}

pub(super) async fn logged(
    capture: &dekopon_test_support::CaptureLayer,
    event: &str,
) -> dekopon_test_support::Record {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(record) = capture
                .events_where("dekopon_brokerd", &[("message", event)])
                .pop()
            {
                return record;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{event} is logged"))
}

pub(super) const WORKFLOW_POLICIES: &str = r#"
@id("fetch-for-chat-agent")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.via == "gateway" && context.agent == "chat-agent" };
"#;

struct WorkflowFixture {
    _root: tempfile::TempDir,
    config: std::path::PathBuf,
    workflows: std::path::PathBuf,
}

impl WorkflowFixture {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("create workflow fixture");
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        for provider in ["cli-probe", "http-probe"] {
            let component = fs::read(example_path(&format!(
                "examples/providers/{provider}-provider.wasm"
            )))
            .expect("checked provider component");
            write_owner_only(&root.path().join(format!("{provider}.wasm")), &component);
        }
        write_owner_only(
            &root.path().join("policies.cedar"),
            format!("{POLICIES}{WORKFLOW_POLICIES}").as_bytes(),
        );
        let mut document = attested_document(current_uid());
        document["providers"] = json!(["cli-probe.wasm", "http-probe.wasm"]);
        document["capabilities"]["http-probe"] = json!({
            "constraints": {
                "timeoutMs": 30_000,
                "http": {
                    "allowedHosts": ["example.test"], "allowedMethods": ["GET"],
                    "maxRequests": 2, "maxRequestBytes": 1024, "maxResponseBytes": 1024
                }
            },
            "capabilities": {"http-probe.fetch": {}}
        });
        let config = root.path().join("broker.yaml");
        write_config(&config, &document);
        let workflows = root.path().join("workflows.d");
        fs::create_dir(&workflows).expect("create workflows directory");
        fs::set_permissions(&workflows, fs::Permissions::from_mode(0o700))
            .expect("private workflows directory");
        Self {
            _root: root,
            config,
            workflows,
        }
    }
}

fn slack_subjects() -> dekopon_core::AttestedSubject {
    dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap()).unwrap()
}
