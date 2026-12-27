use crate::tests::*;
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};

pub(crate) fn create_source_dir(path: impl AsRef<Path>) {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .expect("create source directory");
}

fn source_file(path: impl AsRef<Path>) -> fs::File {
    fs::File::options()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("open fixture source")
}

pub(crate) fn private_provider(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    let mut provider = fs::File::open(dekopon_test_support::provider_fixture(name))
        .expect("open provider fixture");
    std::io::copy(&mut provider, &mut source_file(&path)).expect("copy provider fixture");
    path
}

pub(crate) fn write_source(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) {
    source_file(path)
        .write_all(contents.as_ref())
        .expect("write fixture source");
}

pub(crate) fn document(directory: &Path) -> Value {
    json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "catalogPath": directory.join("dekopon.yaml"),
        "broker": { "socketPath": directory.join("broker.sock"), "serverUid": 501 },
        "transports": [
            { "name": "dev", "kind": "fauxlack", "server": "acme", "bot": "udekopon" }
        ],
        "fauxlack": {
            "socketPath": directory.join("fauxlack.sock"),
            "servers": [{ "id": "acme", "users": [
                { "id": "udekopon", "name": "dekopon", "bot": true },
                { "id": "upeer", "name": "peer", "bot": true }
            ] }]
        },
        "models": [
            {
                "name": "local-qwen",
                "kind": "openaiCompatible",
                "endpoint": "http://127.0.0.1:11434/v1",
                "model": "qwen3",
                "timeoutMs": 120_000,
                "classes": ["reasoning"]
            }
        ],
        "routes": [
            {
                "transport": "dev",
                "conversation": { "kind": ["directMessage"] },
                "agent": "reviewer"
            }
        ]
    })
}

pub(crate) fn write_config(directory: &Path, document: &Value) -> PathBuf {
    let path = directory.join("dekopon-gatewayd.json");
    write_source(
        &path,
        serde_json::to_vec(document).expect("config serializes"),
    );
    path
}

pub(crate) async fn load(
    directory: &Path,
    document: &Value,
) -> Result<crate::ResolvedConfig, config::ConfigError> {
    config::load(write_config(directory, document), crate::current_uid()).await
}

pub(crate) fn reports(error: &ConfigError, matcher: fn(&ConfigProblem) -> bool) -> bool {
    matches!(error, ConfigError::Invalid { problems, .. } if problems.iter().any(matcher))
}

pub(crate) fn temporary() -> tempfile::TempDir {
    let directory = tempfile::tempdir().expect("temporary directory");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private temporary directory");
    directory
}

pub(crate) fn catalog_text(enabled: bool, model_class: Option<&str>) -> String {
    let class = model_class.map_or(String::new(), |class| format!("  modelClass: {class}\n"));
    format!(
        "apiVersion: dekopon.dev/v1alpha1\n\
         kind: Agent\n\
         metadata:\n  name: reviewer\n\
         spec:\n  description: Reviews things\n  enabled: {enabled}\n  \
         instructions: Answer briefly and never claim authority.\n{class}"
    )
}

pub(crate) fn catalog(enabled: bool, model_class: Option<&str>) -> LocalCatalog {
    LocalCatalog::from_str(
        Path::new("dekopon.yaml"),
        &catalog_text(enabled, model_class),
    )
    .expect("catalog fixture parses")
}

pub(crate) async fn resolved(directory: &Path, document: &Value) -> crate::ResolvedConfig {
    load(directory, document)
        .await
        .expect("configuration resolves")
}

pub(crate) fn check_fixture(root: &Path, agent: &str, fragments: &[(&str, Value)]) -> PathBuf {
    let directory = root.join("gatewayd.d");
    create_source_dir(&directory);
    write_source(
        root.join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    );
    let whole = document(root);
    let mut chat = json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "transports": [
            { "name": "chat", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_CHECK_NEVER_SET" }
        ],
        "routes": [
            { "transport": "chat", "conversation": { "kind": ["directMessage"] }, "agent": agent }
        ]
    });
    let host = json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "catalogPath": whole["catalogPath"],
        "broker": whole["broker"],
        "models": whole["models"]
    });
    for (name, fragment) in [("chat.yaml", chat.take()), ("host.yaml", host)]
        .into_iter()
        .chain(
            fragments
                .iter()
                .map(|(name, fragment)| (*name, fragment.clone())),
        )
    {
        write_source(
            directory.join(name),
            serde_json::to_vec(&fragment).expect("fragment serializes"),
        );
    }
    directory
}
