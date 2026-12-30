#![cfg(unix)]

#[test]
fn check_provider_set_refuses_an_unusable_registry_ca_bundle() {
    use std::{fs, os::unix::fs::PermissionsExt as _, process::Command};
    let root = tempfile::tempdir().expect("fixtures");
    let config = root.path().join("broker.yaml");
    fs::write(&config, r#"{"apiVersion":"dekopon.dev/brokerd/v1alpha1","socketPath":"broker.sock","providerSet":{"lockPath":"providers.lock.yaml","storePath":"store"}}"#).expect("config");
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).expect("permissions");
    let bundle = root.path().join("ca.pem");
    fs::write(&bundle, "not PEM").expect("bundle");
    let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
        .arg("check")
        .arg(&config)
        .arg("--provider-set")
        .arg(root.path().join("providers.yaml"))
        .arg("--store")
        .arg(root.path().join("check-store"))
        .env("DEKOPON_REGISTRY_CA_BUNDLE", &bundle)
        .output()
        .expect("run check");
    assert_eq!(output.status.code(), Some(1));
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.contains("DEKOPON_REGISTRY_CA_BUNDLE"), "{output}");
    assert!(output.contains(bundle.to_str().expect("path")), "{output}");
}

#[path = "../../src/test_tls.rs"]
pub(super) mod test_tls;

fn write_check_config(config: &std::path::Path) {
    use dekopon_brokerd::CONFIG_API_VERSION;
    use serde_json::json;
    use std::{fs, os::unix::fs::PermissionsExt as _};

    fs::write(
        config,
        json!({
            "apiVersion": CONFIG_API_VERSION,
            "socketPath": "broker.sock",
            "providerSet": {"lockPath": "providers.lock.yaml", "storePath": "store"},
            "identities": [{
                "uid": dekopon_brokerd::current_uid(),
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"}
            }]
        })
        .to_string(),
    )
    .expect("broker config");
    fs::set_permissions(config, fs::Permissions::from_mode(0o600)).expect("config permissions");
}

pub(super) fn responses(name: &str) -> (Vec<u8>, Vec<u8>) {
    let bytes = std::fs::read(dekopon_test_support::provider_fixture(name)).expect("component");
    component_responses(&bytes)
}

fn component_responses(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let (manifest, _) = manifest_response(bytes);
    let mut blob = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    )
    .into_bytes();
    blob.extend_from_slice(bytes);
    (manifest, blob)
}

#[test]
fn provider_sync_installs_and_locked_sync_rejects_a_changed_set() {
    use super::env_file::{private_directory, write_owner_only};
    use dekopon_brokerd::ProviderLock;
    use serde_json::Value;
    use std::{fs, process::Command};

    let component = fs::read(dekopon_test_support::provider_fixture(
        "cli-probe-provider.wasm",
    ))
    .expect("component");
    let (manifest, blob) = component_responses(&component);
    let tls = test_tls::TestTls::new();
    let mut registry = test_tls::TokenApi::serving(&tls, vec![manifest, blob]);
    let authority = registry.endpoint.trim_start_matches("https://");
    let source = format!("{authority}/test/provider:1.0.0");
    let desired = format!(
        "apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {source}\n"
    );
    let root = private_directory();
    let set = root.path().join("providers.yaml");
    let lock = root.path().join("providers.lock.yaml");
    let store = root.path().join("store");
    let bundle = root.path().join("ca.pem");
    write_owner_only(&set, desired.as_bytes());
    write_owner_only(&bundle, tls.ca_pem.as_bytes());

    let mut sync = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    sync.args(["provider", "sync", "--output=json", "--provider-set"])
        .arg(&set)
        .arg("--lock-file")
        .arg(&lock)
        .arg("--store")
        .arg(&store)
        .env("DEKOPON_REGISTRY_CA_BUNDLE", bundle)
        .env("RUST_LOG", "warn");
    let output = sync.output().expect("run sync");
    assert!(output.status.success(), "{output:?}");
    let lock: ProviderLock = serde_yaml::from_slice(&fs::read(lock).expect("lock")).expect("YAML");
    let [provider] = &lock.providers[..] else {
        panic!("expected one locked provider")
    };
    assert_eq!(provider.source, source);
    let digest = &provider.component_digest;
    let hex = digest.strip_prefix("sha256:").expect("component digest");
    let installed = store.join("blobs/sha256").join(format!("{hex}.wasm"));
    assert!(fs::read(installed).expect("installed component") == component);
    let report: Value = serde_json::from_slice(&output.stdout).expect("sync report");
    assert_eq!(report["providers"], 1);
    assert_eq!(report["fetched"], 1);
    assert_eq!(report["lockChanged"], true);
    for path in ["manifests/1.0.0", &format!("blobs/{digest}")] {
        let request = registry.requests.try_recv().expect("registry request");
        let request = String::from_utf8(request).expect("HTTP request");
        assert!(request.starts_with(&format!("GET /v2/test/provider/{path} HTTP/1.1\r\n")));
        assert!(!request.to_ascii_lowercase().contains("\r\nauthorization:"));
    }

    write_owner_only(
        &set,
        format!("{desired}  - source: {authority}/test/other:1.0.0\n").as_bytes(),
    );
    registry.finish().expect("registry served both requests");
    drop(registry);
    let output = sync.arg("--locked").output().expect("run locked sync");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).expect("UTF-8 diagnostic");
    assert!(
        stderr.contains("provider set changed relative to the lock"),
        "{stderr}"
    );
}

#[test]
fn strict_check_resolves_a_moved_tag_equally_in_fresh_and_reused_stores() {
    use serde_json::{Value, json};
    use std::{fs, path::Path, process::Command};

    let (old, clock) = responses("clock-probe-provider.wasm");
    let (current, cli) = responses("cli-probe-provider.wasm");
    let tls = test_tls::TestTls::new();
    let registry = test_tls::TokenApi::serving(
        &tls,
        vec![
            old,
            clock,
            current.clone(),
            cli.clone(),
            current.clone(),
            current,
            cli,
        ],
    );
    let authority = registry.endpoint.trim_start_matches("https://");
    let root = tempfile::tempdir().expect("fixtures");
    let config = root.path().join("broker.yaml");
    write_check_config(&config);
    let bundle = root.path().join("ca.pem");
    fs::write(&bundle, tls.ca_pem).expect("CA bundle");
    let set = root.path().join("providers.yaml");
    let check = |store: &Path| {
        let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .arg("check")
            .arg(&config)
            .arg("--provider-set")
            .arg(&set)
            .arg("--store")
            .arg(store)
            .args(["--output=json", "--download-concurrency=1"])
            .env("DEKOPON_REGISTRY_CA_BUNDLE", &bundle)
            .output()
            .expect("run check");
        let report: Value = serde_json::from_slice(&output.stdout).expect("JSON report");
        assert!(output.status.success(), "{report}");
        report
    };
    let kept = root.path().join("kept");
    let fresh = root.path().join("fresh");
    let desired = format!(
        "apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {authority}/test/provider:1.0.0\n"
    );
    fs::write(
        &set,
        format!("{desired}  - source: {authority}/test/other:1.0.0\n"),
    )
    .expect("old set");
    check(&kept);
    fs::write(&set, desired).expect("new set");
    let warm = check(&kept);
    let cold = check(&fresh);
    assert_eq!(cold["ok"], true);
    assert_eq!(cold["problems"], json!([]));
    for field in ["ok", "problems", "warnings"] {
        assert_eq!(warm[field], cold[field], "{field}");
    }
    assert!(cold.get("accessChanges").is_none());
    assert_eq!(warm["timings"]["validateLoad"]["compiledCacheHits"], 1);
    let lock = |store: &Path| fs::read(store.join("providers.lock.yaml")).expect("lock");
    assert_eq!(lock(&kept), lock(&fresh));
}

#[test]
fn materialized_relaxed_check_reports_skipped_stages_as_problems() {
    use std::{fs, process::Command, time::Duration};

    use serde_json::{Value, json};

    let tls = test_tls::TestTls::new();
    let (registry, digest) = registry_for_relaxed_checks(&tls);

    let root = tempfile::tempdir().expect("fixtures");
    let config = root.path().join("broker.yaml");
    let provider_set = root.path().join("providers.yaml");
    let bundle = root.path().join("ca.pem");
    let store = root.path().join("store");
    let workflows = root.path().join("absent-workflows");
    let authority = registry.endpoint.trim_start_matches("https://");
    write_check_config(&config);
    fs::write(
        &provider_set,
        format!("apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {authority}/test/provider:1.0.0\n"),
    )
    .expect("provider set");
    fs::write(&bundle, tls.ca_pem).expect("CA bundle");

    let skipped = json!([
        "providers, policy and capabilities skipped under relaxed verification",
        "essential workflows skipped under relaxed verification"
    ]);
    for (flag, status, skipped_key, empty_key) in [
        (Some("--materialized"), 1, "problems", "warnings"),
        (None, 0, "warnings", "problems"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .arg("check")
            .arg(&config)
            .arg("--provider-verification=relaxed")
            .arg("--provider-set")
            .arg(&provider_set)
            .arg("--store")
            .arg(&store)
            .arg("--workflows")
            .arg(&workflows)
            .arg("--output=json")
            .args(flag)
            .env("DEKOPON_REGISTRY_CA_BUNDLE", &bundle)
            .output()
            .expect("run check");
        let report: Value = serde_json::from_slice(&output.stdout).expect("JSON report");
        assert_eq!(report["timings"]["probe"]["succeeded"], true, "{report}");
        assert_eq!(output.status.code(), Some(status), "{report}");
        assert_eq!(report[skipped_key], skipped);
        assert_eq!(report[empty_key], json!([]));
    }

    let manifest_request = "GET /v2/test/provider/manifests/1.0.0 HTTP/1.1\r\n";
    let blob_request = format!("HEAD /v2/test/provider/blobs/{digest} HTTP/1.1\r\n");
    for expected in [
        manifest_request,
        &blob_request,
        manifest_request,
        &blob_request,
    ] {
        let request = registry
            .requests
            .recv_timeout(Duration::from_secs(5))
            .expect("registry request");
        assert!(request.starts_with(expected.as_bytes()));
    }
}

fn registry_for_relaxed_checks(tls: &test_tls::TestTls) -> (test_tls::TokenApi, String) {
    let component = std::fs::read(dekopon_test_support::provider_fixture(
        "cli-probe-provider.wasm",
    ))
    .expect("checked cli-probe component");
    let (manifest, digest) = manifest_response(&component);
    let size = component.len();
    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n")
        .into_bytes();
    let registry =
        test_tls::TokenApi::serving(tls, vec![manifest.clone(), head.clone(), manifest, head]);
    (registry, digest)
}

fn manifest_response(component: &[u8]) -> (Vec<u8>, String) {
    use dekopon_brokerd::{PROVIDER_ARTIFACT_TYPE, PROVIDER_LAYER_MEDIA_TYPE};
    use serde_json::json;
    use sha2::{Digest as _, Sha256};
    use test_tls::response;

    let sha256 = |bytes: &[u8]| {
        use std::fmt::Write as _;
        let mut digest = String::from("sha256:");
        for byte in Sha256::digest(bytes) {
            write!(&mut digest, "{byte:02x}").expect("digest encodes");
        }
        digest
    };
    let digest = sha256(component);
    let size = component.len();
    let manifest_type = "application/vnd.oci.image.manifest.v1+json";
    let manifest = json!({
        "schemaVersion": 2,
        "mediaType": manifest_type,
        "artifactType": PROVIDER_ARTIFACT_TYPE,
        "config": {
            "mediaType": "application/vnd.oci.empty.v1+json",
            "digest": sha256(b"{}"),
            "size": 2
        },
        "layers": [{"mediaType": PROVIDER_LAYER_MEDIA_TYPE, "digest": digest, "size": size}]
    });
    let manifest = String::from_utf8(response("200 OK", &manifest.to_string()))
        .expect("UTF-8 fixture response")
        .replacen(
            "Content-Type: application/json",
            &format!("Content-Type: {manifest_type}"),
            1,
        )
        .into_bytes();
    (manifest, digest)
}
