#![cfg(unix)]

use std::{
    fs,
    os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _},
    path::{Path, PathBuf},
    process::{Command, Output},
};

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::registry_ca_bundle::{
    manifest_response,
    test_tls::{TestTls, TokenApi},
};

const CHANGE: &str = "cli-probe adds host import dekopon:stdio/streams@0.1.0";

fn write_private(path: &Path, bytes: &[u8]) {
    use std::io::Write as _;
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .expect("open fixture file")
        .write_all(bytes)
        .expect("write fixture file");
}

struct Fixture {
    root: tempfile::TempDir,
    component: Vec<u8>,
    digest: String,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("fixtures");
        let component = fs::read(dekopon_test_support::provider_fixture(
            "cli-probe-provider.wasm",
        ))
        .expect("checked cli-probe component");
        let digest = Sha256::digest(&component)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        write_private(
            &root.path().join("broker.yaml"),
            json!({
                "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
                "socketPath": "broker.sock",
                "providerSet": {"lockPath": "providers.lock.yaml", "storePath": "store"},
                "identities": [{
                    "uid": dekopon_brokerd::current_uid(),
                    "principal": "gateway",
                    "actor": {"type": "service", "principal": "gateway"}
                }]
            })
            .to_string()
            .as_bytes(),
        );
        write_private(
            &root.path().join("providers.yaml"),
            b"apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: ghcr.io/example/cli-probe:1.0.0\n",
        );
        Self {
            root,
            component,
            digest,
        }
    }

    fn lock_path(&self) -> PathBuf {
        self.root.path().join("check/providers.lock.yaml")
    }

    fn keep_lock_without_the_stdio_import(&self) {
        let blobs = self.root.path().join("check/store/blobs/sha256");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&blobs)
            .expect("private store");
        write_private(
            &blobs.join(format!("{}.wasm", self.digest)),
            &self.component,
        );
        write_private(
            &self.lock_path(),
            json!({
                "apiVersion": "dekopon.dev/provider-lock/v1alpha1",
                "providers": [{
                    "source": "ghcr.io/example/cli-probe:1.0.0",
                    "resolvedVersion": "1.0.0",
                    "manifestDigest": format!("sha256:{}", "1".repeat(64)),
                    "componentDigest": format!("sha256:{}", self.digest),
                    "componentBytes": self.component.len(),
                    "providerId": "cli-probe",
                    "access": {"imports": [], "effects": {}}
                }]
            })
            .to_string()
            .as_bytes(),
        );
    }

    fn check(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("run check")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
        command
            .arg("check")
            .arg(self.root.path().join("broker.yaml"))
            .arg("--provider-set")
            .arg(self.root.path().join("providers.yaml"))
            .arg("--store")
            .arg(self.root.path().join("check"))
            .args(args);
        command
    }
}

fn report(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| panic!("{error}: {output:?}"))
}

#[test]
fn an_access_approval_sets_only_accepted() {
    let fixture = Fixture::new();
    fixture.keep_lock_without_the_stdio_import();
    let output = fixture.check(&["--output=json"]);
    let unapproved = report(&output);
    assert_eq!(output.status.code(), Some(0), "{unapproved}");
    let approval = unapproved["accessChanges"]["approval"]
        .as_str()
        .expect("approval")
        .to_owned();
    assert_eq!(
        unapproved["accessChanges"],
        json!({"compared": true, "changes": [CHANGE], "approval": approval, "accepted": false})
    );
    let resolved = fs::read(fixture.lock_path()).expect("resolved lock");

    let other = format!("sha256:{}", "a".repeat(64));
    for (value, accepted) in [(&approval, true), (&other, false)] {
        fixture.keep_lock_without_the_stdio_import();
        let output = fixture.check(&["--output=json", "--accept-access-change", value]);
        let checked = report(&output);
        assert_eq!(output.status.code(), Some(0), "{checked}");
        assert_eq!(
            checked["accessChanges"],
            json!({"compared": true, "changes": [CHANGE], "approval": approval, "accepted": accepted})
        );
        for key in ["ok", "problems", "warnings"] {
            assert_eq!(checked[key], unapproved[key], "{key}");
        }
        assert_eq!(
            fs::read(fixture.lock_path()).expect("resolved lock"),
            resolved
        );
    }

    fixture.keep_lock_without_the_stdio_import();
    let table = String::from_utf8(fixture.check(&[]).stdout).expect("UTF-8 table");
    let access = table
        .lines()
        .filter(|line| line.starts_with("access\t"))
        .collect::<Vec<_>>();
    assert_eq!(
        access,
        [
            format!("access\t{CHANGE}"),
            format!("access\tapproval {approval} (not accepted)"),
        ]
    );

    let unchanged = report(&fixture.check(&["--output=json", "--accept-access-change", &approval]));
    assert_eq!(
        unchanged["accessChanges"],
        json!({"compared": true, "changes": [], "accepted": false})
    );
}

#[test]
fn a_check_over_an_empty_store_warns_that_access_was_not_compared() {
    let fixture = Fixture::new();
    let tls = TestTls::new();
    let (manifest, _) = manifest_response(&fixture.component);
    let mut blob = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        fixture.component.len()
    )
    .into_bytes();
    blob.extend_from_slice(&fixture.component);
    let registry = TokenApi::serving(&tls, vec![manifest, blob]);
    let authority = registry.endpoint.trim_start_matches("https://");
    write_private(
        &fixture.root.path().join("providers.yaml"),
        format!("apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {authority}/test/provider:1.0.0\n").as_bytes(),
    );
    let bundle = fixture.root.path().join("ca.pem");
    write_private(&bundle, tls.ca_pem.as_bytes());
    let output = fixture
        .command(&["--output=json"])
        .env("DEKOPON_REGISTRY_CA_BUNDLE", &bundle)
        .output()
        .expect("run check");
    let checked = report(&output);
    assert_eq!(output.status.code(), Some(0), "{checked}");
    assert_eq!(checked["ok"], true);
    assert_eq!(
        checked["accessChanges"],
        json!({"compared": false, "changes": [], "accepted": false})
    );
    assert!(
        checked["warnings"]
            .as_array()
            .expect("warnings")
            .contains(&json!(
                "provider access not compared: the store held no previous provider lock"
            )),
        "{checked}"
    );
}
