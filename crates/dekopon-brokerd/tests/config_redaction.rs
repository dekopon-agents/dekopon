#![cfg(unix)]

use std::{fs, os::unix::fs::PermissionsExt as _, path::Path, process::Command};

fn write_owner_only(path: &Path, contents: &[u8]) {
    fs::write(path, contents).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
}

#[test]
fn config_decode_errors_and_broker_exit_never_expose_document_bytes() {
    let sentinel = "Bearer-config-redaction-sentinel-7b4e926a";
    let root = tempfile::tempdir().expect("create configuration fixture");
    let path = root.path().join("broker.yaml");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create fragment directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
        .expect("secure fragment directory");
    for document in [sentinel.to_owned(), format!("{sentinel}: true\n")] {
        write_owner_only(&path, document.as_bytes());
        write_owner_only(&directory.join("broker.yaml"), document.as_bytes());
        for input in [&path, &directory] {
            let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
                .arg("--config")
                .arg(input)
                .output()
                .expect("run Cargo-built brokerd");
            assert_eq!(output.status.code(), Some(1));
            let event: serde_json::Value = serde_json::from_slice(&output.stderr)
                .expect("observed.rs emits one broker_exit JSON event");
            assert_eq!(event["event"], "broker_exit");
            assert_eq!(event["message"], "broker.exit");
            assert!(
                !event["error"]
                    .as_str()
                    .expect("error field")
                    .contains(sentinel)
            );
            assert!(!String::from_utf8_lossy(&output.stdout).contains(sentinel));
            assert!(!String::from_utf8_lossy(&output.stderr).contains(sentinel));
        }
    }
}
