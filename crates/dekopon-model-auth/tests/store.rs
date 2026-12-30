#![cfg(test)]
#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]

use std::{
    env,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_core::Redacted;
use dekopon_model_auth::claude::{
    ClaudeEndpoints, ClaudeError, CredentialFile, RefreshClient, RefreshOutcome,
    export_credentials, login_with_endpoints, logout,
};
use serde_json::{Value, json};
use tempfile::TempDir;

#[path = "support/mock.rs"]
#[allow(dead_code, reason = "each test crate drives part of the shared server")]
mod mock;
use mock::{MockResponse, MockServer, client_trusting};

const CHILD_DIR: &str = "DEKOPON_TEST_LOGIN_DIR";

fn response(label: &str, expires_in: u64) -> MockResponse {
    MockResponse::json(json!({
        "access_token": format!("access-{label}"),
        "refresh_token": format!("refresh-{label}"),
        "expires_in": expires_in,
        "scope": "user:profile",
    }))
}

async fn publish(path: &Path, label: &str, expires_in: u64) {
    let server = MockServer::start(vec![response(label, expires_in)]);
    let login = login_with_endpoints(
        &["user:profile"],
        ClaudeEndpoints::local(&server.base_url()),
    )
    .unwrap();
    let state = reqwest::Url::parse(login.authorize_url())
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "state")
        .unwrap()
        .1
        .into_owned();
    login
        .finish(
            &client_trusting(&[]),
            &Redacted::new(format!("fixture#{state}")),
            path,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn refresh_respects_login_and_logout_in_another_process() {
    if let Some(dir) = env::var_os(CHILD_DIR) {
        let dir = PathBuf::from(dir);
        logout(&dir.join("logout.json")).unwrap();
        publish(&dir.join("login.json"), "replacement", 120).await;
        return;
    }

    let temp = TempDir::new().unwrap();
    let removed = temp.path().join("logout.json");
    let replaced = temp.path().join("login.json");
    let open = async |path: &Path, server: &MockServer| {
        publish(path, "original", 240).await;
        Arc::new(
            CredentialFile::with_endpoints(path, ClaudeEndpoints::local(&server.base_url()))
                .unwrap(),
        )
    };
    let logout_server = MockServer::start(vec![response("unexpected", 3600)]);
    let login_server = MockServer::start(vec![response("rotated", 3600)]);
    let first = open(&removed, &logout_server).await;
    let second = open(&replaced, &login_server).await;

    let stdout = temp.path().join("stdout");
    let stderr = temp.path().join("stderr");
    let mut child = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "refresh_respects_login_and_logout_in_another_process",
        ])
        .env(CHILD_DIR, temp.path())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            break None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let stdout = std::fs::read(stdout).unwrap();
    let stdout = String::from_utf8_lossy(&stdout);
    let stderr = std::fs::read(stderr).unwrap();
    let stderr = String::from_utf8_lossy(&stderr);
    let status = status.unwrap_or_else(|| {
        panic!("child did not finish the login and logout\nstdout:\n{stdout}\nstderr:\n{stderr}")
    });
    assert!(
        status.success()
            && stdout.trim_end().lines().next_back().is_some_and(|line| {
                line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")
            }),
        "expected one passing child test ({status})\nstdout:\n{stdout}\nstderr:\n{stderr}",
    );
    assert!(!removed.exists());
    assert!(
        second.status().unwrap().expires_at
            > CredentialFile::open(&replaced)
                .unwrap()
                .status()
                .unwrap()
                .expires_at
    );
    let client = RefreshClient::new(client_trusting(&[]), Duration::from_secs(2));
    let refused = first.current(&client).await;
    let rotated = second.current(&client).await.unwrap();
    assert_eq!(logout_server.connections(), 0);
    assert!(!removed.exists());
    assert!(matches!(refused, Err(ClaudeError::NotLoggedIn { .. })));
    assert_eq!(
        login_server.request_uris(),
        [format!("{}/token", login_server.base_url())]
    );
    let requests = login_server.requests();
    let body: Value = serde_json::from_str(requests[0].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["refresh_token"], "refresh-replacement");
    assert_eq!(rotated.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(rotated.access.expose(), "access-rotated");
    let saved: Value =
        serde_json::from_str(export_credentials(&replaced).unwrap().expose_document()).unwrap();
    assert_eq!(saved["access"], "access-rotated");
    assert_eq!(saved["refresh"], "refresh-rotated");
}
