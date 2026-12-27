#![cfg(test)]
#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::Redacted;
use dekopon_model_auth::chatgpt::{self, login_at_local_endpoints};
use serde_json::json;
use tempfile::TempDir;
use tracing_subscriber::util::SubscriberInitExt as _;

#[path = "support/mock.rs"]
#[allow(dead_code, reason = "each test crate drives part of the shared server")]
mod mock;
use mock::{MockResponse, MockServer, client_trusting};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Saved {
    refresh: Redacted<String>,
    account_id: String,
}

fn load_credentials(path: &Path) -> serde_json::Result<Saved> {
    serde_json::from_slice(&fs::read(path).unwrap())
}

fn fake_access(account: &str) -> String {
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({
            "https://api.openai.com/auth": {"chatgpt_account_id": account}
        }))
        .expect("serialize JWT fixture"),
    );
    format!("header.{payload}.signature")
}

#[test]
fn login_persists_after_stale_cleanup_with_stderr_logging_without_deadlock() {
    use std::{
        process::{Command, Stdio},
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    };
    const CHILD_ENDPOINT: &str = "DEKOPON_TEST_STDERR_LOGIN_ENDPOINT";
    const CHILD_PATH: &str = "DEKOPON_TEST_STDERR_LOGIN_PATH";
    if let Ok(endpoint) = std::env::var(CHILD_ENDPOINT) {
        struct LoggedStderr(Arc<AtomicUsize>);
        impl io::Write for LoggedStderr {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.fetch_add(1, Ordering::SeqCst);
                io::Write::write(&mut io::stderr(), bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                io::Write::flush(&mut io::stderr())
            }
        }
        let writes = Arc::new(AtomicUsize::new(0));
        let logged = Arc::clone(&writes);
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || LoggedStderr(Arc::clone(&logged)))
            .finish()
            .try_init()
            .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let path = PathBuf::from(std::env::var_os(CHILD_PATH).unwrap());
        runtime
            .block_on(login_at_local_endpoints(
                Some(&path),
                &client_trusting(&[]),
                &endpoint,
            ))
            .unwrap();
        assert!(
            writes.load(Ordering::SeqCst) > 0,
            "the save worker must log through stderr"
        );
        return;
    }
    let server = MockServer::start(vec![
        MockResponse::json(
            json!({"device_auth_id": "device-1", "user_code": "CODE-1234", "interval": 0}),
        ),
        MockResponse::json(
            json!({"authorization_code": "authorization-1", "code_verifier": "verifier-1"}),
        ),
        MockResponse::json(
            json!({"access_token": fake_access("acct-login"), "refresh_token": "refresh-1", "expires_in": 3600}),
        ),
    ]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let stale = path.with_extension("tmp-0");
    fs::write(&stale, "abandoned synthetic credential").unwrap();
    let endpoint = format!("{}/login-prefix", server.base_url());
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "login_persists_after_stale_cleanup_with_stderr_logging_without_deadlock",
            "--nocapture",
        ])
        .env(CHILD_ENDPOINT, &endpoint)
        .env(CHILD_PATH, &path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let completed = loop {
        if child.try_wait().unwrap().is_some() {
            break true;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            break false;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let output = child.wait_with_output().unwrap();
    assert!(
        completed,
        "login deadlocked while its save worker logged to stderr"
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!stale.exists());
    let saved = load_credentials(&path).unwrap();
    assert_eq!(saved.account_id, "acct-login");
    assert_eq!(saved.refresh.expose(), "refresh-1");
    assert_eq!(
        server.request_uris(),
        ["device-code", "device-token", "token"].map(|part| format!("{endpoint}/{part}"))
    );
}

#[tokio::test]
async fn document_logins_and_memory_refresh_leave_home_and_tmp_empty() {
    use std::{env, process::Command};

    const CHILD: &str = "DEKOPON_TEST_DOCUMENT_LOGIN";
    if env::var_os(CHILD).is_none() {
        let empty = TempDir::new().unwrap();
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "document_logins_and_memory_refresh_leave_home_and_tmp_empty",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("HOME", empty.path())
            .env("TMPDIR", empty.path())
            .env_remove("DEKOPON_CHATGPT_AUTH_FILE")
            .env_remove("XDG_CONFIG_HOME")
            .current_dir(empty.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains("Enter code: fixture-device"));
        for secret in [
            "fixture-authorization",
            "fixture-verifier",
            "fixture-paste",
            "fixture-refresh",
            "fixture-access",
            "header.",
        ] {
            assert!(!stderr.contains(secret));
        }
        assert!(fs::read_dir(empty.path()).unwrap().next().is_none());
        return;
    }
    let client = client_trusting(&[]);
    let refresh = chatgpt::RefreshClient::new(client.clone(), Duration::from_secs(5));
    chatgpt_document(&client, &refresh).await;
    claude_document(&client, &refresh).await;
}

async fn chatgpt_document(client: &reqwest::Client, refresh: &chatgpt::RefreshClient) {
    let server = MockServer::start(vec![
        MockResponse::json(
            json!({"device_auth_id":"fixture", "user_code":"fixture-device", "interval":0}),
        ),
        MockResponse::json(
            json!({"authorization_code":"fixture-authorization", "code_verifier":"fixture-verifier"}),
        ),
        MockResponse::json(
            json!({"access_token":fake_access("initial"), "refresh_token":"fixture-refresh", "expires_in":30}),
        ),
        MockResponse::json(
            json!({"access_token":fake_access("rotated"), "refresh_token":"fixture-refresh-new", "expires_in":3600}),
        ),
    ]);
    let base = server.base_url();
    let login = chatgpt::login_document_at_local_endpoints(client, &base)
        .await
        .unwrap();
    assert_eq!(login.account_id, "initial");
    let (saved, mut documents) = tokio::sync::mpsc::channel(2);
    let memory = Arc::new(
        chatgpt::CredentialMemory::with_endpoints(
            login.document.expose(),
            move |document| {
                saved.try_send(document).unwrap();
                async { Ok(()) }
            },
            chatgpt::ChatGptEndpoints::local(&base),
        )
        .unwrap(),
    );
    let current = memory.current(refresh).await.unwrap();
    assert_eq!(current.refresh, Some(chatgpt::RefreshOutcome::Rotated));
    assert_eq!(current.account_id, "rotated");
    assert_eq!(current.access.expose(), &fake_access("rotated"));
    let saved = documents.try_recv().unwrap();
    let restored = Arc::new(
        chatgpt::CredentialMemory::with_endpoints(
            saved.expose(),
            |_| async { panic!("unchanged") },
            chatgpt::ChatGptEndpoints::local(&base),
        )
        .unwrap(),
    );
    assert_eq!(
        restored.current(refresh).await.unwrap().access,
        current.access
    );
    assert_eq!(
        serde_json::from_slice::<Saved>(saved.expose())
            .unwrap()
            .refresh
            .expose(),
        "fixture-refresh-new"
    );
    memory.drain().await;
    assert!(documents.try_recv().is_err());
    assert_eq!(
        server.request_uris(),
        ["device-code", "device-token", "token", "token"].map(|part| format!("{base}/{part}"))
    );
    assert!(server.requests()[3].contains("refresh_token=fixture-refresh"));
    let shown = format!("{login:?} {memory:?} {current:?}");
    assert!(!shown.contains("fixture-refresh") && !shown.contains("header."));
}

async fn claude_document(
    client: &reqwest::Client,
    refresh: &dekopon_model_auth::claude::RefreshClient,
) {
    use dekopon_model_auth::claude::{self, ClaudeEndpoints, CredentialMemory};

    let server = MockServer::start(vec![MockResponse::json(json!({
        "access_token": "fixture-access", "refresh_token": "fixture-refresh",
        "scope": "user:profile", "expires_in": 3600
    }))]);
    let base = server.base_url();
    let pending = claude::login_with_endpoints(
        &["user:profile", "user:inference"],
        ClaudeEndpoints::local(&base),
    )
    .unwrap();
    let state = reqwest::Url::parse(pending.authorize_url())
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "state")
        .unwrap()
        .1
        .into_owned();
    let login = pending
        .finish_document(client, &Redacted::new(format!("fixture-paste#{state}")))
        .await
        .unwrap();
    assert_eq!(login.scopes, ["user:profile"]);
    let memory = Arc::new(
        CredentialMemory::with_endpoints(
            login.document.expose(),
            |_| async { panic!("unchanged") },
            ClaudeEndpoints::local(&base),
        )
        .unwrap(),
    );
    let current = memory.current(refresh).await.unwrap();
    assert_eq!(current.access.expose(), "fixture-access");
    assert_eq!(current.scopes, login.scopes);
    assert_eq!(current.refresh, None);
    memory.drain().await;
    assert_eq!(server.request_uris(), [format!("{base}/token")]);
    let shown = format!("{pending:?} {login:?} {memory:?} {current:?}");
    assert!(!shown.contains("fixture-") && !shown.contains(&state));
}
