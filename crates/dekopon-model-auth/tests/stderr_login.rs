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
use dekopon_model_auth::chatgpt::login_at_local_endpoints;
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
