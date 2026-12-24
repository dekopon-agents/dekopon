use std::{fs, io, path::Path, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::{
    Redacted,
    private_file::{lock_path as credential_lock_path, open_lock_file},
};
use serde_json::json;
use tempfile::TempDir;

use super::{
    AUTH_VERSION, AuthPathEnvironment, ChatGpt, ChatGptCredentials, ChatGptEndpoints, ChatGptError,
    CredentialFile, DEFAULT_AUTH_FILE_NAME, OsString, PathBuf, RefreshClient, RefreshOutcome,
    export_credentials, exported_path, extract_account_id, login_with_endpoints, logout, status,
};
use crate::{
    credential,
    mock::{MockResponse, MockServer, client_trusting, generated_refresh_issuer},
};

fn load_credentials(path: &Path) -> Result<ChatGptCredentials, ChatGptError> {
    credential::load::<ChatGpt>(path)
}

fn save_credentials(path: &Path, credentials: &ChatGptCredentials) -> Result<(), ChatGptError> {
    credential::save::<ChatGpt>(path, credentials)
}

fn exports(
    environment: Option<&str>,
    xdg_config_home: Option<&str>,
    home: Option<&str>,
) -> AuthPathEnvironment {
    let export = |value: Option<&str>| exported_path(value.map(OsString::from));
    AuthPathEnvironment {
        environment: export(environment),
        xdg_config_home: export(xdg_config_home),
        home: export(home),
        app_data: None,
    }
}

#[test]
fn an_empty_xdg_config_home_falls_through_to_home() {
    let resolved = exports(None, Some(""), Some("/home/operator"))
        .resolve(DEFAULT_AUTH_FILE_NAME)
        .expect("an empty tier falls through to the next one");

    assert_eq!(
        resolved,
        PathBuf::from("/home/operator/.config/dekopon/chatgpt-auth.json")
    );
}

#[test]
fn every_tier_being_empty_is_the_same_as_every_tier_being_unset() {
    let refused = exports(Some(""), Some(""), Some(""))
        .resolve(DEFAULT_AUTH_FILE_NAME)
        .expect_err("no tier applies");

    let ChatGptError::Configuration(message) = refused else {
        panic!("an exhausted ladder is a configuration error: {refused:?}");
    };
    assert!(
        message.contains("DEKOPON_CHATGPT_AUTH_FILE"),
        "the refusal must name the way out it accepts: {message}"
    );
}

#[test]
fn a_relative_credential_path_is_refused_by_name() {
    let refused = exports(Some("dekopon-auth.json"), None, None)
        .resolve(DEFAULT_AUTH_FILE_NAME)
        .expect_err("a relative credential path is refused");

    let ChatGptError::Configuration(message) = refused else {
        panic!("a relative credential path is a configuration error: {refused:?}");
    };
    assert!(
        message.contains("dekopon-auth.json"),
        "the refusal must name the path an operator will go and look at: {message}"
    );
    assert!(
        message.contains("DEKOPON_CHATGPT_AUTH_FILE"),
        "the refusal must name the variable that produced it: {message}"
    );
}

#[test]
fn a_relative_xdg_config_home_is_refused_rather_than_written_into_the_cwd() {
    let refused = exports(None, Some("relative-config"), Some("/home/operator"))
        .resolve(DEFAULT_AUTH_FILE_NAME)
        .expect_err("a relative tier is refused rather than silently used");

    let ChatGptError::Configuration(message) = refused else {
        panic!("a relative credential path is a configuration error: {refused:?}");
    };
    assert!(
        message.contains("relative-config"),
        "the refusal must name the path an operator will go and look at: {message}"
    );
}

#[test]
fn an_auth_path_that_cannot_be_read_is_a_read_failure_with_its_io_kind() {
    let temp = TempDir::new().expect("temporary directory");

    let Err(ChatGptError::ReadAuth { source, .. }) = load_credentials(temp.path()) else {
        panic!("an unreadable auth path is a read failure");
    };
    assert_eq!(source.kind(), io::ErrorKind::IsADirectory);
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
fn extracts_chatgpt_account_from_access_token() {
    assert_eq!(
        extract_account_id(&fake_access("acct-test")).expect("valid fixture"),
        "acct-test"
    );
}

#[test]
fn a_malformed_access_token_reports_which_decode_failed_and_where() {
    let bad_base64 = extract_account_id("header.not base64!.signature")
        .expect_err("a non-base64 payload segment is rejected")
        .to_string();
    assert!(bad_base64.contains("invalid JWT encoding"), "{bad_base64}");
    assert!(
        bad_base64.len()
            > "invalid ChatGPT authentication response: access token has invalid JWT encoding"
                .len(),
        "the decoder's own diagnosis is threaded through: {bad_base64}"
    );

    let payload = URL_SAFE_NO_PAD.encode(b"{\"not\": ");
    let bad_json = extract_account_id(&format!("header.{payload}.signature"))
        .expect_err("a payload that is not JSON is rejected")
        .to_string();
    assert!(bad_json.contains("invalid JWT JSON"), "{bad_json}");
    assert!(
        bad_json.contains("column"),
        "serde_json's position survives: {bad_json}"
    );
}

#[test]
fn stores_credentials_without_exposing_them_in_status() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let credentials = ChatGptCredentials {
        version: AUTH_VERSION,
        access: Redacted::new(fake_access("acct-test")),
        refresh: Redacted::new("refresh-secret".to_owned()),
        expires_at: u64::MAX,
        account_id: "acct-test".to_owned(),
    };

    save_credentials(&path, &credentials).expect("save credentials");
    let loaded = load_credentials(&path).expect("load credentials");

    assert_eq!(loaded.account_id, "acct-test");
    assert_eq!(loaded.refresh.expose(), "refresh-secret");
    let status = status(Some(&path)).expect("credential status");
    assert!(status.signed_in);
    assert!(!status.expired);
    assert!(!format!("{status:?}").contains("refresh-secret"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            fs::metadata(path).expect("metadata").permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn logout_removes_only_dekopons_selected_credential_file() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let unrelated = temp.path().join("other-client.json");
    fs::write(&path, "credential").expect("write credential fixture");
    fs::write(&unrelated, "untouched").expect("write unrelated fixture");

    logout(Some(&path)).expect("logout succeeds");

    assert!(!path.exists());
    assert_eq!(
        fs::read_to_string(unrelated).expect("unrelated file remains"),
        "untouched"
    );
}

#[tokio::test]
async fn device_login_exchanges_and_stores_credentials() {
    let access = fake_access("acct-login");
    let server = MockServer::start(vec![
        MockResponse::json(json!({
            "device_auth_id": "device-1",
            "user_code": "CODE-1234",
            "interval": 0
        })),
        MockResponse::json(json!({
            "authorization_code": "authorization-1",
            "code_verifier": "verifier-1"
        })),
        MockResponse::json(json!({
            "access_token": access,
            "refresh_token": "refresh-1",
            "expires_in": 3600
        })),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let mut output = Vec::new();

    login_with_endpoints(
        Some(&path),
        &client_trusting(&[]),
        ChatGptEndpoints::local(&server.base_url()),
        &mut output,
    )
    .await
    .expect("device login succeeds");

    let credentials = load_credentials(&path).expect("stored credentials");
    assert_eq!(credentials.account_id, "acct-login");
    assert_eq!(credentials.refresh.expose(), "refresh-1");
    let output = String::from_utf8(output).expect("UTF-8 login output");
    assert!(output.contains("CODE-1234"));
    assert_eq!(
        server.request_uris(),
        ["device-code", "device-token", "token"]
            .map(|path| format!("{}/{path}", server.base_url()))
    );
    let requests = server.requests.lock();
    assert!(requests[2].contains("grant_type=authorization_code"));
    assert!(requests[2].contains("code_verifier=verifier-1"));
}

fn credential_fixture(account: &str, refresh: &str, expires_at: u64) -> ChatGptCredentials {
    ChatGptCredentials {
        version: AUTH_VERSION,
        access: Redacted::new(fake_access(account)),
        refresh: Redacted::new(refresh.to_owned()),
        expires_at,
        account_id: account.to_owned(),
    }
}

#[test]
fn saving_sweeps_abandoned_credential_temporaries() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let abandoned = temp.path().join("auth.tmp-424242");
    let unrelated = temp.path().join("other-client.tmp-424242");
    fs::write(&abandoned, "abandoned credential").expect("write abandoned fixture");
    fs::write(&unrelated, "untouched").expect("write unrelated fixture");

    save_credentials(&path, &credential_fixture("acct-test", "refresh-secret", 0))
        .expect("save credentials");

    assert!(
        !abandoned.exists(),
        "a plaintext credential temporary survived a save"
    );
    assert_eq!(
        fs::read_to_string(unrelated).expect("unrelated file remains"),
        "untouched"
    );
    assert_eq!(
        load_credentials(&path)
            .expect("stored credentials")
            .refresh
            .expose(),
        "refresh-secret"
    );
}

#[test]
fn logout_removes_abandoned_credential_temporaries_too() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let abandoned = temp.path().join("auth.tmp-424242");
    let unrelated = temp.path().join("other-client.json");
    save_credentials(&path, &credential_fixture("acct-test", "refresh-secret", 0))
        .expect("save credentials");
    fs::write(&abandoned, "abandoned credential").expect("write abandoned fixture");
    fs::write(&unrelated, "untouched").expect("write unrelated fixture");

    logout(Some(&path)).expect("logout succeeds");

    assert!(!path.exists());
    assert!(
        !abandoned.exists(),
        "logout left a plaintext credential behind under the staging name"
    );
    assert_eq!(
        fs::read_to_string(unrelated).expect("unrelated file remains"),
        "untouched"
    );
}

#[tokio::test]
async fn one_dropped_poll_does_not_abort_the_device_login() {
    let server = MockServer::start(vec![
        MockResponse::json(json!({
            "device_auth_id": "device-1",
            "user_code": "CODE-1234",
            "interval": 0
        })),
        MockResponse::hang_up(),
        MockResponse::json(json!({
            "authorization_code": "authorization-1",
            "code_verifier": "verifier-1"
        })),
        MockResponse::json(json!({
            "access_token": fake_access("acct-login"),
            "refresh_token": "refresh-1",
            "expires_in": 3600
        })),
    ]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let mut output = Vec::new();

    login_with_endpoints(
        Some(&path),
        &client_trusting(&[]),
        ChatGptEndpoints::local(&server.base_url()),
        &mut output,
    )
    .await
    .expect("a dropped poll must not end the login");

    assert_eq!(
        load_credentials(&path)
            .expect("stored credentials")
            .refresh
            .expose(),
        "refresh-1"
    );
    assert_eq!(server.requests().len(), 4);
}

fn export_fixture(path: &Path) {
    let credentials = ChatGptCredentials {
        version: AUTH_VERSION,
        access: Redacted::new(fake_access("acct-export")),
        refresh: Redacted::new("refresh-secret".to_owned()),
        expires_at: 1_700_000_000,
        account_id: "acct-export".to_owned(),
    };
    save_credentials(path, &credentials).expect("save credentials");
}

#[test]
fn export_returns_the_exact_bytes_a_login_would_have_written() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    export_fixture(&path);

    let export = export_credentials(Some(&path)).expect("export credentials");

    assert_eq!(export.path(), path.as_path());
    assert_eq!(
        export.expose_document(),
        fs::read_to_string(&path).expect("read credential file")
    );
    assert!(export.expose_document().ends_with('\n'));
    assert!(export.expose_document().contains("refresh-secret"));
}

#[test]
fn export_debug_rendering_stays_redacted() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    export_fixture(&path);

    let export = export_credentials(Some(&path)).expect("export credentials");

    assert!(!format!("{export:?}").contains("refresh-secret"));
    assert!(format!("{export:?}").contains("REDACTED"));
}

#[test]
fn export_without_a_login_fails_with_the_login_instruction() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("missing-auth.json");

    let error = export_credentials(Some(&path)).expect_err("missing credentials must fail");

    assert!(
        error
            .to_string()
            .contains("dekopon-gatewayd auth chatgpt login")
    );
}

#[test]
fn export_rejects_an_incomplete_credential_file() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    fs::write(
        &path,
        r#"{"version":1,"access":"","refresh":"","expiresAt":0,"accountId":""}"#,
    )
    .expect("write incomplete fixture");

    let error = export_credentials(Some(&path)).expect_err("incomplete credentials must fail");

    assert!(error.to_string().contains("incomplete"), "{error}");
}

#[test]
fn export_rejects_a_malformed_credential_file() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    fs::write(&path, "{ not json").expect("write malformed fixture");

    let error = export_credentials(Some(&path)).expect_err("malformed credentials must fail");

    assert!(error.to_string().contains("could not parse"), "{error}");
}

#[tokio::test]
async fn a_rotated_credential_is_persisted_and_adopted_without_a_second_refresh() {
    let server = MockServer::start(vec![MockResponse::json(json!({
        "access_token": fake_access("acct-rotated"),
        "refresh_token": "refresh-rotated",
        "expires_in": 3600
    }))]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    let endpoints = ChatGptEndpoints::local(&server.base_url());
    let first = Arc::new(
        CredentialFile::with_endpoints(&path, endpoints.clone())
            .expect("first holder opens the credential"),
    );
    let second = Arc::new(
        CredentialFile::with_endpoints(&path, endpoints)
            .expect("second holder opens the same credential"),
    );

    let rotated = first
        .current(&refresh_client())
        .await
        .expect("the refresh succeeds");

    assert_eq!(rotated.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(rotated.account_id, "acct-rotated");
    assert_eq!(rotated.access.expose(), &fake_access("acct-rotated"));
    let stored = load_credentials(&path).expect("stored credentials");
    assert_eq!(
        stored.refresh.expose(),
        "refresh-rotated",
        "the rotated refresh token was not written back"
    );
    assert!(
        credential_lock_path(&path)
            .expect("lock path")
            .try_exists()
            .unwrap_or(false),
        "no lock was taken around the refresh"
    );

    let adopted = second
        .current(&refresh_client())
        .await
        .expect("the second holder adopts");

    assert_eq!(adopted.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(adopted.account_id, "acct-rotated");
    assert_eq!(
        server.requests().len(),
        1,
        "the second holder spent a refresh token the first had already retired"
    );

    let reused = second
        .current(&refresh_client())
        .await
        .expect("the adopted token is still current");
    assert_eq!(reused.refresh, None);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn a_refresh_that_cannot_lock_fails_without_spending_the_refresh_token() {
    let server = MockServer::start(Vec::new());
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    fs::create_dir(credential_lock_path(&path).expect("lock path")).expect("block the lock");
    let credential = Arc::new(
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local(&server.base_url()))
            .expect("the credential opens"),
    );

    let refused = credential
        .current(&refresh_client())
        .await
        .expect_err("an unlocked refresh is refused");

    assert!(
        matches!(refused, ChatGptError::LockAuth { .. }),
        "{refused:?}"
    );
    assert!(server.requests().is_empty(), "the refresh token was spent");
    assert_eq!(
        load_credentials(&path).expect("stored").refresh.expose(),
        "refresh-old"
    );
}

#[tokio::test]
async fn a_rejected_refresh_grant_carries_the_oauth_code_as_a_field() {
    let refresh = "refresh-old-sentinel-7c1e";
    let access = fake_access("acct-old");
    let server = MockServer::start(vec![MockResponse::failure(
        400,
        json!({
            "error": "invalid_grant",
            "error_description": format!("token expired or revoked: {refresh} {access}"),
        }),
    )]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", refresh, 0)).expect("save credentials");
    let credential = Arc::new(
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local(&server.base_url()))
            .expect("the credential opens"),
    );

    let refused = credential
        .current(&refresh_client())
        .await
        .expect_err("a rejected grant must not produce a token");

    let ChatGptError::TokenRefused {
        status,
        code,
        detail,
        ..
    } = &refused
    else {
        panic!("a refused grant is a token-endpoint refusal: {refused:?}");
    };
    assert_eq!(*status, 400);
    assert_eq!(
        code.as_deref(),
        Some("invalid_grant"),
        "the refusal must carry the OAuth code a caller classifies on, as a field"
    );
    assert!(detail.contains("token expired or revoked"), "{detail}");
    let logged = dekopon_core::cause_chain(&refused);
    assert!(!logged.contains("token expired or revoked"), "{logged}");
    assert!(
        logged.starts_with("ChatGPT token endpoint returned HTTP 400: ["),
        "{logged}"
    );
    assert!(!detail.contains(refresh), "{detail}");
    assert!(!detail.contains(&access), "{detail}");
    assert!(!refused.to_string().contains(refresh), "{refused}");
    assert_eq!(
        load_credentials(&path)
            .expect("stored credentials")
            .refresh
            .expose(),
        refresh,
        "a failed refresh must not rewrite the stored credential"
    );
}

#[tokio::test]
async fn a_rotated_credential_is_returned_when_the_write_back_fails() {
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let waiter = tokio::spawn({
        let credential = Arc::clone(&credential);
        async move { credential.current(&refresh_client()).await }
    });
    accepted.await.unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    release.send(()).unwrap();
    let rotated = waiter.await.unwrap().unwrap();
    assert_eq!(rotated.refresh, Some(RefreshOutcome::RotatedUnsaved));
    assert_eq!(rotated.access.expose(), &fake_access("acct-rotated"));
    let adopted = credential
        .force_refresh(&refresh_client(), &Redacted::new(fake_access("acct-old")))
        .await
        .unwrap();
    assert_eq!(adopted.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(adopted.access.expose(), rotated.access.expose());
    credential.drain().await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
}

#[tokio::test]
async fn an_unsaved_login_is_saved_on_the_next_use_once_the_folder_is_writable() {
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let holder = refresh_fixture(&path, &server);
    let client = refresh_client();
    for resolved in credential::tests::unsaved_until_the_folder_is_writable(
        &holder,
        &client,
        accepted,
        release,
        "chatgpt_credential_save_failed",
    )
    .await
    {
        assert_eq!(resolved.access.expose(), &fake_access("acct-rotated"));
    }

    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-rotated"
    );
    let restarted = Arc::new(
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local(&server.base_url())).unwrap(),
    );
    let resolved = restarted.current(&client).await.unwrap();
    assert_eq!(resolved.access.expose(), &fake_access("acct-rotated"));
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn an_unsaved_login_does_not_spend_a_turn_waiting_for_its_busy_file() {
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let holder = refresh_fixture(&path, &server);
    let client = refresh_client();
    credential::tests::rotate_into_a_read_only_folder(&holder, &client, accepted, release).await;
    credential::tests::set_mode(temp.path(), credential::tests::WRITABLE);

    for resolved in credential::tests::used_in_a_turn_while_busy(&holder, &client).await {
        assert_eq!(resolved.access.expose(), &fake_access("acct-rotated"));
    }
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-old"
    );
    holder.current(&client).await.unwrap();
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-rotated"
    );
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn a_first_rotation_that_cannot_be_saved_is_kept_and_spent_next() {
    let (first, accepted, release) = MockResponse::json(json!({
        "access_token": fake_access("acct-first"),
        "refresh_token": "refresh-first",
        "expires_in": 45,
    }))
    .held_before_headers();
    let server = MockServer::start(vec![first, rotation_response()]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0)).unwrap();
    let holder = Arc::new(
        CredentialFile::from_document_at_local_endpoints(
            &path,
            &fs::read(&path).unwrap(),
            &server.base_url(),
        )
        .unwrap(),
    );
    let client = refresh_client();
    credential::tests::rotate_into_a_read_only_folder(&holder, &client, accepted, release).await;
    credential::tests::set_mode(temp.path(), credential::tests::WRITABLE);

    let rotated = holder.current(&client).await.unwrap();
    assert_eq!(rotated.refresh, Some(RefreshOutcome::Rotated));
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].contains("refresh_token=refresh-first"));
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-rotated"
    );
}

#[tokio::test]
async fn a_malformed_token_response_keeps_the_refused_value_out_of_the_error() {
    let server = MockServer::start(vec![MockResponse::json(json!({
        "access_token": fake_access("acct-new"),
        "refresh_token": "refresh-new",
        "expires_in": "lunch",
    }))]);
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0))
        .expect("save credentials");
    let credential = Arc::new(
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local(&server.base_url()))
            .expect("the credential opens"),
    );

    let refused = credential
        .current(&refresh_client())
        .await
        .expect_err("a malformed token response is refused");

    assert!(matches!(refused, ChatGptError::Protocol(_)), "{refused:?}");
    let logged = dekopon_core::cause_chain(&refused);
    assert!(!logged.contains("lunch"), "{logged}");
    assert!(logged.contains("wrong type or shape at line"), "{logged}");
}

fn refresh_client_trusting(roots: &[Redacted<String>]) -> RefreshClient {
    RefreshClient::new(client_trusting(roots), Duration::from_secs(2))
}

fn refresh_client() -> RefreshClient {
    refresh_client_trusting(&[])
}

fn rotation_response() -> MockResponse {
    MockResponse::json(json!({
        "access_token": fake_access("acct-rotated"),
        "refresh_token": "refresh-rotated",
        "expires_in": 3600,
    }))
}

#[tokio::test]
async fn interrupted_drain_retries_the_same_memory_rotation_until_saved() {
    let server = MockServer::start(vec![rotation_response()]);
    credential::tests::interrupted_drain::<ChatGpt>(
        ChatGptEndpoints::local(&server.base_url()),
        &credential_fixture("initial", "fixture-refresh", 0),
        &refresh_client(),
    )
    .await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/token", server.base_url())]
    );
}

#[tokio::test]
async fn queued_memory_readers_share_a_short_lived_rotation() {
    let response = MockResponse::json(json!({
        "access_token": fake_access("rotated"),
        "refresh_token": "fixture-rotated",
        "expires_in": 45,
    }));
    let (response, accepted, release) = response.held_before_headers();
    let server = MockServer::start(vec![
        response,
        MockResponse::failure(400, json!({"error":"invalid_grant"})),
    ]);
    let (memory, mut pending) = credential::tests::held_persist::<ChatGpt>(
        ChatGptEndpoints::local(&server.base_url()),
        &credential_fixture("initial", "fixture-refresh", 0),
    );
    let client = refresh_client();
    let mut first = Box::pin(memory.current(&client));
    tokio::select! {
        result = &mut first => panic!("unexpected return: {result:?}"),
        ready = accepted => ready.unwrap(),
    }
    let mut second = Box::pin(memory.current(&client));
    assert!(futures_util::poll!(&mut second).is_pending());
    release.send(()).unwrap();
    let (_, saved) = tokio::select! {
        result = &mut first => panic!("returned before persistence: {result:?}"),
        write = pending.recv() => write.unwrap(),
    };
    saved.send(Ok(())).unwrap();
    let first = first.await.unwrap();
    let second = second.await.unwrap();
    assert_eq!(first.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(first.account_id, "rotated");
    assert_eq!(second.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(second.access, first.access);
    let endpoint = format!("{}/token", server.base_url());
    assert_eq!(server.request_uris(), std::slice::from_ref(&endpoint));
    assert!(pending.try_recv().is_err());

    assert!(matches!(
        memory.current(&client).await,
        Err(ChatGptError::TokenRefused { status: 400, code: Some(code), .. })
            if code == "invalid_grant"
    ));
    memory.drain().await;
    assert!(pending.try_recv().is_err());
    assert_eq!(server.request_uris(), [endpoint.as_str(); 2]);
    assert!(server.requests()[1].contains("refresh_token=fixture-rotated"));
}

fn refresh_fixture(path: &Path, server: &MockServer) -> Arc<CredentialFile> {
    save_credentials(path, &credential_fixture("acct-old", "refresh-old", 0)).unwrap();
    Arc::new(
        CredentialFile::with_endpoints(
            path,
            ChatGptEndpoints::local(&format!("{}/prefix", server.base_url())),
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn an_error_answer_without_an_oauth_code_shows_none_of_its_body() {
    let issued = fake_access("acct-issued");
    let server = MockServer::start(vec![MockResponse::failure(
        502,
        json!({"access_token": issued, "refresh_token": "refresh-issued", "expires_in": 3600}),
    )]);
    let temp = TempDir::new().expect("temporary directory");
    let credential = refresh_fixture(&temp.path().join("auth.json"), &server);

    let refused = credential.current(&refresh_client()).await.unwrap_err();

    let ChatGptError::TokenRefused {
        status: 502,
        code: None,
        detail,
        ..
    } = &refused
    else {
        panic!("{refused:?}");
    };
    assert_eq!(detail.as_str(), crate::http::UNRECOGNIZED_ERROR);
    let shown = format!(
        "{refused} {refused:?} {}",
        dekopon_core::error_chain(&refused)
    );
    assert!(!shown.contains(&issued), "{shown}");
    assert!(!shown.contains("refresh-issued"), "{shown}");
}

#[tokio::test]
async fn dropping_the_waiter_preserves_a_spent_rotation_for_another_holder() {
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let first = refresh_fixture(&path, &server);
    let second = Arc::new(
        CredentialFile::with_endpoints(
            &path,
            ChatGptEndpoints::local(&format!("{}/prefix", server.base_url())),
        )
        .unwrap(),
    );
    let waiter = tokio::spawn({
        let first = Arc::clone(&first);
        async move { first.current(&refresh_client()).await }
    });
    accepted.await.unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    first.drain().await;
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-rotated"
    );
    let adopted = second.current(&refresh_client()).await.unwrap();
    assert_eq!(adopted.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(adopted.access.expose(), &fake_access("acct-rotated"));
    second.drain().await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
}

#[tokio::test]
async fn refresh_generations_replace_and_remove_roots_while_in_flight_trust_is_preserved() {
    let (root_a, server_a) = generated_refresh_issuer();
    let (root_b, server_b) = generated_refresh_issuer();
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start_tls(vec![
        (response, server_a),
        (
            MockResponse::json(
                json!({"access_token": fake_access("acct-replaced"), "refresh_token": "refresh-replaced", "expires_in": 3600}),
            ),
            Arc::clone(&server_b),
        ),
        (rotation_response(), Arc::clone(&server_b)),
        (rotation_response(), server_b),
    ]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let original = refresh_client_trusting(&[root_a]);
    let waiter = tokio::spawn({
        let credential = Arc::clone(&credential);
        let original = original.clone();
        async move { credential.current(&original).await }
    });
    accepted.await.unwrap();
    let replacement = refresh_client_trusting(&[root_b]);
    let removed = refresh_client();
    release.send(()).unwrap();
    let first = waiter.await.unwrap().unwrap();
    assert_eq!(first.refresh, Some(RefreshOutcome::Rotated));
    let second = credential
        .force_refresh(&replacement, &first.access)
        .await
        .unwrap();
    assert_eq!(second.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(second.access.expose(), &fake_access("acct-replaced"));
    assert!(matches!(
        credential.force_refresh(&removed, &second.access).await,
        Err(ChatGptError::Request(_))
    ));
    assert!(matches!(
        credential.force_refresh(&original, &second.access).await,
        Err(ChatGptError::Request(_))
    ));
    credential.drain().await;
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-replaced"
    );
    assert_eq!(
        server.request_uris(),
        vec![format!("{}/prefix/token", server.base_url()); 2]
    );
    assert_eq!(server.connections(), 4);
}

#[tokio::test]
async fn concurrent_callers_spend_one_refresh_token() {
    let (response, accepted, release) = rotation_response().held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let credential = refresh_fixture(&temp.path().join("auth.json"), &server);
    let first = tokio::spawn({
        let credential = Arc::clone(&credential);
        async move { credential.current(&refresh_client()).await }
    });
    accepted.await.unwrap();
    let client = refresh_client();
    let mut second = Box::pin(credential.current(&client));
    assert!(futures_util::poll!(&mut second).is_pending());
    release.send(()).unwrap();
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap();
    assert_eq!(first.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(second.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(first.access.expose(), second.access.expose());
    credential.drain().await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
}

fn hold_credential(path: &Path) -> dekopon_concurrency::FileLockGuard {
    dekopon_concurrency::FileLock::new("test.holder", Duration::ZERO, None)
        .try_acquire(open_lock_file(path).unwrap().0, None)
        .unwrap()
}

#[tokio::test]
async fn a_busy_publish_preserves_the_old_login_and_reports_the_refusal() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-old", "refresh-old", 0)).unwrap();
    let holder = hold_credential(&path);
    let publish = dekopon_concurrency::offload({
        let path = path.clone();
        move || {
            credential::publish::<ChatGpt>(&path, &credential_fixture("acct-new", "refresh-new", 0))
        }
    });
    let result = tokio::time::timeout(
        super::LOGIN_REQUEST_TIMEOUT + Duration::from_secs(10),
        publish,
    )
    .await
    .expect("publish must give up while the sibling is held")
    .unwrap();
    assert!(
        matches!(result, Err(ChatGptError::LockAuth { path: sibling, source })
        if sibling == credential_lock_path(&path).unwrap()
            && source.kind() == io::ErrorKind::TimedOut
            && source.get_ref().and_then(|error| error.downcast_ref::<dekopon_concurrency::Refused>())
                .is_some_and(|refused| refused.name == "credential.publish" && refused.waited >= super::LOGIN_REQUEST_TIMEOUT))
    );
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-old"
    );
    drop(holder);
    credential::publish::<ChatGpt>(&path, &credential_fixture("acct-new", "refresh-new", 0))
        .unwrap();
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-new"
    );
}

#[tokio::test(start_paused = true)]
async fn a_busy_refresh_returns_the_client_timeout_without_sending_a_request() {
    let server = MockServer::start(Vec::new());
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let _holder = hold_credential(&path);
    let client = refresh_client();
    let started = tokio::time::Instant::now();
    let result = credential.current(&client).await;
    assert!(matches!(result, Err(ChatGptError::RefreshTask(source))
        if source.kind() == io::ErrorKind::TimedOut && source.get_ref()
            .is_some_and(|error| error.is::<dekopon_concurrency::Refused>())));
    assert_eq!(started.elapsed(), client.timeout);
    assert!(credential.tasks.lock().is_empty());
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn draining_stops_a_refresh_waiting_for_the_file_without_spending_the_token() {
    let server = MockServer::start(Vec::new());
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let _holder = hold_credential(&path);
    let client = refresh_client();
    let mut waiter = Box::pin(credential.current(&client));
    assert!(futures_util::poll!(&mut waiter).is_pending());
    credential.drain().await;
    assert!(matches!(
        futures_util::poll!(&mut waiter),
        std::task::Poll::Ready(Err(ChatGptError::RefreshTask(source)))
            if source.kind() == io::ErrorKind::Other
    ));
    assert!(credential.tasks.lock().is_empty());
    assert!(server.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_refresh_waiting_for_the_file_never_waits_on_itself_and_ends_at_shutdown() {
    use tracing_subscriber::prelude::*;

    drop(dekopon_concurrency::report());
    let capture = dekopon_test_support::CaptureLayer::new();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let server = MockServer::start(Vec::new());
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let _holder = hold_credential(&path);
    let client = refresh_client();
    let mut waiter = Box::pin(credential.current(&client));
    assert!(
        tokio::time::timeout(client.timeout / 2, &mut waiter)
            .await
            .is_err()
    );
    credential.drain().await;
    let Err(ChatGptError::RefreshTask(source)) = waiter.await else {
        panic!("closing the semaphore ends the refresh");
    };
    assert_eq!(source.to_string(), "credential refresh owner shut down");
    let records = capture.records();
    let waits = |name| {
        records
            .iter()
            .filter(|record| record.field("sync.name") == Some(name))
            .count()
    };
    assert!(waits("credential.file") > 0);
    assert_eq!(waits("credential.refresh"), 0);
}

#[tokio::test]
async fn cancelling_lock_acquisition_leaves_no_refresh_task_or_request() {
    let server = MockServer::start(vec![rotation_response()]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let lock = hold_credential(&path);
    let client = refresh_client();
    let mut waiter = Box::pin(credential.current(&client));
    assert!(futures_util::poll!(&mut waiter).is_pending());
    drop(waiter);
    assert!(credential.tasks.lock().is_empty());
    assert!(server.request_uris().is_empty());
    drop(lock);
    let rotated = credential.current(&refresh_client()).await.unwrap();
    assert_eq!(rotated.refresh, Some(RefreshOutcome::Rotated));
    credential.drain().await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
}

#[tokio::test]
async fn a_cancelled_waiter_does_not_remove_the_response_body_deadline() {
    let (response, accepted, release) = rotation_response().stalled_after(1);
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let credential = refresh_fixture(&path, &server);
    let waiter = tokio::spawn({
        let credential = Arc::clone(&credential);
        async move { credential.current(&refresh_client()).await }
    });
    accepted.await.unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    credential.drain().await;
    release.send(()).unwrap();
    assert!(credential.tasks.lock().is_empty());
    assert_eq!(
        load_credentials(&path).unwrap().refresh.expose(),
        "refresh-old"
    );
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
}

#[test]
fn a_credential_file_reports_its_own_expiry_without_a_network_call() {
    let temp = TempDir::new().expect("temporary directory");
    let path = temp.path().join("auth.json");
    save_credentials(&path, &credential_fixture("acct-test", "refresh-secret", 0))
        .expect("save credentials");
    let credential =
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local("http://127.0.0.1:9"))
            .expect("the credential opens");

    let status = credential.status().expect("status reads the snapshot");

    assert_eq!(status.path, path);
    assert!(status.signed_in);
    assert!(status.expired);
    assert_eq!(status.expires_at, Some(0));
    assert_eq!(credential.path(), path);
}

#[test]
fn a_missing_credential_file_refuses_to_open() {
    let temp = TempDir::new().expect("temporary directory");
    let refused = CredentialFile::open(&temp.path().join("absent.json"))
        .expect_err("an absent credential cannot be opened");

    assert!(matches!(refused, ChatGptError::NotLoggedIn { .. }));
}

#[tokio::test]
async fn refresh_respects_a_completed_logout() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let server = MockServer::start(vec![rotation_response()]);
    let holder = refresh_fixture(&path, &server);
    logout(Some(&path)).unwrap();

    let result = holder.current(&refresh_client()).await;
    assert_eq!(server.connections(), 0);
    assert!(!path.exists());
    assert!(matches!(result, Err(ChatGptError::NotLoggedIn { .. })));
    assert!(!holder.status().unwrap().signed_in);
    assert!(matches!(
        holder.unrefreshed(),
        Err(ChatGptError::NotLoggedIn { .. })
    ));
}

#[tokio::test]
async fn refresh_respects_a_shorter_lived_login() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let server = MockServer::start(vec![rotation_response()]);
    let now = credential::unix_time().unwrap();
    let publish = |refresh, remaining| {
        credential::publish::<ChatGpt>(
            &path,
            &credential_fixture("acct-test", refresh, now + remaining),
        )
        .unwrap();
    };
    publish("original", 45);
    let holder = Arc::new(
        CredentialFile::with_endpoints(&path, ChatGptEndpoints::local(&server.base_url())).unwrap(),
    );
    publish("replacement", 40);

    let resolved = holder.current(&refresh_client()).await.unwrap();
    assert_eq!(
        server.request_uris(),
        [format!("{}/token", server.base_url())]
    );
    let requests = server.requests();
    let body = requests[0].split_once("\r\n\r\n").unwrap().1;
    assert!(
        body.split('&')
            .any(|field| field == "refresh_token=replacement")
    );
    assert_eq!(resolved.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(resolved.access.expose(), &fake_access("acct-rotated"));
    let saved = load_credentials(&path).unwrap();
    assert_eq!(saved.access, resolved.access);
    assert_eq!(saved.refresh.expose(), "refresh-rotated");
}

#[tokio::test]
async fn a_document_seeds_an_empty_store_once_then_respects_logout() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("auth.json");
    let server = MockServer::start(vec![rotation_response(), rotation_response()]);
    let bytes = serde_json::to_vec(&credential_fixture("acct-old", "from-document", 0)).unwrap();
    let holder = Arc::new(
        CredentialFile::from_document_at_local_endpoints(&path, &bytes, &server.base_url())
            .unwrap(),
    );
    let client = refresh_client();
    let resolved = holder.current(&client).await.unwrap();
    assert_eq!(resolved.refresh, Some(RefreshOutcome::Rotated));
    assert!(server.requests()[0].contains("refresh_token=from-document"));
    assert_eq!(load_credentials(&path).unwrap().access, resolved.access);

    logout(Some(&path)).unwrap();
    assert!(matches!(
        holder.force_refresh(&client, &resolved.access).await,
        Err(ChatGptError::NotLoggedIn { .. })
    ));
    assert_eq!(server.connections(), 1);
    assert!(!path.exists());
}

#[tokio::test]
async fn document_login_refusals_hide_echoed_codes_and_verifiers() {
    let start = || {
        MockResponse::json(json!({
            "device_auth_id": "fixture-device", "user_code": "fixture-user", "interval": 0,
        }))
    };
    let server = MockServer::start(vec![
        start(),
        MockResponse::failure(400, json!({"error":"fixture-user fixture-device"})),
        start(),
        MockResponse::json(json!({
            "authorization_code":"fixture-authorization", "code_verifier":"fixture-verifier"
        })),
        MockResponse::failure(
            400,
            json!({
                "error":"invalid_grant", "error_description":"fixture-authorization fixture-verifier"
            }),
        ),
    ]);
    let client = client_trusting(&[]);
    let refused = || {
        super::login_document_with_endpoints(&client, ChatGptEndpoints::local(&server.base_url()))
    };
    let poll = refused().await.unwrap_err();
    assert!(matches!(poll, ChatGptError::Login(_)));
    let exchange = refused().await.unwrap_err();
    assert!(matches!(
        exchange,
        ChatGptError::TokenRefused { status: 400, .. }
    ));
    for error in [poll, exchange] {
        let shown = format!("{error:?} {error} {}", dekopon_core::error_chain(&error));
        assert!(!shown.contains("fixture-"));
    }
}
