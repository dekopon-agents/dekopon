use std::{
    collections::BTreeMap, fs, io, os::unix::fs::PermissionsExt as _, path::Path, sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::Redacted;
use parking_lot::Mutex;
use reqwest::Url;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tracing::instrument::WithSubscriber as _;

use super::{
    Claude, ClaudeCredentials, ClaudeEndpoints, ClaudeError, ClaudeLogin, CredentialFile,
    RefreshClient, RefreshOutcome, export_credentials, login, login_with_endpoints, logout,
};
use crate::{
    credential,
    mock::{MockResponse, MockServer, client_trusting},
};

const CODE: &str = "code-sentinel-41aa";
const ACCESS: &str = "access-sentinel-9b02";
const REFRESH: &str = "refresh-sentinel-77fe";
const NEW_ACCESS: &str = "access-sentinel-new-c3d4";
const NEW_REFRESH: &str = "refresh-sentinel-new-e5f6";

fn stored(expires_in: u64) -> ClaudeCredentials {
    ClaudeCredentials {
        version: 1,
        access: Redacted::new(ACCESS.to_owned()),
        refresh: Redacted::new(REFRESH.to_owned()),
        expires_at: credential::unix_time().unwrap() + expires_in,
        scopes: vec!["user:profile".to_owned()],
    }
}

fn load(path: &Path) -> ClaudeCredentials {
    credential::load::<Claude>(path).unwrap()
}

fn opened(path: &Path, server: &MockServer, expires_in: u64) -> Arc<CredentialFile> {
    credential::save::<Claude>(path, &stored(expires_in)).unwrap();
    Arc::new(
        CredentialFile::with_endpoints(path, ClaudeEndpoints::local(&server.base_url())).unwrap(),
    )
}

fn refresh_client() -> RefreshClient {
    RefreshClient::new(client_trusting(&[]), Duration::from_secs(2))
}

fn answer() -> Value {
    json!({
        "token_type": "Bearer",
        "access_token": NEW_ACCESS,
        "refresh_token": NEW_REFRESH,
        "expires_in": 28_800,
        "scope": "user:profile",
    })
}

fn without(mut answer: Value, field: &str) -> MockResponse {
    answer.as_object_mut().unwrap().remove(field).unwrap();
    MockResponse::json(answer)
}

fn parameters(login: &ClaudeLogin) -> BTreeMap<String, String> {
    Url::parse(login.authorize_url())
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

fn pasted(login: &ClaudeLogin) -> Redacted<String> {
    Redacted::new(format!(" {CODE}#{}\n", parameters(login)["state"]))
}

fn local_login(server: &MockServer) -> ClaudeLogin {
    login_with_endpoints(
        &["user:profile"],
        ClaudeEndpoints::local(&server.base_url()),
    )
    .unwrap()
}

fn request_body(request: &str) -> Value {
    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[test]
fn the_authorize_address_asks_claude_for_exactly_the_callers_scopes_under_s256() {
    let login = login(&["user:profile", "user:inference"]).unwrap();

    let address = login.authorize_url();
    assert!(
        address.starts_with("https://claude.com/cai/oauth/authorize?code=true&client_id="),
        "{address}"
    );
    assert!(address.contains("&scope=user%3Aprofile+user%3Ainference&"));
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(login.verifier.expose()));
    let expected = [
        ("client_id", "9d1c250a-e61b-44d9-88ed-5944d1962f5e"),
        ("code", "true"),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
        (
            "redirect_uri",
            "https://platform.claude.com/oauth/code/callback",
        ),
        ("response_type", "code"),
        ("scope", "user:profile user:inference"),
        ("state", login.state.expose().as_str()),
    ]
    .map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(parameters(&login), BTreeMap::from(expected));
    assert_eq!(Url::parse(address).unwrap().query_pairs().count(), 8);
}

#[test]
fn every_login_draws_its_own_verifier_and_state() {
    let [first, second] = [(), ()].map(|()| login(&["user:profile"]).unwrap());

    assert_eq!(first.verifier.expose().len(), 43);
    assert_ne!(first.verifier.expose(), second.verifier.expose());
    assert_ne!(first.state.expose(), second.state.expose());
    assert_ne!(first.verifier.expose(), first.state.expose());
}

#[tokio::test]
async fn a_paste_from_another_login_or_cut_short_is_refused_before_any_request() {
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let login = local_login(&server);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let state = parameters(&login)["state"].clone();
    let finish = async |text: String| {
        login
            .finish(&client_trusting(&[]), &Redacted::new(text), &path)
            .await
            .unwrap_err()
    };

    for text in [format!("{CODE}#{state}x"), format!("{CODE}#other")] {
        assert!(matches!(finish(text).await, ClaudeError::StateMismatch));
    }
    for text in [CODE.to_owned(), format!("{CODE}#"), format!("#{state}")] {
        assert!(matches!(finish(text).await, ClaudeError::IncompleteCode));
    }
    assert_eq!(server.connections(), 0);
    assert!(!path.exists());

    login
        .finish(&client_trusting(&[]), &pasted(&login), &path)
        .await
        .expect("a second paste of the right code still completes the login");
}

#[tokio::test]
async fn a_pasted_code_is_exchanged_for_a_private_credential_with_the_granted_scopes() {
    let mut granted = answer();
    granted["scope"] = json!("user:profile user:inference");
    let server = MockServer::start(vec![MockResponse::json(granted)]);
    let login = login_with_endpoints(
        &["user:profile"],
        ClaudeEndpoints::local(&format!("{}/prefix/", server.base_url())),
    )
    .unwrap();
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("accounts/claude.json");

    let resolved = login
        .finish(&client_trusting(&[]), &pasted(&login), &path)
        .await
        .unwrap();

    assert_eq!(resolved.access.expose(), NEW_ACCESS);
    assert_eq!(resolved.scopes, ["user:profile", "user:inference"]);
    assert_eq!(resolved.refresh, None);
    assert_eq!(
        server.request_uris(),
        [format!("{}/prefix/token", server.base_url())]
    );
    let request = server.requests().remove(0);
    assert!(request.contains("content-type: application/json\r\n"));
    assert_eq!(
        request_body(&request),
        json!({
            "grant_type": "authorization_code",
            "code": CODE,
            "redirect_uri": "https://platform.claude.com/oauth/code/callback",
            "client_id": "9d1c250a-e61b-44d9-88ed-5944d1962f5e",
            "code_verifier": login.verifier.expose(),
            "state": login.state.expose(),
        })
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let saved = load(&path);
    assert_eq!(saved.access.expose(), NEW_ACCESS);
    assert_eq!(saved.refresh.expose(), NEW_REFRESH);
    assert_eq!(saved.scopes, resolved.scopes);
}

#[tokio::test]
async fn an_answer_without_scopes_or_a_refresh_token_fails_the_login_and_writes_nothing() {
    let mut blank = answer();
    blank["scope"] = json!(" ");
    let server = MockServer::start(vec![
        without(answer(), "scope"),
        MockResponse::json(blank),
        without(answer(), "refresh_token"),
    ]);
    let login = local_login(&server);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let finish = async || {
        login
            .finish(&client_trusting(&[]), &pasted(&login), &path)
            .await
            .unwrap_err()
    };

    assert!(matches!(finish().await, ClaudeError::NoGrantedScopes));
    assert!(matches!(finish().await, ClaudeError::NoGrantedScopes));
    assert!(matches!(finish().await, ClaudeError::Protocol(_)));
    assert!(!path.exists());
}

#[tokio::test]
async fn a_credential_is_refreshed_and_rewritten_inside_five_minutes_of_expiry() {
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let temp = TempDir::new().unwrap();
    let fresh = opened(&temp.path().join("fresh.json"), &server, 360);
    let path = temp.path().join("claude.json");
    let due = opened(&path, &server, 240);

    let untouched = fresh.current(&refresh_client()).await.unwrap();
    assert_eq!(untouched.refresh, None);
    assert_eq!(untouched.access.expose(), ACCESS);
    assert_eq!(server.connections(), 0);

    let rotated = due.current(&refresh_client()).await.unwrap();
    assert_eq!(rotated.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(rotated.access.expose(), NEW_ACCESS);
    assert_eq!(rotated.scopes, ["user:profile"]);
    let saved = load(&path);
    assert_eq!(saved.access.expose(), NEW_ACCESS);
    assert_eq!(saved.refresh.expose(), NEW_REFRESH);
    assert_eq!(
        request_body(&server.requests()[0]),
        json!({
            "grant_type": "refresh_token",
            "refresh_token": REFRESH,
            "client_id": "9d1c250a-e61b-44d9-88ed-5944d1962f5e",
        })
    );
    assert!(!due.status().unwrap().expired);
}

#[tokio::test]
async fn two_holders_of_one_path_refreshing_at_once_send_one_refresh() {
    let (response, accepted, release) = MockResponse::json(answer()).held_before_headers();
    let server = MockServer::start(vec![response]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let first = opened(&path, &server, 0);
    let second = opened(&path, &server, 0);
    let first = tokio::spawn(async move { first.current(&refresh_client()).await });
    accepted.await.unwrap();
    let client = refresh_client();
    let mut second = Box::pin(second.current(&client));
    assert!(futures_util::poll!(&mut second).is_pending());
    release.send(()).unwrap();

    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap();

    assert_eq!(first.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(second.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(second.access.expose(), NEW_ACCESS);
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn a_refresh_answer_keeps_what_it_omits() {
    let mut sparse = answer();
    sparse.as_object_mut().unwrap().remove("scope");
    let server = MockServer::start(vec![without(sparse, "refresh_token")]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");

    let rotated = opened(&path, &server, 0)
        .current(&refresh_client())
        .await
        .unwrap();

    assert_eq!(rotated.scopes, ["user:profile"]);
    let saved = load(&path);
    assert_eq!(saved.access.expose(), NEW_ACCESS);
    assert_eq!(saved.refresh.expose(), REFRESH);
    assert_eq!(saved.scopes, ["user:profile"]);
}

#[tokio::test]
async fn a_revoked_grant_is_its_own_refusal_after_one_request() {
    let server = MockServer::start(vec![
        MockResponse::failure(400, json!({"error": "invalid_grant"})),
        MockResponse::failure(401, json!({"error": "invalid_client"})),
    ]);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let credential = opened(&path, &server, 0);

    let refused = credential.current(&refresh_client()).await.unwrap_err();

    assert!(
        matches!(&refused, ClaudeError::InvalidGrant { status: 400, .. }),
        "{refused:?}"
    );
    assert_eq!(server.connections(), 1);
    assert_eq!(load(&path).refresh.expose(), REFRESH);

    let refused = credential.current(&refresh_client()).await.unwrap_err();
    assert!(
        matches!(&refused, ClaudeError::TokenRefused { status: 401, code: Some(code), .. } if code == "invalid_client"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_refusal_carries_either_form_of_retry_after() {
    let later = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(600));
    let server = MockServer::start(vec![
        MockResponse::failure(429, json!({})).header("retry-after", "60"),
        MockResponse::failure(429, json!({})).header("retry-after", &later),
    ]);
    let temp = TempDir::new().unwrap();
    let credential = opened(&temp.path().join("claude.json"), &server, 0);
    let mut waits = Vec::new();
    for _ in 0..2 {
        let refused = credential.current(&refresh_client()).await.unwrap_err();
        let ClaudeError::TokenRefused {
            retry_after: Some(wait),
            ..
        } = refused
        else {
            panic!("{refused:?}");
        };
        waits.push(wait.as_secs());
    }

    assert_eq!(waits[0], 60);
    assert!((500..=600).contains(&waits[1]), "{waits:?}");
}

#[test]
fn an_exported_document_reopens_as_the_same_credential() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    credential::save::<Claude>(&path, &stored(3_600)).unwrap();

    let export = export_credentials(&path).unwrap();
    let seeded = CredentialFile::from_document(
        &temp.path().join("elsewhere.json"),
        export.expose_document().as_bytes(),
    )
    .unwrap();

    assert_eq!(export.path(), path);
    assert_eq!(
        serde_json::to_value(seeded.snapshot()).unwrap(),
        serde_json::to_value(load(&path)).unwrap()
    );
    assert!(seeded.status().unwrap().signed_in);
}

#[test]
fn a_document_without_scopes_is_refused_and_a_logged_out_path_is_not_signed_in() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let mut document = serde_json::to_value(stored(3_600)).unwrap();
    document["scopes"] = json!([]);
    assert!(matches!(
        CredentialFile::from_document(&path, document.to_string().as_bytes()),
        Err(ClaudeError::Configuration(_))
    ));

    credential::save::<Claude>(&path, &stored(3_600)).unwrap();
    logout(&path).unwrap();
    logout(&path).expect("a second logout finds nothing to remove");
    assert!(matches!(
        CredentialFile::open(&path),
        Err(ClaudeError::NotLoggedIn { .. })
    ));
}

#[tokio::test]
async fn an_error_answer_without_an_oauth_code_shows_none_of_its_body() {
    let server = MockServer::start(vec![
        MockResponse::failure(502, answer()),
        MockResponse::failure(502, answer()),
    ]);
    let login = local_login(&server);
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");

    let refusals = [
        login
            .finish(&client_trusting(&[]), &pasted(&login), &path)
            .await
            .unwrap_err(),
        opened(&temp.path().join("due.json"), &server, 0)
            .current(&refresh_client())
            .await
            .unwrap_err(),
    ];

    for refused in refusals {
        let ClaudeError::TokenRefused {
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
        for secret in [NEW_ACCESS, NEW_REFRESH] {
            assert!(!shown.contains(secret), "{secret} in {shown}");
        }
    }
    assert!(!path.exists());
}

const LOGIN_ACCESS: &str = "access-sentinel-login-0a1b";

async fn refresh_held(
    path: &Path,
) -> (
    MockServer,
    tokio::task::JoinHandle<Result<super::ResolvedCredential, ClaudeError>>,
    std::sync::mpsc::Sender<()>,
) {
    let (rotation, accepted, release) = MockResponse::json(answer()).held_before_headers();
    let server = MockServer::start(vec![rotation]);
    let credential = opened(path, &server, 0);
    let refresh = tokio::spawn(async move { credential.current(&refresh_client()).await });
    accepted.await.unwrap();
    (server, refresh, release)
}

async fn still_waiting<T>(task: &mut tokio::task::JoinHandle<T>) -> bool {
    tokio::time::timeout(Duration::from_millis(200), task)
        .await
        .is_err()
}

#[tokio::test]
async fn a_login_waits_for_a_refresh_in_flight_and_its_grant_is_the_one_kept() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (_refresh_server, refresh, release) = refresh_held(&path).await;
    let mut granted = answer();
    granted["access_token"] = json!(LOGIN_ACCESS);
    let login_server = MockServer::start(vec![MockResponse::json(granted)]);
    let pending = local_login(&login_server);
    let code = pasted(&pending);
    let mut login = tokio::spawn({
        let path = path.clone();
        async move {
            pending
                .finish(&client_trusting(&[]), &code, &path)
                .await
                .map(|resolved| resolved.access)
        }
    });

    assert!(still_waiting(&mut login).await, "published under a refresh");
    release.send(()).unwrap();

    let refreshed = refresh.await.unwrap().unwrap();
    assert_eq!(refreshed.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(login.await.unwrap().unwrap().expose(), LOGIN_ACCESS);
    assert_eq!(load(&path).access.expose(), LOGIN_ACCESS);
}

#[tokio::test]
async fn a_logout_waits_for_a_refresh_in_flight_and_the_credential_stays_gone() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (_server, refresh, release) = refresh_held(&path).await;
    let mut removal = tokio::task::spawn_blocking({
        let path = path.clone();
        move || logout(&path)
    });

    assert!(still_waiting(&mut removal).await, "removed under a refresh");
    release.send(()).unwrap();

    refresh.await.unwrap().unwrap();
    removal.await.unwrap().unwrap();
    assert!(!path.exists());
    logout(&temp.path().join("never/seeded.json")).expect("nothing to remove is no failure");
}

#[test]
fn saving_and_logging_out_leave_other_files_named_like_old_temporaries() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let neighbour = temp.path().join("claude.tmp-42");
    let abandoned = temp.path().join("claude.json.tmp-private-abc123");
    for (file, text) in [(&neighbour, "untouched"), (&abandoned, "abandoned")] {
        fs::write(file, text).unwrap();
    }

    credential::save::<Claude>(&path, &stored(3_600)).unwrap();
    assert!(!abandoned.exists(), "a Claude temporary survived a save");
    fs::write(&abandoned, "abandoned").unwrap();
    logout(&path).unwrap();
    logout(&path).unwrap();

    assert!(!abandoned.exists(), "a Claude temporary survived a logout");
    assert_eq!(fs::read_to_string(&neighbour).unwrap(), "untouched");
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn no_debug_rendering_error_or_log_line_shows_a_token_code_or_verifier() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::FULL)
        .with_writer(move || writer.clone())
        .finish();
    let (shown, verifier) = async {
        let mut shown = Vec::new();
        let mut show = |error: &ClaudeError| {
            shown.push(format!(
                "{error} {error:?} {}",
                dekopon_core::error_chain(error)
            ));
        };
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("claude.json");

        // The service echoes what it was sent.
        let pending = login(&["user:profile"]).unwrap();
        let verifier = pending.verifier.clone();
        let refused = |text: String| {
            MockResponse::failure(
                400,
                json!({"error": "invalid_grant", "error_description": text}),
            )
        };
        let (rotation, accepted, release) = MockResponse::json(answer()).held_before_headers();
        let server = MockServer::start(vec![
            refused(format!("{CODE} {}", verifier.expose())),
            refused(format!("{REFRESH} {ACCESS}")),
            MockResponse::json(json!({"access_token": NEW_ACCESS, "expires_in": NEW_REFRESH})),
            rotation,
        ]);
        let pending = ClaudeLogin {
            endpoints: ClaudeEndpoints::local(&server.base_url()),
            ..pending
        };
        let client = client_trusting(&[]);
        let foreign = Redacted::new(format!("{CODE}#other"));
        show(&pending.finish(&client, &foreign, &path).await.unwrap_err());
        let code = pasted(&pending);
        show(&pending.finish(&client, &code, &path).await.unwrap_err());

        let credential = opened(&path, &server, 0);
        for _ in 0..2 {
            show(&credential.current(&refresh_client()).await.unwrap_err());
        }
        let client = refresh_client();
        let (unsaved, ()) = tokio::join!(credential.current(&client), async {
            accepted.await.unwrap();
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
            release.send(()).unwrap();
        });
        let unsaved = unsaved.unwrap();
        assert_eq!(unsaved.refresh, Some(RefreshOutcome::RotatedUnsaved));
        assert_eq!(unsaved.access.expose(), NEW_ACCESS);
        credential.drain().await;
        shown.push(format!("{pending:?} {credential:?} {unsaved:?}"));
        (shown.join("\n"), verifier)
    }
    .with_subscriber(subscriber)
    .await;

    let log = String::from_utf8(log.0.lock().clone()).unwrap();
    assert!(log.contains("claude.refresh"), "{log}");
    assert!(log.contains("claude_credential_save_failed"), "{log}");
    assert!(shown.contains("[REDACTED]"), "{shown}");
    for secret in [
        CODE,
        ACCESS,
        REFRESH,
        NEW_ACCESS,
        NEW_REFRESH,
        verifier.expose(),
    ] {
        assert!(!shown.contains(secret), "{secret} in {shown}");
        assert!(!log.contains(secret), "{secret} in {log}");
    }
}

#[tokio::test]
async fn refresh_respects_a_completed_logout() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let holder = opened(&path, &server, 240);
    logout(&path).unwrap();

    let result = holder.current(&refresh_client()).await;
    assert_eq!(server.connections(), 0);
    assert!(!path.exists());
    assert!(matches!(result, Err(ClaudeError::NotLoggedIn { .. })));
    assert!(!holder.status().unwrap().signed_in);
}

#[tokio::test]
async fn refresh_respects_a_shorter_lived_login() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let holder = opened(&path, &server, 240);
    let mut replacement = load(&path);
    replacement.expires_at -= 5;
    replacement.access = Redacted::new(LOGIN_ACCESS.to_owned());
    replacement.refresh = Redacted::new("replacement".to_owned());
    credential::publish::<Claude>(&path, &replacement).unwrap();

    let resolved = holder.current(&refresh_client()).await.unwrap();
    assert_eq!(
        server.request_uris(),
        [format!("{}/token", server.base_url())]
    );
    assert_eq!(
        request_body(&server.requests()[0])["refresh_token"],
        "replacement"
    );
    assert_eq!(resolved.refresh, Some(RefreshOutcome::Rotated));
    assert_eq!(resolved.access.expose(), NEW_ACCESS);
    let saved = load(&path);
    assert_eq!(saved.access, resolved.access);
    assert_eq!(saved.refresh.expose(), NEW_REFRESH);
}

async fn failed_save(path: &Path) -> (Arc<CredentialFile>, MockServer) {
    let (response, accepted, release) = MockResponse::json(answer()).held_before_headers();
    let server = MockServer::start(vec![response, MockResponse::json(answer())]);
    let holder = opened(path, &server, 240);
    let spent = load(path);
    let refresh = tokio::spawn({
        let holder = Arc::clone(&holder);
        async move { holder.current(&refresh_client()).await }
    });
    accepted.await.unwrap();
    fs::remove_file(path).unwrap();
    fs::create_dir(path).unwrap();
    release.send(()).unwrap();
    let unsaved = refresh.await.unwrap().unwrap();
    assert_eq!(unsaved.refresh, Some(RefreshOutcome::RotatedUnsaved));
    fs::remove_dir(path).unwrap();
    credential::publish::<Claude>(path, &spent).unwrap();
    (holder, server)
}

#[tokio::test]
async fn a_rotation_found_in_the_store_after_a_failed_save_is_a_new_login() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (holder, server) = failed_save(&path).await;
    let rotation = holder.snapshot().unwrap();
    credential::publish::<Claude>(&path, &rotation).unwrap();

    let resolved = holder
        .force_refresh(&refresh_client(), &rotation.access)
        .await
        .unwrap();
    assert_eq!(resolved.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(resolved.access, rotation.access);
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn a_failed_save_keeps_the_unsaved_rotation_until_the_store_changes() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (holder, server) = failed_save(&path).await;
    let unsaved = holder.snapshot().unwrap();

    let saved = holder
        .force_refresh(&refresh_client(), &unsaved.access)
        .await
        .unwrap();
    assert_eq!(saved.refresh, Some(RefreshOutcome::Rotated));
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(request_body(&requests[1])["refresh_token"], NEW_REFRESH);
    assert_eq!(load(&path).access, saved.access);

    let mut replacement = load(&path);
    replacement.refresh = Redacted::new("another-grant".to_owned());
    credential::publish::<Claude>(&path, &replacement).unwrap();
    let fresh = holder
        .force_refresh(&refresh_client(), &saved.access)
        .await
        .unwrap();
    assert_eq!(fresh.refresh, Some(RefreshOutcome::Adopted));
    assert_eq!(server.connections(), 2);
    assert_eq!(load(&path).refresh, replacement.refresh);
}

#[tokio::test]
async fn an_unsaved_login_is_saved_on_the_next_use_once_the_folder_is_writable() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (response, accepted, release) = MockResponse::json(answer()).held_before_headers();
    let server = MockServer::start(vec![response]);
    let holder = opened(&path, &server, 0);
    let client = refresh_client();
    for resolved in credential::tests::unsaved_until_the_folder_is_writable(
        &holder,
        &client,
        accepted,
        release,
        "claude_credential_save_failed",
    )
    .await
    {
        assert_eq!(resolved.access.expose(), NEW_ACCESS);
    }

    assert_eq!(load(&path).refresh.expose(), NEW_REFRESH);
    assert_eq!(holder.current(&client).await.unwrap().refresh, None);
    let restarted = Arc::new(
        CredentialFile::with_endpoints(&path, ClaudeEndpoints::local(&server.base_url())).unwrap(),
    );
    let resolved = restarted.current(&client).await.unwrap();
    assert_eq!(resolved.access.expose(), NEW_ACCESS);
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn a_renewal_that_cannot_be_saved_after_a_half_failed_retry_is_kept() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let mut short_lived = answer();
    short_lived["expires_in"] = json!(45);
    let mut last = answer();
    last["access_token"] = json!(LOGIN_ACCESS);
    last["refresh_token"] = json!("last-refresh");
    let (first, first_accepted, first_release) =
        MockResponse::json(short_lived).held_before_headers();
    let (second, accepted, release) = MockResponse::json(last).held_before_headers();
    let server = MockServer::start(vec![first, second]);
    let holder = opened(&path, &server, 0);
    let client = refresh_client();
    credential::tests::rotate_into_a_read_only_folder(
        &holder,
        &client,
        first_accepted,
        first_release,
    )
    .await;

    credential::tests::set_mode(temp.path(), credential::tests::UNSYNCABLE);
    let renewed = credential::tests::rotate_as_the_folder_turns_read_only(
        &holder, &client, accepted, release,
    )
    .await;
    assert_eq!(renewed.refresh, Some(RefreshOutcome::RotatedUnsaved));
    assert_eq!(renewed.access.expose(), LOGIN_ACCESS);
    assert_eq!(load(&path).refresh.expose(), NEW_REFRESH);

    credential::tests::set_mode(temp.path(), credential::tests::WRITABLE);
    let saved = holder.current(&client).await.unwrap();
    assert_eq!(saved.access.expose(), LOGIN_ACCESS);
    assert_eq!(load(&path).refresh.expose(), "last-refresh");
    assert_eq!(server.connections(), 2);
}

#[tokio::test]
async fn a_sign_in_or_sign_out_made_while_a_login_is_unsaved_wins() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (holder, server) = failed_save(&path).await;
    let mut replacement = stored(28_800);
    replacement.access = Redacted::new(LOGIN_ACCESS.to_owned());
    replacement.refresh = Redacted::new("another-grant".to_owned());
    credential::publish::<Claude>(&path, &replacement).unwrap();

    let resolved = holder.current(&refresh_client()).await.unwrap();
    assert_eq!(resolved.access.expose(), LOGIN_ACCESS);
    assert!(load(&path) == replacement);
    assert_eq!(server.connections(), 1);

    let path = temp.path().join("signed-out.json");
    let (holder, server) = failed_save(&path).await;
    logout(&path).unwrap();
    assert!(matches!(
        holder.current(&refresh_client()).await,
        Err(ClaudeError::NotLoggedIn { .. })
    ));
    assert!(!path.exists());
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn an_unsaved_login_is_still_used_when_its_file_cannot_be_locked_or_read() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let (holder, server) = failed_save(&path).await;
    let client = refresh_client();
    let used = async || {
        let resolved = holder.current(&client).await.unwrap();
        assert_eq!(resolved.access.expose(), NEW_ACCESS);
    };

    let lock = dekopon_core::private_file::lock_path(&path).unwrap();
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    used().await;
    fs::remove_dir(&lock).unwrap();

    fs::write(&path, b"{").unwrap();
    used().await;
    assert_eq!(fs::read(&path).unwrap(), b"{");

    holder.drain().await;
    used().await;
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn an_invalid_store_blocks_refresh_without_overwriting_the_login() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("claude.json");
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let holder = opened(&path, &server, 240);
    fs::write(&path, b"{").unwrap();
    assert!(matches!(
        holder.current(&refresh_client()).await,
        Err(ClaudeError::ParseAuth { .. })
    ));
    assert_eq!(server.connections(), 0);
    assert_eq!(fs::read(&path).unwrap(), b"{");
}

#[tokio::test]
async fn interrupted_drain_retries_the_same_memory_rotation_until_saved() {
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    credential::tests::interrupted_drain::<Claude>(
        ClaudeEndpoints::local(&server.base_url()),
        &stored(0),
        &refresh_client(),
    )
    .await;
    assert_eq!(
        server.request_uris(),
        [format!("{}/token", server.base_url())]
    );
}

#[tokio::test]
async fn memory_waits_for_persistence_and_shares_one_rotation() {
    for (expires_in, lifetime) in [(60, 240), (3600, 28_800)] {
        let mut response = answer();
        response["expires_in"] = json!(lifetime);
        let server = MockServer::start(vec![without(response, "refresh_token")]);
        let original = stored(expires_in);
        let (memory, mut pending) = credential::tests::held_persist::<Claude>(
            ClaudeEndpoints::local(&server.base_url()),
            &original,
        );
        let client = refresh_client();
        let mut first = Box::pin(async {
            if expires_in == 60 {
                memory.current(&client).await
            } else {
                memory.force_refresh(&client, &original.access).await
            }
        });
        let (document, release) = tokio::select! {
            result = &mut first => panic!("returned before persistence: {result:?}"),
            write = pending.recv() => write.unwrap(),
        };
        let status = memory.status().unwrap();
        assert!(status.signed_in && !status.expired);
        assert!(status.expires_at.unwrap() > original.expires_at);
        assert!(futures_util::poll!(&mut first).is_pending());
        let mut second = Box::pin(memory.current(&client));
        assert!(futures_util::poll!(&mut second).is_pending());
        release.send(Ok(())).unwrap();
        let first = first.await.unwrap();
        let second = second.await.unwrap();
        assert_eq!(first.refresh, Some(RefreshOutcome::Rotated));
        assert_eq!(first.access.expose(), NEW_ACCESS);
        assert_eq!(second.access, first.access);
        assert_eq!(second.refresh, Some(RefreshOutcome::Adopted));
        let saved: ClaudeCredentials = serde_json::from_slice(document.expose()).unwrap();
        assert_eq!(saved.refresh.expose(), REFRESH);
        assert_eq!(saved.access, first.access);
        assert_eq!(saved.scopes, first.scopes);
        assert_eq!(saved.expires_at, status.expires_at.unwrap());
        memory.drain().await;
        assert!(pending.try_recv().is_err());
        assert_eq!(
            server.request_uris(),
            [format!("{}/token", server.base_url())]
        );
    }
}

#[tokio::test]
async fn an_unsaved_memory_rotation_is_retried_on_current_and_drain() {
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let (writes, mut pending) = tokio::sync::mpsc::channel(4);
    let memory = Arc::new(
        super::CredentialMemory::with_endpoints(
            &serde_json::to_vec(&stored(0)).unwrap(),
            move |document| {
                writes.try_send(document).unwrap();
                async { Err(io::ErrorKind::PermissionDenied) }
            },
            ClaudeEndpoints::local(&server.base_url()),
        )
        .unwrap(),
    );
    assert!(memory.status().unwrap().expired);
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::FULL)
        .with_writer(move || writer.clone())
        .finish();
    let client = refresh_client();
    async {
        for _ in 0..2 {
            let current = memory.current(&client).await.unwrap();
            assert_eq!(current.access.expose(), NEW_ACCESS);
            assert_eq!(current.refresh, Some(RefreshOutcome::RotatedUnsaved));
        }
        memory.drain().await;
    }
    .with_subscriber(subscriber)
    .await;
    let first = pending.try_recv().unwrap();
    let rotated: ClaudeCredentials = serde_json::from_slice(first.expose()).unwrap();
    assert_eq!(rotated.refresh.expose(), NEW_REFRESH);
    assert_eq!(rotated.access.expose(), NEW_ACCESS);
    for _ in 0..2 {
        assert!(pending.try_recv().unwrap() == first);
    }
    assert!(pending.try_recv().is_err());
    assert_eq!(server.connections(), 1);
    let log = String::from_utf8(log.0.lock().clone()).unwrap();
    assert_eq!(log.matches("credential_persist_failed").count(), 3);
    for secret in [ACCESS, REFRESH, NEW_ACCESS, NEW_REFRESH] {
        assert!(!log.contains(secret) && !format!("{memory:?}").contains(secret));
    }
}

#[tokio::test]
async fn a_cancelled_waiter_leaves_the_memory_rotation_for_drain() {
    let server = MockServer::start(vec![MockResponse::json(answer())]);
    let (memory, mut pending) = credential::tests::held_persist::<Claude>(
        ClaudeEndpoints::local(&server.base_url()),
        &stored(0),
    );
    let client = refresh_client();
    let (first, release) = tokio::select! {
        result = memory.current(&client) => panic!("unexpected return: {result:?}"),
        write = pending.recv() => write.unwrap(),
    };
    let mut drain = Box::pin(memory.drain());
    assert!(futures_util::poll!(&mut drain).is_pending());
    release.send(Err(io::ErrorKind::Interrupted)).unwrap();
    let (retried, release) = tokio::select! {
        () = &mut drain => panic!("rotation lost"),
        write = pending.recv() => write.unwrap(),
    };
    assert!(retried == first);
    release.send(Ok(())).unwrap();
    drain.await;
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn memory_refusals_neither_persist_nor_expose_the_document() {
    let server = MockServer::start(vec![MockResponse::failure(
        400,
        json!({"error":"invalid_grant", "error_description":format!("{ACCESS} {REFRESH}")}),
    )]);
    let (writes, mut pending) = tokio::sync::mpsc::channel(1);
    let memory = Arc::new(
        super::CredentialMemory::with_endpoints(
            &serde_json::to_vec(&stored(0)).unwrap(),
            move |document| {
                writes.try_send(document).unwrap();
                async { Ok(()) }
            },
            ClaudeEndpoints::local(&server.base_url()),
        )
        .unwrap(),
    );
    let error = memory.current(&refresh_client()).await.unwrap_err();
    assert!(matches!(
        error,
        ClaudeError::InvalidGrant { status: 400, .. }
    ));
    memory.drain().await;
    assert!(pending.try_recv().is_err());
    assert_eq!(server.connections(), 1);
    let bad = super::CredentialMemory::from_document(
        &serde_json::to_vec(&json!({"version":ACCESS})).unwrap(),
        |_| async { Ok(()) },
    )
    .unwrap_err();
    assert!(matches!(bad, ClaudeError::Configuration(_)));
    for error in [error, bad] {
        let shown = format!("{error:?} {error} {}", dekopon_core::error_chain(&error));
        assert!(!shown.contains(ACCESS) && !shown.contains(REFRESH));
    }
}

#[tokio::test]
async fn a_timed_out_hook_is_retried_before_spending_the_rotated_grant() {
    let server = MockServer::start(vec![
        MockResponse::json(answer()),
        MockResponse::failure(400, json!({"error":"invalid_grant"})),
    ]);
    let (memory, mut pending) = credential::tests::held_persist::<Claude>(
        ClaudeEndpoints::local(&server.base_url()),
        &stored(0),
    );
    let client = refresh_client();
    let mut first = Box::pin(memory.current(&client));
    let (document, release) = tokio::select! {
        result = &mut first => panic!("unexpected return: {result:?}"),
        write = pending.recv() => write.unwrap(),
    };
    tokio::time::pause();
    tokio::time::advance(client.timeout).await;
    let rotated = first.await.unwrap();
    tokio::time::resume();
    assert_eq!(rotated.refresh, Some(RefreshOutcome::RotatedUnsaved));
    assert!(release.is_closed());
    let mut forced = Box::pin(memory.force_refresh(&client, &rotated.access));
    let (retried, release) = tokio::select! {
        result = &mut forced => panic!("unexpected return: {result:?}"),
        write = pending.recv() => write.unwrap(),
    };
    assert!(retried == document);
    assert_eq!(server.connections(), 1);
    release.send(Ok(())).unwrap();
    assert!(matches!(
        forced.await,
        Err(ClaudeError::InvalidGrant { .. })
    ));
    assert_eq!(
        request_body(&server.requests()[1])["refresh_token"],
        NEW_REFRESH
    );
    memory.drain().await;
    assert!(pending.try_recv().is_err());
}
