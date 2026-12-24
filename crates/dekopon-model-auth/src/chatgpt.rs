use std::{
    env,
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_concurrency::offload;
use dekopon_core::Redacted;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::{
    credential::{self, Failure, Report, Subscription},
    diagnostic::DiagnosticSecrets,
    http::{
        UNRECOGNIZED_ERROR, oauth_detail, oauth_error_code, read_error_body, read_json,
        token_answer,
    },
};

pub use crate::credential::{
    AuthStatus as ChatGptAuthStatus, CredentialExport as ChatGptCredentialExport,
    LOGIN_REQUEST_TIMEOUT, MemoryStatus, RefreshClient, RefreshOutcome, RequestFailure,
};

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const AUTH_BASE_URL: &str = "https://auth.openai.com";
const DEVICE_REDIRECT_URI: &str = "https://auth.openai.com/deviceauth/callback";
const DEVICE_LOGIN_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const AUTH_VERSION: u32 = 1;
const JWT_AUTH_CLAIM: &str = "https://api.openai.com/auth";

#[derive(Clone, Debug)]
pub struct ResolvedCredential {
    pub access: Redacted<String>,
    pub account_id: String,
    pub refresh: Option<RefreshOutcome>,
}

pub enum ChatGpt {}

pub type CredentialFile = credential::CredentialFile<ChatGpt>;
pub type CredentialMemory = credential::CredentialMemory<ChatGpt>;

pub struct LoginDocument {
    pub document: Redacted<Vec<u8>>,
    pub account_id: String,
}

impl std::fmt::Debug for LoginDocument {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LoginDocument")
            .finish_non_exhaustive()
    }
}

impl Subscription for ChatGpt {
    type Credentials = ChatGptCredentials;
    type Endpoints = ChatGptEndpoints;
    type Error = ChatGptError;
    type Resolved = ResolvedCredential;

    const TEMPORARIES: credential::Temporaries = credential::Temporaries::IncludingLegacy;
    const REFRESH_MARGIN: Duration = Duration::from_secs(60);

    fn production() -> ChatGptEndpoints {
        ChatGptEndpoints::production()
    }

    fn check(
        location: impl std::fmt::Display,
        credentials: &ChatGptCredentials,
    ) -> Result<(), ChatGptError> {
        if credentials.version != AUTH_VERSION {
            return Err(ChatGptError::Configuration(format!(
                "ChatGPT credentials at {location} have an unsupported `version`; expected {AUTH_VERSION}"
            )));
        }
        if credentials.access.expose().is_empty()
            || credentials.refresh.expose().is_empty()
            || credentials.account_id.is_empty()
        {
            return Err(ChatGptError::Configuration(format!(
                "ChatGPT credentials at {location} are incomplete; `access`, `refresh` and `accountId` must be non-empty"
            )));
        }
        Ok(())
    }

    fn access(credentials: &ChatGptCredentials) -> &Redacted<String> {
        &credentials.access
    }

    fn expires_at(credentials: &ChatGptCredentials) -> u64 {
        credentials.expires_at
    }

    fn resolved(
        credentials: ChatGptCredentials,
        refresh: Option<RefreshOutcome>,
    ) -> ResolvedCredential {
        ResolvedCredential {
            access: credentials.access,
            account_id: credentials.account_id,
            refresh,
        }
    }

    async fn refresh(
        client: &RefreshClient,
        endpoints: &ChatGptEndpoints,
        credentials: &ChatGptCredentials,
    ) -> Result<ChatGptCredentials, ChatGptError> {
        request_token(
            &client.http,
            client.timeout,
            &endpoints.token,
            [
                ("grant_type", "refresh_token"),
                ("refresh_token", credentials.refresh.expose().as_str()),
                ("client_id", CLIENT_ID),
            ],
            DiagnosticSecrets::new(Some(&credentials.refresh)).with_previous(&credentials.access),
        )
        .await
    }

    fn refresh_span(forced: bool) -> tracing::Span {
        tracing::info_span!(
            "chatgpt.refresh",
            forced,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            duration_ms = tracing::field::Empty,
            credential.expires_at = tracing::field::Empty,
        )
    }

    fn report(report: Report<'_, ChatGptError>) {
        match report {
            Report::SaveFailed { path, error } => dekopon_core::error_event!(
                event: "chatgpt_credential_save_failed",
                class: "save",
                error: error,
                path = %path.display()
            ),
            Report::TaskFailed(failure) => dekopon_core::error_event!(
                event: "chatgpt_refresh_task_failed",
                class: failure.category(),
                error: failure
            ),
            Report::TemporaryOrphaned { path, source } => dekopon_core::warn_event!(
                event: "chatgpt_credential_temporary_orphaned",
                class: source.kind(),
                error: source,
                path = %path.display()
            ),
            Report::TemporarySwept { path } => dekopon_core::warn_event!(
                event: "chatgpt_credential_temporary_swept",
                class: "abandoned-write",
                path = %path.display()
            ),
        }
    }
}

impl CredentialFile {
    #[cfg(feature = "test-support")]
    pub fn from_document_at_local_endpoints(
        auth_path: &Path,
        bytes: &[u8],
        base: &str,
    ) -> Result<Self, ChatGptError> {
        Self::from_document_with_endpoints(auth_path, bytes, ChatGptEndpoints::local(base))
    }

    pub fn unrefreshed(&self) -> Result<ResolvedCredential, ChatGptError> {
        let credentials = self.snapshot().ok_or_else(|| self.signed_out())?;
        if credential::needs_refresh::<ChatGpt>(&credentials)? {
            return Err(ChatGptError::Configuration(
                "credential needs a refresh, which a loopback endpoint never performs".to_owned(),
            ));
        }
        Ok(ChatGpt::resolved(credentials, None))
    }
}

pub async fn login(
    auth_path: Option<&Path>,
    client: &reqwest::Client,
) -> Result<PathBuf, ChatGptError> {
    login_on_stderr(auth_path, client, ChatGptEndpoints::production()).await
}

#[cfg(feature = "test-support")]
pub async fn login_at_local_endpoints(
    auth_path: Option<&Path>,
    client: &reqwest::Client,
    base: &str,
) -> Result<PathBuf, ChatGptError> {
    login_on_stderr(auth_path, client, ChatGptEndpoints::local(base)).await
}

async fn login_on_stderr(
    auth_path: Option<&Path>,
    client: &reqwest::Client,
    endpoints: ChatGptEndpoints,
) -> Result<PathBuf, ChatGptError> {
    let mut output = io::stderr();
    login_with_endpoints(auth_path, client, endpoints, &mut output).await
}

async fn login_with_endpoints(
    auth_path: Option<&Path>,
    http: &reqwest::Client,
    endpoints: ChatGptEndpoints,
    output: &mut dyn Write,
) -> Result<PathBuf, ChatGptError> {
    let path = resolve_auth_path(auth_path)?;
    let credentials = device_login(http, endpoints, output).await?;
    let saved_path = path.clone();
    offload(move || credential::publish::<ChatGpt>(&saved_path, &credentials))
        .await
        .map_err(credential::offload_failure)??;
    Ok(path)
}

pub async fn login_document(client: &reqwest::Client) -> Result<LoginDocument, ChatGptError> {
    login_document_with_endpoints(client, ChatGptEndpoints::production()).await
}

#[cfg(feature = "test-support")]
pub async fn login_document_at_local_endpoints(
    client: &reqwest::Client,
    base: &str,
) -> Result<LoginDocument, ChatGptError> {
    login_document_with_endpoints(client, ChatGptEndpoints::local(base)).await
}

async fn login_document_with_endpoints(
    client: &reqwest::Client,
    endpoints: ChatGptEndpoints,
) -> Result<LoginDocument, ChatGptError> {
    let credentials = device_login(client, endpoints, &mut io::stderr()).await?;
    Ok(LoginDocument {
        document: credential::document(&credentials)?,
        account_id: credentials.account_id,
    })
}

async fn device_login(
    http: &reqwest::Client,
    endpoints: ChatGptEndpoints,
    output: &mut (impl Write + ?Sized),
) -> Result<ChatGptCredentials, ChatGptError> {
    let device = start_device_login(http, &endpoints).await?;
    writeln!(output, "Open {}", endpoints.verification_url)
        .and_then(|()| writeln!(output, "Enter code: {}", device.user_code.expose()))
        .and_then(|()| writeln!(output, "Waiting for ChatGPT authorization…"))
        .map_err(|source| ChatGptError::Output { source })?;
    output
        .flush()
        .map_err(|source| ChatGptError::Output { source })?;

    let authorization = poll_device_login(http, &endpoints, &device).await?;
    exchange_authorization(http, &endpoints, &authorization).await
}

pub fn status(auth_path: Option<&Path>) -> Result<ChatGptAuthStatus, ChatGptError> {
    let path = resolve_auth_path(auth_path)?;
    match credential::load::<ChatGpt>(&path) {
        Ok(credentials) => credential::signed_in::<ChatGpt>(path, &credentials),
        Err(ChatGptError::NotLoggedIn { .. }) => Ok(ChatGptAuthStatus::signed_out(path)),
        Err(error) => Err(error),
    }
}

pub fn logout(auth_path: Option<&Path>) -> Result<PathBuf, ChatGptError> {
    let path = resolve_auth_path(auth_path)?;
    credential::remove::<ChatGpt>(&path)?;
    Ok(path)
}

pub fn export_credentials(
    auth_path: Option<&Path>,
) -> Result<ChatGptCredentialExport, ChatGptError> {
    credential::export::<ChatGpt>(resolve_auth_path(auth_path)?)
}

#[derive(Clone)]
pub struct ChatGptEndpoints {
    device_code: String,
    device_token: String,
    token: String,
    verification_url: String,
}

impl ChatGptEndpoints {
    fn production() -> Self {
        Self {
            device_code: format!("{AUTH_BASE_URL}/api/accounts/deviceauth/usercode"),
            device_token: format!("{AUTH_BASE_URL}/api/accounts/deviceauth/token"),
            token: format!("{AUTH_BASE_URL}/oauth/token"),
            verification_url: format!("{AUTH_BASE_URL}/codex/device"),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn local(base: &str) -> Self {
        let base = base.trim_end_matches('/');
        Self {
            device_code: format!("{base}/device-code"),
            device_token: format!("{base}/device-token"),
            token: format!("{base}/token"),
            verification_url: format!("{base}/verify"),
        }
    }
}

#[derive(Deserialize)]
struct DeviceCodeResponse {
    device_auth_id: String,
    user_code: String,
    interval: Value,
}

struct DeviceLogin {
    device_auth_id: Redacted<String>,
    user_code: Redacted<String>,
    interval: Duration,
}

#[derive(Deserialize)]
struct DeviceAuthorizationResponse {
    authorization_code: String,
    code_verifier: String,
}

struct DeviceAuthorization {
    code: Redacted<String>,
    verifier: Redacted<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: Redacted<String>,
    refresh_token: Redacted<String>,
    expires_in: u64,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatGptCredentials {
    version: u32,
    // These fields are exposed in the clear only for this struct's serialization; any other struct
    // they end up in still redacts them by default.
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    access: Redacted<String>,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    refresh: Redacted<String>,
    expires_at: u64,
    account_id: String,
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn start_device_login(
    http: &reqwest::Client,
    endpoints: &ChatGptEndpoints,
) -> Result<DeviceLogin, ChatGptError> {
    let response = http
        .post(&endpoints.device_code)
        .timeout(LOGIN_REQUEST_TIMEOUT)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(json!({"client_id": CLIENT_ID}).to_string())
        .send()
        .await
        .map_err(|error| {
            ChatGptError::Request(RequestFailure::new(&error, DiagnosticSecrets::default()))
        })?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        let body = read_error_body(response, DiagnosticSecrets::default()).await;
        let detail = oauth_detail(&body, oauth_error_code(&body).as_deref());
        return Err(ChatGptError::Login(format!(
            "device authorization returned HTTP {status}: {detail}"
        )));
    }
    let response: DeviceCodeResponse = read_json(response, DiagnosticSecrets::default()).await?;
    if response.device_auth_id.trim().is_empty() || response.user_code.trim().is_empty() {
        return Err(ChatGptError::Protocol(
            "device authorization response omitted required fields".to_owned(),
        ));
    }
    let interval = match response.interval {
        Value::Number(number) => number.as_f64(),
        Value::String(string) => string.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
    .ok_or_else(|| ChatGptError::Protocol("invalid device polling interval".to_owned()))?;

    Ok(DeviceLogin {
        device_auth_id: Redacted::new(response.device_auth_id),
        user_code: Redacted::new(response.user_code),
        interval: Duration::from_secs_f64(interval.clamp(1.0, 30.0)),
    })
}

async fn poll_device_login(
    http: &reqwest::Client,
    endpoints: &ChatGptEndpoints,
    device: &DeviceLogin,
) -> Result<DeviceAuthorization, ChatGptError> {
    let started = Instant::now();
    let secrets =
        DiagnosticSecrets::new(Some(&device.user_code)).with_previous(&device.device_auth_id);
    let mut interval = device.interval;
    let mut transport_failure = None;
    while started.elapsed() < DEVICE_LOGIN_TIMEOUT {
        let remaining = DEVICE_LOGIN_TIMEOUT.saturating_sub(started.elapsed());
        tokio::time::sleep(interval.min(remaining)).await;
        let response = match http
            .post(&endpoints.device_token)
            .timeout(LOGIN_REQUEST_TIMEOUT)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(
                json!({
                    "device_auth_id": device.device_auth_id.expose(),
                    "user_code": device.user_code.expose(),
                })
                .to_string(),
            )
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "chatgpt_device_login_poll_failed",
                    class: "request",
                    error: &error
                );
                transport_failure = Some(RequestFailure::new(&error, secrets));
                interval = backed_off(interval);
                continue;
            }
        };
        transport_failure = None;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            let response: DeviceAuthorizationResponse = read_json(response, secrets).await?;
            return Ok(DeviceAuthorization {
                code: Redacted::new(response.authorization_code),
                verifier: Redacted::new(response.code_verifier),
            });
        }
        let body = read_error_body(response, secrets).await;
        let error_code = oauth_error_code(&body).map(|code| secrets.sanitize(&code));
        if status == 403
            || status == 404
            || error_code.as_deref() == Some("deviceauth_authorization_pending")
        {
            continue;
        }
        if error_code.as_deref() == Some("slow_down") || status == 429 {
            interval = backed_off(interval);
            continue;
        }
        return Err(ChatGptError::Login(format!(
            "device authorization failed with HTTP {status}: {}",
            error_code.unwrap_or_else(|| UNRECOGNIZED_ERROR.to_owned())
        )));
    }
    match transport_failure {
        Some(error) => Err(ChatGptError::Request(error)),
        None => Err(ChatGptError::LoginTimeout),
    }
}

fn backed_off(interval: Duration) -> Duration {
    interval
        .saturating_add(Duration::from_secs(5))
        .min(Duration::from_secs(30))
}

async fn exchange_authorization(
    http: &reqwest::Client,
    endpoints: &ChatGptEndpoints,
    authorization: &DeviceAuthorization,
) -> Result<ChatGptCredentials, ChatGptError> {
    request_token(
        http,
        LOGIN_REQUEST_TIMEOUT,
        &endpoints.token,
        [
            ("grant_type", "authorization_code"),
            ("client_id", CLIENT_ID),
            ("code", authorization.code.expose().as_str()),
            ("code_verifier", authorization.verifier.expose().as_str()),
            ("redirect_uri", DEVICE_REDIRECT_URI),
        ],
        DiagnosticSecrets::new(Some(&authorization.code)).with_previous(&authorization.verifier),
    )
    .await
}

async fn request_token<'a, const N: usize>(
    http: &reqwest::Client,
    timeout: Duration,
    endpoint: &str,
    form: [(&'a str, &'a str); N],
    secrets: DiagnosticSecrets<'_>,
) -> Result<ChatGptCredentials, ChatGptError> {
    let request = http.post(endpoint).timeout(timeout).form(form.as_slice());
    let token: TokenResponse = token_answer(request, secrets).await?;
    if token.access_token.expose().is_empty() || token.refresh_token.expose().is_empty() {
        return Err(ChatGptError::Protocol(
            "token response omitted required credentials".to_owned(),
        ));
    }
    let account_id = extract_account_id(token.access_token.expose())?;
    Ok(ChatGptCredentials {
        version: AUTH_VERSION,
        access: token.access_token,
        refresh: token.refresh_token,
        expires_at: credential::unix_time()?.saturating_add(token.expires_in),
        account_id,
    })
}

fn extract_account_id(access: &str) -> Result<String, ChatGptError> {
    let payload = access
        .split('.')
        .nth(1)
        .ok_or_else(|| ChatGptError::Protocol("access token is not a JWT".to_owned()))?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).map_err(|source| {
        ChatGptError::Protocol(format!("access token has invalid JWT encoding: {source}"))
    })?;
    let payload = serde_json::from_slice::<Value>(&bytes).map_err(|source| {
        ChatGptError::Protocol(format!("access token has invalid JWT JSON: {source}"))
    })?;
    payload
        .get(JWT_AUTH_CLAIM)
        .and_then(|claim| claim.get("chatgpt_account_id"))
        .and_then(Value::as_str)
        .filter(|account| !account.is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| ChatGptError::Protocol("access token omitted ChatGPT account ID".to_owned()))
}

pub const DEFAULT_AUTH_FILE_NAME: &str = "chatgpt-auth.json";

pub fn resolve_auth_path_named(
    explicit: Option<&Path>,
    file_name: &str,
) -> Result<PathBuf, ChatGptError> {
    if let Some(path) = explicit {
        return Ok(path.to_path_buf());
    }
    AuthPathEnvironment::from_process().resolve(file_name)
}

struct AuthPathEnvironment {
    environment: Option<PathBuf>,
    xdg_config_home: Option<PathBuf>,
    home: Option<PathBuf>,
    app_data: Option<PathBuf>,
}

impl AuthPathEnvironment {
    fn from_process() -> Self {
        Self {
            environment: exported_path(env::var_os("DEKOPON_CHATGPT_AUTH_FILE")),
            xdg_config_home: exported_path(env::var_os("XDG_CONFIG_HOME")),
            home: exported_path(env::var_os("HOME")),
            app_data: exported_path(env::var_os("APPDATA")),
        }
    }

    fn resolve(&self, file_name: &str) -> Result<PathBuf, ChatGptError> {
        let resolved = if let Some(path) = &self.environment {
            path.clone()
        } else if let Some(config) = &self.xdg_config_home {
            config.join("dekopon").join(file_name)
        } else if let Some(home) = &self.home {
            home.join(".config").join("dekopon").join(file_name)
        } else if let Some(app_data) = &self.app_data {
            app_data.join("dekopon").join(file_name)
        } else {
            return Err(ChatGptError::Configuration(
                "could not determine credential path; set DEKOPON_CHATGPT_AUTH_FILE".to_owned(),
            ));
        };
        if resolved.is_relative() {
            return Err(ChatGptError::Configuration(format!(
                "credential path {} is relative; set DEKOPON_CHATGPT_AUTH_FILE to an absolute path",
                resolved.display()
            )));
        }
        Ok(resolved)
    }
}

fn exported_path(value: Option<OsString>) -> Option<PathBuf> {
    value.filter(|value| !value.is_empty()).map(PathBuf::from)
}

pub fn resolve_auth_path(explicit: Option<&Path>) -> Result<PathBuf, ChatGptError> {
    resolve_auth_path_named(explicit, DEFAULT_AUTH_FILE_NAME)
}

const fn parse_problem(category: serde_json::error::Category) -> &'static str {
    match category {
        serde_json::error::Category::Io
        | serde_json::error::Category::Syntax
        | serde_json::error::Category::Eof => "the file is not valid JSON",
        serde_json::error::Category::Data => {
            "expected an object with integer `version` and `expiresAt` and string `access`, `refresh` and `accountId`"
        }
    }
}

#[derive(Debug, Error)]
pub enum ChatGptError {
    #[error("invalid ChatGPT configuration: {0}")]
    Configuration(String),
    #[error("not logged in to ChatGPT; run `dekopon-gatewayd auth chatgpt login` (expected {})", path.display())]
    NotLoggedIn { path: PathBuf },
    #[error("could not read ChatGPT credentials at {}", path.display())]
    ReadAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    // Serde's messages quote the mismatched value, which may be token bytes, so only its
    // category and position are kept.
    #[error("could not parse ChatGPT credentials at {}: {} at line {line}, column {column}", path.display(), parse_problem(*category))]
    ParseAuth {
        path: PathBuf,
        category: serde_json::error::Category,
        line: usize,
        column: usize,
    },
    #[error("could not serialize ChatGPT credentials at {}", path.display())]
    SerializeAuth {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("could not lock ChatGPT credential refresh at {}", path.display())]
    LockAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not write ChatGPT credentials at {}", path.display())]
    WriteAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not remove ChatGPT credentials at {}", path.display())]
    RemoveAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not write ChatGPT login instructions")]
    Output {
        #[source]
        source: io::Error,
    },
    #[error("ChatGPT credential refresh task failed")]
    RefreshTask(#[source] io::Error),
    #[error("ChatGPT authentication request failed: {0}")]
    Request(RequestFailure),
    #[error("invalid ChatGPT authentication response: {0}")]
    Protocol(String),
    #[error("ChatGPT login failed: {0}")]
    Login(String),
    #[error("ChatGPT token endpoint returned HTTP {status}: {detail}")]
    TokenRefused {
        status: u16,
        retry_after: Option<Duration>,
        code: Option<String>,
        #[source]
        detail: dekopon_core::RemoteText,
    },
    #[error("ChatGPT device login timed out after 15 minutes")]
    LoginTimeout,
}

impl From<Failure> for ChatGptError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Configuration(problem) => Self::Configuration(problem),
            Failure::NotLoggedIn { path } => Self::NotLoggedIn { path },
            Failure::Read { path, source } => Self::ReadAuth { path, source },
            Failure::Parse {
                path,
                category,
                line,
                column,
            } => Self::ParseAuth {
                path,
                category,
                line,
                column,
            },
            Failure::Serialize { path, source } => Self::SerializeAuth { path, source },
            Failure::Lock { path, source } => Self::LockAuth { path, source },
            Failure::Write { path, source } => Self::WriteAuth { path, source },
            Failure::Remove { path, source } => Self::RemoveAuth { path, source },
            Failure::Task(source) => Self::RefreshTask(source),
            Failure::Request(problem) => Self::Request(problem),
            Failure::Protocol(problem) => Self::Protocol(problem),
            Failure::Refused(refusal) => Self::TokenRefused {
                status: refusal.status,
                retry_after: refusal.retry_after,
                code: refusal.code,
                detail: refusal.detail,
            },
        }
    }
}

#[cfg(test)]
mod tests;
