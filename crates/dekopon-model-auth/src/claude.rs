use std::{
    fmt, io,
    path::{Path, PathBuf},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::{Redacted, RemoteText};
use dekopon_sync::offload;
use reqwest::{Url, header::CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use thiserror::Error;

use crate::{
    credential::{self, Failure, Report, Subscription},
    diagnostic::DiagnosticSecrets,
    http::token_answer,
};

pub use crate::credential::{
    AuthStatus as ClaudeAuthStatus, CredentialExport as ClaudeCredentialExport, MemoryStatus,
    RefreshClient, RefreshOutcome,
};

// Claude Code's own public client id, as its 2.1.351 release ships it. Anthropic can retire it or
// tie the redirect to Claude Code; every login and refresh then fails until this constant follows.
const CLAUDE_CODE_CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const AUTHORIZE_URL: &str = "https://claude.com/cai/oauth/authorize";
const TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
const PASTE_CODE_REDIRECT_URI: &str = "https://platform.claude.com/oauth/code/callback";
const LOGIN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const AUTH_VERSION: u32 = 1;
const RANDOM_BYTES: usize = 32;

#[derive(Clone, Debug)]
pub struct ResolvedCredential {
    pub access: Redacted<String>,
    pub scopes: Vec<String>,
    pub refresh: Option<RefreshOutcome>,
}

pub enum Claude {}

pub type CredentialFile = credential::CredentialFile<Claude>;
pub type CredentialMemory = credential::CredentialMemory<Claude>;

pub struct LoginDocument {
    pub document: Redacted<Vec<u8>>,
    pub scopes: Vec<String>,
}

impl std::fmt::Debug for LoginDocument {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LoginDocument")
            .finish_non_exhaustive()
    }
}

impl Subscription for Claude {
    type Credentials = ClaudeCredentials;
    type Endpoints = ClaudeEndpoints;
    type Error = ClaudeError;
    type Resolved = ResolvedCredential;

    const TEMPORARIES: credential::Temporaries = credential::Temporaries::Private;
    const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

    fn production() -> ClaudeEndpoints {
        ClaudeEndpoints::production()
    }

    fn check(
        location: impl std::fmt::Display,
        credentials: &ClaudeCredentials,
    ) -> Result<(), ClaudeError> {
        if credentials.version != AUTH_VERSION {
            return Err(ClaudeError::Configuration(format!(
                "Claude credentials at {location} have an unsupported `version`; expected {AUTH_VERSION}"
            )));
        }
        if credentials.access.expose().is_empty()
            || credentials.refresh.expose().is_empty()
            || credentials.scopes.is_empty()
        {
            return Err(ClaudeError::Configuration(format!(
                "Claude credentials at {location} are incomplete; `access`, `refresh` and `scopes` must be non-empty"
            )));
        }
        Ok(())
    }

    fn access(credentials: &ClaudeCredentials) -> &Redacted<String> {
        &credentials.access
    }

    fn expires_at(credentials: &ClaudeCredentials) -> u64 {
        credentials.expires_at
    }

    fn resolved(
        credentials: ClaudeCredentials,
        refresh: Option<RefreshOutcome>,
    ) -> ResolvedCredential {
        ResolvedCredential {
            access: credentials.access,
            scopes: credentials.scopes,
            refresh,
        }
    }

    async fn refresh(
        client: &RefreshClient,
        endpoints: &ClaudeEndpoints,
        credentials: &ClaudeCredentials,
    ) -> Result<ClaudeCredentials, ClaudeError> {
        let answer = request_token(
            &client.http,
            client.timeout,
            &endpoints.token,
            &json!({
                "grant_type": "refresh_token",
                "refresh_token": credentials.refresh.expose(),
                "client_id": CLAUDE_CODE_CLIENT_ID,
            }),
            DiagnosticSecrets::new(Some(&credentials.refresh)).with_previous(&credentials.access),
        )
        .await?;
        let scopes = answer.scopes();
        Ok(ClaudeCredentials {
            version: AUTH_VERSION,
            expires_at: answer.expires_at()?,
            access: answer.access_token,
            refresh: answer
                .refresh_token
                .unwrap_or_else(|| credentials.refresh.clone()),
            scopes: if scopes.is_empty() {
                credentials.scopes.clone()
            } else {
                scopes
            },
        })
    }

    fn refresh_span(forced: bool) -> tracing::Span {
        tracing::info_span!(
            "claude.refresh",
            forced,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            duration_ms = tracing::field::Empty,
            credential.expires_at = tracing::field::Empty,
        )
    }

    fn report(report: Report<'_, ClaudeError>) {
        match report {
            Report::SaveFailed { path, error } => dekopon_core::error_event!(
                event: "claude_credential_save_failed",
                class: "save",
                error: error,
                path = %path.display()
            ),
            Report::TaskFailed(failure) => dekopon_core::error_event!(
                event: "claude_refresh_task_failed",
                class: failure.category(),
                error: failure
            ),
            Report::TemporaryOrphaned { path, source } => dekopon_core::warn_event!(
                event: "claude_credential_temporary_orphaned",
                class: source.kind(),
                error: source,
                path = %path.display()
            ),
            Report::TemporarySwept { path } => dekopon_core::warn_event!(
                event: "claude_credential_temporary_swept",
                class: "abandoned-write",
                path = %path.display()
            ),
        }
    }
}

pub struct ClaudeLogin {
    authorize_url: String,
    verifier: Redacted<String>,
    state: Redacted<String>,
    endpoints: ClaudeEndpoints,
}

impl fmt::Debug for ClaudeLogin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClaudeLogin")
            .finish_non_exhaustive()
    }
}

pub fn login(scopes: &[&str]) -> Result<ClaudeLogin, ClaudeError> {
    ClaudeLogin::start(scopes, ClaudeEndpoints::production())
}

#[cfg(any(test, feature = "test-support"))]
pub fn login_with_endpoints(
    scopes: &[&str],
    endpoints: ClaudeEndpoints,
) -> Result<ClaudeLogin, ClaudeError> {
    ClaudeLogin::start(scopes, endpoints)
}

impl ClaudeLogin {
    fn start(scopes: &[&str], endpoints: ClaudeEndpoints) -> Result<Self, ClaudeError> {
        let verifier = random_token()?;
        let state = random_token()?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.expose()));
        let authorize_url = Url::parse_with_params(
            &endpoints.authorize,
            [
                // Asks the page to show the code for pasting.
                ("code", "true"),
                ("client_id", CLAUDE_CODE_CLIENT_ID),
                ("response_type", "code"),
                ("redirect_uri", PASTE_CODE_REDIRECT_URI),
                ("scope", scopes.join(" ").as_str()),
                ("code_challenge", challenge.as_str()),
                ("code_challenge_method", "S256"),
                ("state", state.expose().as_str()),
            ],
        )
        .map_err(|source| {
            ClaudeError::Configuration(format!("invalid authorize address: {source}"))
        })?
        .into();
        Ok(Self {
            authorize_url,
            verifier,
            state,
            endpoints,
        })
    }

    #[must_use]
    pub fn authorize_url(&self) -> &str {
        &self.authorize_url
    }

    pub async fn finish(
        &self,
        client: &reqwest::Client,
        pasted: &Redacted<String>,
        auth_path: &Path,
    ) -> Result<ResolvedCredential, ClaudeError> {
        let credentials = self.exchange(client, pasted).await?;
        let path = auth_path.to_path_buf();
        let credentials = offload(move || {
            credential::publish::<Claude>(&path, &credentials).map(|()| credentials)
        })
        .await
        .map_err(credential::offload_failure)??;
        Ok(Claude::resolved(credentials, None))
    }

    pub async fn finish_document(
        &self,
        client: &reqwest::Client,
        pasted: &Redacted<String>,
    ) -> Result<LoginDocument, ClaudeError> {
        let credentials = self.exchange(client, pasted).await?;
        Ok(LoginDocument {
            document: credential::document(&credentials)?,
            scopes: credentials.scopes,
        })
    }

    async fn exchange(
        &self,
        client: &reqwest::Client,
        pasted: &Redacted<String>,
    ) -> Result<ClaudeCredentials, ClaudeError> {
        let (code, state) = pasted
            .expose()
            .trim()
            .split_once('#')
            .filter(|(code, state)| !code.is_empty() && !state.is_empty())
            .ok_or(ClaudeError::IncompleteCode)?;
        if state != self.state.expose() {
            return Err(ClaudeError::StateMismatch);
        }
        let code = Redacted::new(code.to_owned());
        let answer = request_token(
            client,
            LOGIN_REQUEST_TIMEOUT,
            &self.endpoints.token,
            &json!({
                "grant_type": "authorization_code",
                "code": code.expose(),
                "redirect_uri": PASTE_CODE_REDIRECT_URI,
                "client_id": CLAUDE_CODE_CLIENT_ID,
                "code_verifier": self.verifier.expose(),
                "state": state,
            }),
            DiagnosticSecrets::new(Some(&code)).with_previous(&self.verifier),
        )
        .await?;
        let scopes = answer.scopes();
        if scopes.is_empty() {
            return Err(ClaudeError::NoGrantedScopes);
        }
        let expires_at = answer.expires_at()?;
        Ok(ClaudeCredentials {
            version: AUTH_VERSION,
            access: answer.access_token,
            refresh: answer.refresh_token.ok_or_else(|| {
                ClaudeError::Protocol("token response omitted `refresh_token`".to_owned())
            })?,
            expires_at,
            scopes,
        })
    }
}

pub fn logout(auth_path: &Path) -> Result<(), ClaudeError> {
    credential::remove::<Claude>(auth_path)
}

pub fn export_credentials(auth_path: &Path) -> Result<ClaudeCredentialExport, ClaudeError> {
    credential::export::<Claude>(auth_path.to_path_buf())
}

#[derive(Clone)]
pub struct ClaudeEndpoints {
    authorize: String,
    token: String,
}

impl ClaudeEndpoints {
    fn production() -> Self {
        Self {
            authorize: AUTHORIZE_URL.to_owned(),
            token: TOKEN_URL.to_owned(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn local(base: &str) -> Self {
        let base = base.trim_end_matches('/');
        Self {
            authorize: format!("{base}/authorize"),
            token: format!("{base}/token"),
        }
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaudeCredentials {
    version: u32,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    access: Redacted<String>,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    refresh: Redacted<String>,
    expires_at: u64,
    scopes: Vec<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: Redacted<String>,
    refresh_token: Option<Redacted<String>>,
    expires_in: u64,
    scope: Option<String>,
}

impl TokenResponse {
    fn scopes(&self) -> Vec<String> {
        self.scope
            .iter()
            .flat_map(|scope| scope.split_whitespace())
            .map(ToOwned::to_owned)
            .collect()
    }

    fn expires_at(&self) -> Result<u64, ClaudeError> {
        Ok(credential::unix_time()?.saturating_add(self.expires_in))
    }
}

async fn request_token(
    http: &reqwest::Client,
    timeout: Duration,
    endpoint: &str,
    body: &Value,
    secrets: DiagnosticSecrets<'_>,
) -> Result<TokenResponse, ClaudeError> {
    let request = http
        .post(endpoint)
        .timeout(timeout)
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string());
    let answer: TokenResponse = token_answer(request, secrets).await?;
    if answer.access_token.expose().is_empty()
        || answer
            .refresh_token
            .as_ref()
            .is_some_and(|token| token.expose().is_empty())
    {
        return Err(ClaudeError::Protocol(
            "token response carries an empty credential".to_owned(),
        ));
    }
    Ok(answer)
}

fn random_token() -> Result<Redacted<String>, ClaudeError> {
    let mut bytes = [0; RANDOM_BYTES];
    getrandom::fill(&mut bytes).map_err(|source| ClaudeError::Random(source.into()))?;
    Ok(Redacted::new(URL_SAFE_NO_PAD.encode(bytes)))
}

const fn parse_problem(category: serde_json::error::Category) -> &'static str {
    match category {
        serde_json::error::Category::Io
        | serde_json::error::Category::Syntax
        | serde_json::error::Category::Eof => "the file is not valid JSON",
        serde_json::error::Category::Data => {
            "expected an object with integer `version` and `expiresAt`, string `access` and `refresh` and a `scopes` list of strings"
        }
    }
}

#[derive(Debug, Error)]
pub enum ClaudeError {
    #[error("invalid Claude configuration: {0}")]
    Configuration(String),
    #[error("not logged in to Claude (expected {})", path.display())]
    NotLoggedIn { path: PathBuf },
    #[error("could not read Claude credentials at {}", path.display())]
    ReadAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not parse Claude credentials at {}: {} at line {line}, column {column}", path.display(), parse_problem(*category))]
    ParseAuth {
        path: PathBuf,
        category: serde_json::error::Category,
        line: usize,
        column: usize,
    },
    #[error("could not serialize Claude credentials at {}", path.display())]
    SerializeAuth {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("could not lock Claude credential refresh at {}", path.display())]
    LockAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not write Claude credentials at {}", path.display())]
    WriteAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not remove Claude credentials at {}", path.display())]
    RemoveAuth {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not draw random bytes for the Claude login")]
    Random(#[source] io::Error),
    #[error(
        "the pasted Claude code is incomplete; copy all of it, including the `#` in the middle"
    )]
    IncompleteCode,
    #[error("the pasted Claude code belongs to another login")]
    StateMismatch,
    #[error("the Claude token response names no granted scope")]
    NoGrantedScopes,
    #[error("Claude credential refresh task failed")]
    RefreshTask(#[source] io::Error),
    #[error("Claude authentication request failed: {0}")]
    Request(String),
    #[error("invalid Claude authentication response: {0}")]
    Protocol(String),
    #[error("Claude refused the grant with HTTP {status}; log in again: {detail}")]
    InvalidGrant {
        status: u16,
        #[source]
        detail: RemoteText,
    },
    #[error("Claude token endpoint returned HTTP {status}: {detail}")]
    TokenRefused {
        status: u16,
        retry_after: Option<Duration>,
        code: Option<String>,
        #[source]
        detail: RemoteText,
    },
}

impl From<Failure> for ClaudeError {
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
            Failure::Refused(refusal) if refusal.code.as_deref() == Some("invalid_grant") => {
                Self::InvalidGrant {
                    status: refusal.status,
                    detail: refusal.detail,
                }
            }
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
