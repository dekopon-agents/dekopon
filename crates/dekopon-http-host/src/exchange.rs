use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::Duration,
};

use dekopon_capability::SecretUseGrant;
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, PrincipalId, ProviderFailureDetail, Redacted, SecretDrn};
use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;
use thiserror::Error;
use tokio::time::Instant;
use tracing::Instrument as _;

use super::{
    AskedScope, ErrorCode, HttpError, HttpHostCeilings, LoginRefusal, PreparedRequest,
    UnusableLogin, check_token_secret, login, map_reqwest_error,
};

const GRANT: &str = "grant_type";
const SUBJECT: &str = "subject_token";
const SUBJECT_TYPE: &str = "subject_token_type";
const CLIENT: &str = "client_id";
const SCOPE: &str = "scope";

pub struct TokenExchange {
    endpoint: Url,
    fields: BTreeMap<String, String>,
    client: OnceLock<Result<Client, HttpError>>,
    cache: Mutex<BTreeMap<Identity, Arc<Token>>>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Identity {
    principal: PrincipalId,
    agent: AgentId,
    secret: SecretDrn,
    binding: String,
}

struct Token {
    value: Redacted<String>,
    renew: Instant,
}

#[derive(Clone)]
pub struct ExchangeLogin {
    source: Arc<TokenExchange>,
    identity: Identity,
    used: Option<Arc<Token>>,
}

#[derive(Deserialize)]
struct Answer {
    access_token: Option<Redacted<String>>,
    expires_in: Option<u64>,
    error: Option<String>,
}

#[derive(Debug, Error)]
enum Failure {
    #[error("the token endpoint timed out")]
    Timeout,
    #[error("the token endpoint request failed ({0})")]
    Transport(ErrorCode, Option<String>),
    #[error("the token endpoint returned HTTP {0}")]
    Status(StatusCode),
    #[error("the token endpoint refused the exchange ({0})")]
    Refused(String, StatusCode),
    #[error("the token endpoint response was too large")]
    Oversized,
    #[error("the token endpoint returned an invalid response")]
    Malformed(#[source] serde_json::Error, StatusCode),
    #[error("the token endpoint returned no access token")]
    Missing,
    #[error("the token endpoint returned an unusable access token")]
    Invalid(#[source] super::ConfigurationError),
    #[error("the token endpoint returned the signed login")]
    Reflected,
}

impl From<reqwest::Error> for Failure {
    fn from(error: reqwest::Error) -> Self {
        let error = map_reqwest_error(error);
        Self::Transport(error.code, error.transport_cause)
    }
}

impl TokenExchange {
    pub fn reserved_parameters(
        parameters: &BTreeMap<String, String>,
    ) -> impl Iterator<Item = &'static str> {
        [
            GRANT,
            SUBJECT,
            SUBJECT_TYPE,
            CLIENT,
            SCOPE,
            "client_secret",
            "client_assertion",
            "client_assertion_type",
        ]
        .into_iter()
        .filter(|name| parameters.contains_key(*name))
    }

    pub fn new(
        endpoint: Url,
        client_id: String,
        scope: String,
        mut fields: BTreeMap<String, String>,
    ) -> Self {
        fields.insert(
            GRANT.into(),
            "urn:ietf:params:oauth:grant-type:token-exchange".into(),
        );
        fields.insert(
            SUBJECT_TYPE.into(),
            "urn:ietf:params:oauth:token-type:id_token".into(),
        );
        fields.insert(CLIENT.into(), client_id);
        fields.insert(SCOPE.into(), scope);
        Self {
            endpoint,
            fields,
            client: OnceLock::new(),
            cache: Mutex::new("http.exchange", BTreeMap::new()),
        }
    }

    pub fn bind(
        self: Arc<Self>,
        grant: &SecretUseGrant,
        principal: PrincipalId,
        agent: AgentId,
    ) -> ExchangeLogin {
        ExchangeLogin {
            source: self,
            identity: Identity {
                principal,
                agent,
                secret: grant.secret.clone(),
                binding: grant.binding_id.clone(),
            },
            used: None,
        }
    }

    async fn post(
        &self,
        ceilings: &HttpHostCeilings,
        subject: &Redacted<String>,
    ) -> Result<Token, Failure> {
        let client = self
            .client
            .get_or_init(|| {
                let authority = format!(
                    "{}:{}",
                    self.endpoint.host_str().unwrap_or_default(),
                    self.endpoint.port().unwrap_or(super::DEFAULT_HTTPS_PORT)
                );
                let builder = Client::builder()
                    .user_agent(super::USER_AGENT_SUFFIX)
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never());
                ceilings
                    .with_roots(builder, &authority, None)?
                    .build()
                    .map_err(map_reqwest_error)
            })
            .as_ref()
            .map_err(|error| Failure::Transport(error.code, error.transport_cause.clone()))?;
        let mut form: Vec<_> = self
            .fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        form.push((SUBJECT, subject.expose()));
        let start = Instant::now();
        let mut response = client
            .post(self.endpoint.clone())
            .form(&form)
            .send()
            .await?;
        let status = response.status();
        tracing::Span::current().record("http.response.status_code", status.as_u16());
        if status.is_redirection() {
            return Err(Failure::Status(status));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > 64 * 1024 {
                return Err(Failure::Oversized);
            }
            body.extend_from_slice(&chunk);
        }
        let answer: Answer =
            serde_json::from_slice(&body).map_err(|error| Failure::Malformed(error, status))?;
        if let Some(code) = answer.error {
            if (1..=64).contains(&code.len())
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                && !answer
                    .access_token
                    .is_some_and(|token| code.contains(token.expose()))
            {
                return Err(Failure::Refused(code, status));
            }
            return Err(Failure::Status(status));
        }
        if !status.is_success() {
            return Err(Failure::Status(status));
        }
        let value = answer.access_token.ok_or(Failure::Missing)?;
        check_token_secret(value.expose().as_bytes()).map_err(Failure::Invalid)?;
        if value.expose().contains(subject.expose()) {
            return Err(Failure::Reflected);
        }
        let lifetime = Duration::from_secs(answer.expires_in.unwrap_or(0));
        let margin = (lifetime / 10).min(Duration::from_secs(30));
        let renew = start.checked_add(lifetime - margin).unwrap_or(start);
        Ok(Token { value, renew })
    }
}

impl ExchangeLogin {
    pub(super) fn audience(&self) -> String {
        self.source.endpoint.origin().ascii_serialization()
    }

    pub(super) async fn token(
        &mut self,
        subject: &Redacted<String>,
        request: &PreparedRequest,
        ceilings: &HttpHostCeilings,
        remaining: Duration,
    ) -> Result<Redacted<String>, HttpError> {
        let cached = self.source.cache.lock().get(&self.identity).cloned();
        let token = if let Some(current) = cached.filter(|entry| Instant::now() < entry.renew) {
            current
        } else {
            let span = tracing::info_span!("broker.credential.exchange", secret = %self.identity.secret,
                server.address = self.source.endpoint.host_str(), http.response.status_code = tracing::field::Empty);
            let result = tokio::time::timeout(
                (remaining / 2).min(Duration::from_secs(30)),
                dekopon_concurrency::wait("http.exchange", self.source.post(ceilings, subject)),
            )
            .instrument(span)
            .await
            .unwrap_or(Err(Failure::Timeout));
            let fresh = Arc::new(result.map_err(|failure| self.refused(request, failure))?);
            let now = Instant::now();
            let mut cache = self.source.cache.lock();
            cache.retain(|_, entry| now < entry.renew);
            if now < fresh.renew {
                cache.insert(self.identity.clone(), Arc::clone(&fresh));
            }
            fresh
        };
        let value = token.value.clone();
        self.used = Some(token);
        Ok(value)
    }

    fn refused(&self, request: &PreparedRequest, failure: Failure) -> HttpError {
        let advice = match &failure {
            Failure::Timeout
            | Failure::Transport(
                ErrorCode::Connect | ErrorCode::Timeout | ErrorCode::Dns | ErrorCode::Protocol,
                _,
            ) => "Try again in a few minutes.",
            Failure::Status(status)
            | Failure::Malformed(_, status)
            | Failure::Refused(_, status)
                if status.is_server_error() || *status == StatusCode::TOO_MANY_REQUESTS =>
            {
                "Try again in a few minutes."
            }
            Failure::Transport(..)
            | Failure::Status(_)
            | Failure::Refused(..)
            | Failure::Oversized
            | Failure::Malformed(..)
            | Failure::Missing
            | Failure::Invalid(_)
            | Failure::Reflected => "Ask the operator to check this login.",
        };
        let message = format!("{}: {failure}. {advice}", self.identity.secret);
        let mut error = login::refused(
            LoginRefusal::Failed(UnusableLogin {
                code: "secret-resolution",
                detail: Some(ProviderFailureDetail::new("login", &message)),
            }),
            AskedScope::new(request),
        );
        if let Failure::Transport(_, cause) = failure {
            error.transport_cause = cause;
        }
        error
    }

    pub(super) fn unauthorized(&self) {
        if let Some(used) = &self.used {
            let mut cache = self.source.cache.lock();
            if cache
                .get(&self.identity)
                .is_some_and(|current| Arc::ptr_eq(current, used))
            {
                cache.remove(&self.identity);
            }
        }
    }
}
