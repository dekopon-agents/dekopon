use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use aws_credential_types::Credentials;
use dekopon_broker_protocol::aws::{AwsHeaders, AwsRefusal, AwsTarget};
use dekopon_capability::SecretUseGrant;
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, PrincipalId, ProviderFailureDetail, Redacted, SecretDrn};
use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;
use thiserror::Error;
use tokio::time::{Instant, timeout_at};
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
const TEMPORARY: &[&str] = &[
    "server_error",
    "temporarily_unavailable",
    "rate_limited",
    "rate_limit_exceeded",
    "too_many_requests",
];
const REJECTIONS: &[&str] = &[
    "invalid_request",
    "invalid_client",
    "invalid_grant",
    "unauthorized_client",
    "unsupported_grant_type",
    "invalid_scope",
    "invalid_target",
    "access_denied",
    "unknown_client",
];

const ROLE_SECONDS: u64 = 900;

enum Protocol {
    Bearer,
    WebIdentity,
}

pub struct TokenExchange {
    protocol: Protocol,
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

#[derive(Clone, PartialEq)]
pub(super) enum Login {
    Bearer(Redacted<String>),
    Role(Redacted<Credentials>),
}

struct Token {
    value: Login,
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
    error: Option<Redacted<String>>,
}

#[derive(Debug, Error)]
enum Failure {
    #[error("the token endpoint timed out")]
    Timeout,
    #[error("the token endpoint request failed ({0})")]
    Transport(ErrorCode, Option<String>),
    #[error("the token endpoint returned HTTP {0}")]
    Status(StatusCode),
    #[error("STS temporarily refused the exchange (HTTP 400)")]
    TemporarySts,
    #[error("the token endpoint refused the exchange ({0})")]
    Refused(&'static str, StatusCode),
    #[error("the token endpoint response was too large")]
    Oversized,
    #[error("the token endpoint returned an invalid response")]
    Malformed(#[source] serde_json::Error, StatusCode),
    #[error("STS returned invalid UTF-8")]
    Encoding(#[from] std::str::Utf8Error),
    #[error("STS returned invalid XML at {0}")]
    Xml(roxmltree::TextPos),
    #[error("STS returned no {0}")]
    Absent(&'static str),
    #[error("STS returned an invalid {0}")]
    InvalidField(&'static str),
    #[error("STS returned an invalid Expiration")]
    Expiration(#[from] humantime::TimestampError),
    #[error("STS returned expired credentials")]
    Expired(#[from] std::time::SystemTimeError),
    #[error("the token endpoint returned no access token")]
    Missing,
    #[error("the token endpoint returned an unusable access token")]
    Invalid(#[source] super::ConfigurationError),
    #[error("the token endpoint returned the signed login")]
    Reflected,
}

impl Failure {
    fn retryable(&self) -> bool {
        match self {
            Failure::Timeout
            | Failure::TemporarySts
            | Failure::Transport(
                ErrorCode::Connect | ErrorCode::Timeout | ErrorCode::Dns | ErrorCode::Protocol,
                _,
            ) => true,
            Failure::Refused(code, _) if TEMPORARY.contains(code) => true,
            Failure::Status(status)
            | Failure::Malformed(_, status)
            | Failure::Refused(_, status)
                if status.is_server_error()
                    || *status == StatusCode::TOO_MANY_REQUESTS
                    || *status == StatusCode::REQUEST_TIMEOUT =>
            {
                true
            }
            Failure::Transport(..)
            | Failure::Status(_)
            | Failure::Refused(..)
            | Failure::Oversized
            | Failure::Malformed(..)
            | Failure::Encoding(_)
            | Failure::Xml(_)
            | Failure::InvalidField(_)
            | Failure::Absent(_)
            | Failure::Expiration(_)
            | Failure::Expired(_)
            | Failure::Missing
            | Failure::Invalid(_)
            | Failure::Reflected => false,
        }
    }

    fn gateway(self) -> AwsRefusal {
        let cause = if let Self::Transport(_, cause) = &self {
            cause.as_deref()
        } else {
            None
        };
        dekopon_core::warn_event!(event: "broker_aws_exchange_failed", class: "exchange", error: &self, transport.cause = cause);
        match self {
            Self::Timeout
            | Self::Transport(ErrorCode::Timeout, _)
            | Self::Status(StatusCode::REQUEST_TIMEOUT) => AwsRefusal::Timeout,
            Self::TemporarySts => AwsRefusal::Unavailable,
            ref failure if failure.retryable() => AwsRefusal::Unavailable,
            Self::Status(_) | Self::Refused(..) => AwsRefusal::Refused,
            Self::Transport(..)
            | Self::Oversized
            | Self::Malformed(..)
            | Self::Encoding(_)
            | Self::Xml(_)
            | Self::InvalidField(_)
            | Self::Absent(_)
            | Self::Expiration(_)
            | Self::Expired(_)
            | Self::Missing
            | Self::Invalid(_)
            | Self::Reflected => AwsRefusal::Invalid,
        }
    }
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
        Self::configured(endpoint, Protocol::Bearer, fields)
    }

    pub fn assume_role(endpoint: Url, role_arn: String) -> Self {
        Self::configured(
            endpoint,
            Protocol::WebIdentity,
            BTreeMap::from([
                ("Action".into(), "AssumeRoleWithWebIdentity".into()),
                ("Version".into(), "2011-06-15".into()),
                ("DurationSeconds".into(), ROLE_SECONDS.to_string()),
                ("RoleSessionName".into(), "dekopon".into()),
                ("RoleArn".into(), role_arn),
            ]),
        )
    }

    fn configured(endpoint: Url, protocol: Protocol, fields: BTreeMap<String, String>) -> Self {
        Self {
            endpoint,
            protocol,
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
        self.for_identity(
            grant.secret.clone(),
            grant.binding_id.clone(),
            principal,
            agent,
        )
    }

    fn for_identity(
        self: Arc<Self>,
        secret: SecretDrn,
        binding: String,
        principal: PrincipalId,
        agent: AgentId,
    ) -> ExchangeLogin {
        ExchangeLogin {
            source: self,
            identity: Identity {
                principal,
                agent,
                secret,
                binding,
            },
            used: None,
        }
    }

    pub fn gateway(
        self: Arc<Self>,
        secret: SecretDrn,
        principal: PrincipalId,
        agent: AgentId,
    ) -> ExchangeLogin {
        self.for_identity(secret, String::new(), principal, agent)
    }

    async fn post(
        &self,
        ceilings: &HttpHostCeilings,
        subject: &Redacted<String>,
        previous: Option<&Token>,
        deadline: Instant,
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
        let parameter = match self.protocol {
            Protocol::Bearer => SUBJECT,
            Protocol::WebIdentity => "WebIdentityToken",
        };
        form.push((parameter, subject.expose()));
        let start = Instant::now();
        let request = client.post(self.endpoint.clone()).form(&form);
        let response = timeout_at(deadline, request.send())
            .await
            .map_err(|_elapsed| Failure::Timeout)??;
        let status = response.status();
        tracing::Span::current().record("http.response.status_code", status.as_u16());
        let refused = match self.protocol {
            Protocol::Bearer => status.is_redirection(),
            Protocol::WebIdentity => !status.is_success() && status != StatusCode::BAD_REQUEST,
        };
        if refused {
            return Err(Failure::Status(status));
        }
        let body = timeout_at(deadline, response_body(response))
            .await
            .unwrap_or(Err(Failure::Timeout));
        match self.protocol {
            Protocol::Bearer => {
                let answer: Answer = serde_json::from_slice(&body?)
                    .map_err(|error| Failure::Malformed(error, status))?;
                answer.token(status, subject, previous, start)
            }
            Protocol::WebIdentity if status == StatusCode::BAD_REQUEST => {
                let temporary = body
                    .and_then(|body| temporary_sts_error(&body))
                    .unwrap_or_else(|error| {
                        tracing::Span::current()
                            .record("error.cause", tracing::field::display(error));
                        false
                    });
                Err(if temporary {
                    Failure::TemporarySts
                } else {
                    Failure::Status(status)
                })
            }
            Protocol::WebIdentity => Token::role(&body?, subject, start),
        }
    }
}

async fn response_body(mut response: reqwest::Response) -> Result<Vec<u8>, Failure> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > 64 * 1024 {
            return Err(Failure::Oversized);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn sts_document(body: &[u8]) -> Result<roxmltree::Document<'_>, Failure> {
    roxmltree::Document::parse(std::str::from_utf8(body)?)
        .map_err(|error| Failure::Xml(error.pos()))
}

fn temporary_sts_error(body: &[u8]) -> Result<bool, Failure> {
    let doc = sts_document(body)?;
    let mut node = doc.root();
    for name in ["ErrorResponse", "Error", "Code"] {
        let mut fields = node.children().filter(|child| child.has_tag_name(name));
        node = fields.next().ok_or(Failure::Absent(name))?;
        if fields.next().is_some() {
            return Err(Failure::InvalidField(name));
        }
    }
    Ok(node.children().count() == 1
        && matches!(
            node.text(),
            Some("Throttling" | "ThrottlingException" | "IDPCommunicationError")
        ))
}

impl Answer {
    fn token(
        self,
        status: StatusCode,
        subject: &Redacted<String>,
        previous: Option<&Token>,
        start: Instant,
    ) -> Result<Token, Failure> {
        if let Some(error) = self.error {
            if let Some(&code) = TEMPORARY
                .iter()
                .chain(REJECTIONS)
                .find(|&&code| code == error.expose().as_str())
                && !self
                    .access_token
                    .iter()
                    .chain(previous.and_then(|token| match &token.value {
                        Login::Bearer(value) => Some(value),
                        Login::Role(_) => None,
                    }))
                    .any(|token| code.contains(token.expose()))
            {
                return Err(Failure::Refused(code, status));
            }
            return Err(Failure::Status(status));
        }
        if !status.is_success() {
            return Err(Failure::Status(status));
        }
        let value = self.access_token.ok_or(Failure::Missing)?;
        check_token_secret(value.expose().as_bytes()).map_err(Failure::Invalid)?;
        if value.expose().contains(subject.expose()) {
            return Err(Failure::Reflected);
        }
        let lifetime = Duration::from_secs(self.expires_in.unwrap_or(0));
        Ok(Token::new(Login::Bearer(value), start, lifetime))
    }
}

impl Token {
    fn role(body: &[u8], subject: &Redacted<String>, start: Instant) -> Result<Self, Failure> {
        let doc = sts_document(body)?;
        let mut node = doc.root();
        for name in [
            "AssumeRoleWithWebIdentityResponse",
            "AssumeRoleWithWebIdentityResult",
            "Credentials",
        ] {
            node = node
                .children()
                .find(|child| child.tag_name().name() == name)
                .ok_or(Failure::Absent(name))?;
        }
        let field = |name| {
            let text = node
                .children()
                .find(|child| child.tag_name().name() == name)
                .and_then(|child| child.text())
                .filter(|value| !value.is_empty())
                .ok_or(Failure::Absent(name))?;
            if !text.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err(Failure::InvalidField(name));
            }
            if text.contains(subject.expose()) {
                return Err(Failure::Reflected);
            }
            Ok(text)
        };
        let access = field("AccessKeyId")?;
        let secret = field("SecretAccessKey")?;
        let session = field("SessionToken")?;
        for (name, value) in [("AccessKeyId", access), ("SessionToken", session)] {
            if value.contains(secret) {
                return Err(Failure::InvalidField(name));
            }
        }
        let expiry = humantime::parse_rfc3339(field("Expiration")?)?;
        let lifetime = expiry
            .duration_since(SystemTime::now())?
            .min(Duration::from_secs(ROLE_SECONDS));
        let credentials =
            Credentials::new(access, secret, Some(session.into()), Some(expiry), "STS");
        Ok(Self::new(
            Login::Role(Redacted::new(credentials)),
            start,
            lifetime,
        ))
    }

    fn new(value: Login, start: Instant, lifetime: Duration) -> Self {
        let margin = (lifetime / 10).min(Duration::from_secs(30));
        let renew = start.checked_add(lifetime - margin).unwrap_or(start);
        Self { value, renew }
    }
}

impl ExchangeLogin {
    pub fn audience(&self) -> String {
        self.source.endpoint.origin().ascii_serialization()
    }

    pub(super) async fn token(
        &mut self,
        subject: &Redacted<String>,
        request: &PreparedRequest,
        ceilings: &HttpHostCeilings,
        remaining: Duration,
    ) -> Result<Login, HttpError> {
        self.fetch(subject, ceilings, remaining)
            .await
            .map_err(|failure| self.refused(request, failure))
    }

    pub async fn sign_post(
        &mut self,
        subject: &Redacted<String>,
        ceilings: &HttpHostCeilings,
        remaining: Duration,
        target: &AwsTarget,
        sha256: [u8; 32],
    ) -> Result<AwsHeaders, AwsRefusal> {
        let login = self
            .fetch(subject, ceilings, remaining)
            .await
            .map_err(Failure::gateway)?;
        match login {
            Login::Role(credentials) => {
                super::aws::sign_post(target, sha256, credentials.into_inner())
            }
            Login::Bearer(_) => Err(AwsRefusal::Role),
        }
    }

    async fn fetch(
        &mut self,
        subject: &Redacted<String>,
        ceilings: &HttpHostCeilings,
        remaining: Duration,
    ) -> Result<Login, Failure> {
        let cached = self.source.cache.lock().get(&self.identity).cloned();
        let token = match cached {
            Some(current) if Instant::now() < current.renew => current,
            previous => {
                let span = tracing::info_span!("broker.credential.exchange", secret = %self.identity.secret,
                server.address = self.source.endpoint.host_str(), http.response.status_code = tracing::field::Empty,
                otel.status_code = tracing::field::Empty, error.cause = tracing::field::Empty,
                json.line = tracing::field::Empty, json.column = tracing::field::Empty);
                let deadline = Instant::now() + (remaining / 2).min(Duration::from_secs(30));
                let result = dekopon_concurrency::wait(
                    "http.exchange",
                    self.source
                        .post(ceilings, subject, previous.as_deref(), deadline),
                )
                .instrument(span.clone())
                .await;
                let fresh = Arc::new(result.inspect_err(|failure| Self::record(failure, &span))?);
                let now = Instant::now();
                let mut cache = self.source.cache.lock();
                cache.retain(|_, entry| now < entry.renew);
                if now < fresh.renew {
                    cache.insert(self.identity.clone(), Arc::clone(&fresh));
                }
                fresh
            }
        };
        let value = token.value.clone();
        self.used = Some(token);
        Ok(value)
    }

    fn record(failure: &Failure, span: &tracing::Span) {
        span.record("otel.status_code", "error");
        if let Failure::Malformed(source, _) = failure {
            span.record("error.cause", tracing::field::debug(source.classify()));
            span.record("json.line", source.line());
            span.record("json.column", source.column());
        }
        if let Failure::Invalid(source) = failure {
            span.record("error.cause", tracing::field::display(source));
        }
    }

    fn refused(&self, request: &PreparedRequest, failure: Failure) -> HttpError {
        let advice = if failure.retryable() {
            "Try again in a few minutes."
        } else {
            "Ask the operator to check this login."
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
                .is_some_and(|current| current.value == used.value)
            {
                cache.remove(&self.identity);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_test_support::LoopbackServer;

    #[tokio::test]
    async fn only_a_complete_bounded_sts_error_code_can_make_a_bad_request_temporary() {
        let xml = "<ErrorResponse>\r\n<Error><Message>café</Message><Code>Throttling</Code></Error></ErrorResponse>";
        let at_limit = format!("{xml}{}", " ".repeat(64 * 1024 - xml.len()));
        for (body, expected) in [
            (xml.to_owned(), AwsRefusal::Unavailable),
            (format!("{at_limit} "), AwsRefusal::Refused),
            (at_limit, AwsRefusal::Unavailable),
            (xml.replace("ErrorResponse", "Other"), AwsRefusal::Refused),
            (xml.replace("Error>", "Detail>"), AwsRefusal::Refused),
            (xml.replace("Code", "Message"), AwsRefusal::Refused),
            (
                xml.replace("Throttling", "Throttling<X/>"),
                AwsRefusal::Refused,
            ),
            (
                xml.replace("</Code>", "</Code><Code>Other</Code>"),
                AwsRefusal::Refused,
            ),
            (
                xml.replace("Throttling", "server_error"),
                AwsRefusal::Refused,
            ),
            (xml.replace("Throttling", ""), AwsRefusal::Refused),
        ] {
            let mut wire =
                b"HTTP/1.1 400 Bad Request\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
            for chunk in body.as_bytes().chunks(if body == xml { 1 } else { 4096 }) {
                wire.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
                wire.extend_from_slice(chunk);
                wire.extend_from_slice(b"\r\n");
            }
            wire.extend_from_slice(b"0\r\n\r\n");
            let server = LoopbackServer::once(&wire);
            let exchange =
                TokenExchange::assume_role(server.url().parse().unwrap(), "example".into());
            let failure = exchange
                .post(
                    &HttpHostCeilings::default(),
                    &Redacted::new("fixture".to_owned()),
                    None,
                    Instant::now() + Duration::from_secs(10),
                )
                .await
                .err()
                .unwrap();
            server.join();
            assert_eq!(failure.gateway(), expected);
        }
    }

    #[test]
    fn the_signed_login_cannot_be_returned_as_the_service_token() {
        let subject = Redacted::new("fixture-signed-login".to_owned());
        let answer = Answer {
            access_token: Some(subject.clone()),
            expires_in: Some(120),
            error: None,
        };
        assert!(matches!(
            answer.token(StatusCode::OK, &subject, None, Instant::now()),
            Err(Failure::Reflected)
        ));
    }

    #[test]
    fn a_known_error_code_that_echoes_a_bearer_is_withheld() {
        let subject = Redacted::new("fixture-signed-login".to_owned());
        let value = Redacted::new("temporarily_unavailable".to_owned());
        let previous = Token {
            value: Login::Bearer(value.clone()),
            renew: Instant::now(),
        };
        let answer = Answer {
            access_token: None,
            expires_in: None,
            error: Some(value),
        };
        assert!(matches!(
            answer.token(
                StatusCode::BAD_REQUEST,
                &subject,
                Some(&previous),
                Instant::now()
            ),
            Err(Failure::Status(StatusCode::BAD_REQUEST))
        ));
    }
}
