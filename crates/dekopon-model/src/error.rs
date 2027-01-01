use thiserror::Error;

use dekopon_model_auth::chatgpt::ChatGptError;

use crate::{asset::BlobError, model::sanitize_diagnostic};

#[derive(Debug, serde::Deserialize)]
#[serde(untagged)]
pub(crate) enum ProviderCode {
    Text(String),
    Number(serde_json::Number),
}
impl ProviderCode {
    pub(crate) fn sanitized(&self, secrets: crate::diagnostic::DiagnosticSecrets<'_>) -> String {
        match self {
            Self::Text(value) => secrets.sanitize(value),
            Self::Number(value) => secrets.sanitize(&value.to_string()),
        }
    }
}

#[derive(Debug, Default, serde::Deserialize)]
pub(crate) struct WireError {
    pub(crate) code: Option<ProviderCode>,
    pub(crate) message: Option<String>,
    // `Value`, so an odd type or time does not lose the code and message beside it.
    #[serde(rename = "type", default)]
    kind: serde_json::Value,
    #[serde(default)]
    resets_at: serde_json::Value,
}

impl WireError {
    pub(crate) fn describe(
        &self,
        failure: &mut ProviderFailure,
        secrets: crate::diagnostic::DiagnosticSecrets<'_>,
    ) {
        failure.code = self.code.as_ref().map(|code| code.sanitized(secrets));
        let code = match &self.code {
            Some(ProviderCode::Text(code)) => Some(code.as_str()),
            Some(ProviderCode::Number(_)) | None => None,
        };
        failure.named = Named::read([code, self.kind.as_str()]);
        match failure.named {
            Named::ResetsItself => {
                failure.retry_after = self.until_reset().or(failure.retry_after);
            }
            Named::Unlisted | Named::RateLimited | Named::Listed(_) => {}
        }
    }

    fn until_reset(&self) -> Option<std::time::Duration> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        self.resets_at
            .as_u64()?
            .checked_sub(now.as_secs())
            .map(std::time::Duration::from_secs)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureClass {
    OutOfCredit,
    ContextTooLong,
}

impl FailureClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OutOfCredit => "out-of-credit",
            Self::ContextTooLong => "context-too-long",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Named {
    Unlisted,
    ResetsItself,
    RateLimited,
    Listed(FailureClass),
}

fn is_rate_limit(name: &str) -> bool {
    matches!(name, "rate_limit_error" | "rate_limit_exceeded")
}

impl Named {
    fn read(names: [Option<&str>; 2]) -> Self {
        let has = |listed: fn(&str) -> bool| names.into_iter().flatten().any(listed);
        if has(|name| name == "usage_limit_reached") {
            Self::ResetsItself
        } else if has(|name| {
            matches!(
                name,
                "insufficient_quota"
                    | "credit_balance_exhausted"
                    | "usage_not_included"
                    | "organization_usage_limit_exceeded"
            ) || name.ends_with("_spend_limit_exceeded")
        }) {
            Self::Listed(FailureClass::OutOfCredit)
        } else if has(|name| name == "context_length_exceeded") {
            Self::Listed(FailureClass::ContextTooLong)
        } else if has(is_rate_limit) {
            Self::RateLimited
        } else {
            Self::Unlisted
        }
    }
}

#[derive(Debug, Error)]
pub enum InferenceError {
    #[error("invalid model request: {0}")]
    InvalidRequest(#[from] RequestError),
    #[error("model request failed: {0}")]
    Provider(#[from] ProviderFailure),
    #[error("model transport failed: {0}")]
    Transport(#[from] TransportFailure),
    #[error("invalid model response: {0}")]
    Protocol(#[from] ProtocolFailure),
    #[error("{0}")]
    Attachment(#[from] BlobError),
    #[error("model authentication failed: {0}")]
    Authentication(#[from] AuthError),
    #[error("model rate limited: {0}")]
    RateLimited(#[from] RateLimitError),
    #[error("model call deadline exceeded")]
    DeadlineExceeded,
    #[error("model call interrupted by its caller")]
    Cancelled,
    #[error("{0}")]
    OverBudget(dekopon_model_token_governor::Refusal),
    #[error(transparent)]
    Unsaved(dekopon_model_token_governor::Unsaved),
}

impl From<dekopon_model_token_governor::NotAdmitted> for InferenceError {
    fn from(error: dekopon_model_token_governor::NotAdmitted) -> Self {
        match error {
            dekopon_model_token_governor::NotAdmitted::OverBudget(refusal) => {
                Self::OverBudget(refusal)
            }
            dekopon_model_token_governor::NotAdmitted::Unsaved(unsaved) => Self::Unsaved(unsaved),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InferenceErrorKind {
    InvalidRequest,
    Provider,
    Declined,
    Transport,
    Protocol,
    Attachment,
    Authentication,
    RateLimited,
    DeadlineExceeded,
    Cancelled,
    OverBudget,
    Unsaved,
}

impl InferenceErrorKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid-request",
            Self::Provider => "provider",
            Self::Declined => "declined",
            Self::Transport => "transport",
            Self::Protocol => "protocol",
            Self::Attachment => "attachment",
            Self::Authentication => "authentication",
            Self::RateLimited => "rate-limited",
            Self::DeadlineExceeded => "deadline-exceeded",
            Self::Cancelled => "cancelled",
            Self::OverBudget => "over-budget",
            Self::Unsaved => "budget-unsaved",
        }
    }
}

impl InferenceError {
    pub fn class(&self) -> Option<FailureClass> {
        self.provider_failure().and_then(ProviderFailure::class)
    }

    pub(crate) fn provider_failure(&self) -> Option<&ProviderFailure> {
        match self {
            Self::Provider(failure)
            | Self::Authentication(AuthError::Provider(failure))
            | Self::RateLimited(RateLimitError(failure))
            | Self::Transport(TransportFailure::Http {
                context: failure, ..
            }) => Some(failure),
            Self::Authentication(AuthError::Aws(_) | AuthError::Credential(_))
            | Self::Transport(
                TransportFailure::Body(_)
                | TransportFailure::Blocking(_)
                | TransportFailure::Encoding(_)
                | TransportFailure::Credential(_),
            )
            | Self::InvalidRequest(_)
            | Self::Protocol(_)
            | Self::Attachment(_)
            | Self::DeadlineExceeded
            | Self::Cancelled
            | Self::OverBudget(_)
            | Self::Unsaved(_) => None,
        }
    }

    pub fn upstream(&self) -> UpstreamFields<'_> {
        self.provider_failure()
            .map(ProviderFailure::upstream_fields)
            .unwrap_or_default()
    }

    pub fn kind(&self) -> InferenceErrorKind {
        match self {
            Self::InvalidRequest(_) => InferenceErrorKind::InvalidRequest,
            Self::Provider(failure)
            | Self::Authentication(AuthError::Provider(failure))
            | Self::RateLimited(RateLimitError(failure))
                if failure.declined() =>
            {
                InferenceErrorKind::Declined
            }
            Self::Provider(_) => InferenceErrorKind::Provider,
            Self::Transport(_) => InferenceErrorKind::Transport,
            Self::Protocol(_) => InferenceErrorKind::Protocol,
            Self::Attachment(_) => InferenceErrorKind::Attachment,
            Self::Authentication(_) => InferenceErrorKind::Authentication,
            Self::RateLimited(_) => InferenceErrorKind::RateLimited,
            Self::DeadlineExceeded => InferenceErrorKind::DeadlineExceeded,
            Self::Cancelled => InferenceErrorKind::Cancelled,
            Self::OverBudget(_) => InferenceErrorKind::OverBudget,
            Self::Unsaved(_) => InferenceErrorKind::Unsaved,
        }
    }
}

#[derive(Debug, Error)]
pub enum RequestError {
    #[error("invalid Bedrock region")]
    InvalidBedrockRegion,
    #[error("could not prepare model {model:?}")]
    Unavailable { model: String },
    #[error("invalid model CA bundle")]
    InvalidCaBundle,
    #[error("generation override requires http://127.0.0.1 or http://[::1]")]
    InvalidLoopbackEndpoint,
    #[error("invalid API key header")]
    InvalidApiKey(#[source] http::header::InvalidHeaderValue),
    #[error("model credential must not be blank")]
    EmptyCredential,
    #[error("invalid OpenRouter setting: {0}")]
    OpenRouterSetting(crate::openrouter::settings::SettingsProblem),
    #[error("model deadline exceeds the clock range")]
    DeadlineOutOfRange,
    #[error("model timeout must be greater than zero")]
    ZeroTimeout,
    #[error("model endpoint must not be empty")]
    EmptyEndpoint,
    #[error("model name must not be empty")]
    EmptyModel,
    #[error("bearer tokens require HTTPS or a loopback HTTP endpoint")]
    InsecureBearer,
    #[error("this model does not accept audio")]
    AudioUnsupported,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Billing {
    Unspecified,
    OutOfCredit,
}

#[derive(Debug)]
pub(crate) struct PlainName(String);

impl PlainName {
    pub(crate) fn new(sanitized: &str) -> Option<Self> {
        const MAX_BYTES: usize = 64;
        let name = sanitized.trim();
        if name.is_empty() {
            return None;
        }
        let plain = name.len() <= MAX_BYTES
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b" ._-/:".contains(&byte));
        Some(Self(if plain {
            name.to_owned()
        } else {
            dekopon_core::RemoteText::new(name.to_owned())
                .logged()
                .into_owned()
        }))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug)]
pub(crate) enum UpstreamCause {
    Unspecified,
    Policy,
}

#[derive(Debug)]
pub(crate) struct Upstream {
    pub(crate) provider: Option<PlainName>,
    pub(crate) code: Option<PlainName>,
    pub(crate) error_type: Option<PlainName>,
    pub(crate) cause: UpstreamCause,
}

#[derive(Debug)]
enum Origin {
    Credential(ChatGptError),
    Upstream(Upstream),
}

#[derive(Debug, Default)]
pub struct UpstreamFields<'a> {
    pub provider: Option<&'a str>,
    pub code: Option<&'a str>,
    pub error_type: Option<&'a str>,
    pub router_code: Option<String>,
}

#[derive(Debug)]
pub struct ProviderFailure {
    pub(crate) billing: Billing,
    pub(crate) named: Named,
    pub phase: FailurePhase,
    pub code: Option<String>,
    pub request_id: Option<String>,
    pub retry_after: Option<std::time::Duration>,
    pub status: Option<u16>,
    pub diagnostic: dekopon_core::RemoteText,
    origin: Option<Box<Origin>>,
}

impl std::error::Error for ProviderFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.credential_source() {
            Some(source) => Some(source),
            None if self.diagnostic.is_empty() => None,
            None => Some(&self.diagnostic),
        }
    }
}

impl std::fmt::Display for ProviderFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A source prints itself whole, so a logged chain can find and withhold its words.
        let words: &dyn std::fmt::Display = match self.credential_source() {
            Some(source) => source,
            None => &self.diagnostic,
        };
        match self.status {
            Some(status) => write!(formatter, "HTTP {status}: {words}"),
            None => write!(formatter, "HTTP: {words}"),
        }
    }
}

impl ProviderFailure {
    fn declined(&self) -> bool {
        const FLAGGED: &str =
            "Invalid prompt: your prompt was flagged as potentially violating our usage policy";
        self.code.as_deref() == Some("content_filter")
            || self
                .diagnostic
                .strip_prefix(FLAGGED)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    }

    pub(crate) fn effective_status(&self) -> Option<u16> {
        match self.status {
            // A stream answers HTTP 200 first, so its error's numeric code is the status.
            Some(200..=299) => self.code.as_deref().and_then(|code| code.parse().ok()),
            status => status,
        }
    }

    pub(crate) fn rate_limited(&self) -> bool {
        match self.named {
            Named::ResetsItself | Named::RateLimited => true,
            Named::Unlisted | Named::Listed(_) => {
                self.code.as_deref().is_some_and(is_rate_limit)
                    || (self.effective_status().is_none()
                        && self.upstream().is_some_and(|upstream| {
                            [upstream.code.as_ref(), upstream.error_type.as_ref()]
                                .into_iter()
                                .flatten()
                                .any(|name| is_rate_limit(name.as_str()))
                        }))
            }
        }
    }

    fn class(&self) -> Option<FailureClass> {
        let status = self.effective_status();
        let class = match self.named {
            Named::ResetsItself => None,
            Named::Listed(class) => Some(class),
            Named::Unlisted | Named::RateLimited => match (&self.billing, status) {
                (Billing::OutOfCredit, _) | (Billing::Unspecified, Some(402)) => {
                    Some(FailureClass::OutOfCredit)
                }
                (Billing::Unspecified, Some(413)) => Some(FailureClass::ContextTooLong),
                (Billing::Unspecified, _) => None,
            },
        };
        // A provider that names a wait on a 402 expects the account to work after it.
        let clears = status == Some(402) && self.retry_after.is_some();
        class.filter(|class| match class {
            FailureClass::OutOfCredit => !clears,
            FailureClass::ContextTooLong => true,
        })
    }

    pub(crate) fn plan_reset(&self) -> Option<std::time::Duration> {
        match self.named {
            Named::ResetsItself => self.retry_after,
            Named::Unlisted | Named::RateLimited | Named::Listed(_) => None,
        }
    }

    fn credential_source(&self) -> Option<&ChatGptError> {
        match self.origin.as_deref()? {
            Origin::Credential(source) => Some(source),
            Origin::Upstream(_) => None,
        }
    }

    fn upstream(&self) -> Option<&Upstream> {
        match self.origin.as_deref()? {
            Origin::Credential(_) => None,
            Origin::Upstream(upstream) => Some(upstream),
        }
    }

    #[must_use]
    pub(crate) fn with_upstream(mut self, upstream: Upstream) -> Self {
        match upstream.error_type.as_ref().map(PlainName::as_str) {
            Some("payment_required") => self.named = Named::Listed(FailureClass::OutOfCredit),
            Some("context_length_exceeded") => {
                self.named = Named::Listed(FailureClass::ContextTooLong);
            }
            _ => {}
        }
        self.origin = Some(Box::new(Origin::Upstream(upstream)));
        self
    }

    pub(crate) fn refused_by_policy(&self) -> bool {
        self.declined()
            || self
                .upstream()
                .is_some_and(|upstream| match upstream.cause {
                    UpstreamCause::Policy => true,
                    UpstreamCause::Unspecified => false,
                })
    }

    pub fn blames_upstream(&self) -> bool {
        let named = self
            .upstream()
            .is_some_and(|upstream| upstream.provider.is_some() || upstream.code.is_some());
        named && !self.refused_by_policy() && !matches!(self.code.as_deref(), Some("401" | "403"))
    }

    pub(crate) fn upstream_fields(&self) -> UpstreamFields<'_> {
        let Some(upstream) = self.upstream() else {
            return UpstreamFields::default();
        };
        UpstreamFields {
            provider: upstream.provider.as_ref().map(PlainName::as_str),
            code: upstream.code.as_ref().map(PlainName::as_str),
            error_type: upstream.error_type.as_ref().map(PlainName::as_str),
            router_code: self
                .code
                .as_deref()
                .and_then(PlainName::new)
                .map(|PlainName(code)| code),
        }
    }

    pub fn new(status: u16, diagnostic: &str) -> Self {
        Self {
            phase: FailurePhase::ReadingBody,
            code: None,
            request_id: None,
            retry_after: None,
            status: Some(status),
            billing: Billing::Unspecified,
            named: Named::Unlisted,
            diagnostic: sanitize_diagnostic(diagnostic).into(),
            origin: None,
        }
    }

    pub(crate) fn credential(
        status: u16,
        retry_after: Option<std::time::Duration>,
        source: ChatGptError,
    ) -> Self {
        Self {
            phase: FailurePhase::BeforeSend,
            code: None,
            request_id: None,
            retry_after,
            status: Some(status),
            billing: Billing::Unspecified,
            named: Named::Unlisted,
            diagnostic: sanitize_diagnostic(&source.to_string()).into(),
            origin: Some(Box::new(Origin::Credential(source))),
        }
    }
}

#[derive(Debug, Error)]
pub enum TransportFailure {
    #[error("could not read request body: {0}")]
    Body(#[source] std::io::Error),
    #[error("{context}")]
    Http {
        context: ProviderFailure,
        #[source]
        source: reqwest::Error,
    },
    #[error("blocking model task failed: {0}")]
    Blocking(#[source] dekopon_core::TaskOutcome),
    #[error("request body: {0}")]
    Encoding(#[source] serde_json::Error),
    #[error("could not prepare model credential: {0}")]
    Credential(#[source] ChatGptError),
}

#[derive(Debug, Error)]
pub enum BedrockFailure {
    #[error("missing event stream header")]
    MissingHeader,
    #[error("expected a string event stream header")]
    HeaderType,
    #[error("unexpected message type")]
    MessageType,
    #[error("content after messageStop")]
    AfterStop,
    #[error("expected assistant role")]
    Role,
    #[error("ambiguous delta")]
    AmbiguousDelta,
    #[error("missing usage metadata")]
    MissingUsage,
    #[error("truncated event stream frame")]
    TruncatedFrame,
}

#[derive(Debug, Error)]
pub enum AnthropicFailure {
    #[error("unexpected message event order")]
    EventOrder,
    #[error("content block does not match its start")]
    BlockMismatch,
    #[error("missing token usage")]
    MissingUsage,
}

#[derive(Debug, Error)]
pub enum ProtocolFailure {
    #[error("invalid Anthropic response: {0}")]
    Anthropic(AnthropicFailure),
    #[error("invalid Bedrock response: {0}")]
    Bedrock(BedrockFailure),
    #[error("invalid AWS event stream: {0}")]
    EventStream(#[source] aws_smithy_eventstream::error::Error),
    #[error("{source}")]
    RetryAfter {
        delay: std::time::Duration,
        #[source]
        source: Box<Self>,
    },
    #[error("invalid OpenRouter response: {0}")]
    OpenRouter(String),
    #[error("invalid JSON: {0}")]
    Decode(#[source] serde_json::Error),
    #[error(
        "buffered model response exceeded {} bytes",
        crate::http::MAX_BUFFERED_BYTES
    )]
    BufferedTooLarge,
    #[error("model response contained no choices")]
    NoChoices,
    #[error(
        "streaming was requested but the endpoint answered with {0}; write `stream: false` on this model for an endpoint that ignores `stream: true`"
    )]
    UnexpectedContentType(String),
    #[error("incomplete function call")]
    IncompleteToolCall,
    #[error("tool arguments for {name} must be a JSON string or object")]
    InvalidToolArguments { name: String },
    #[error("stream ended before [DONE] or a finish reason")]
    MissingTerminal,
    #[error(
        "model response stream exceeded {} bytes",
        crate::sse::MAX_STREAM_BYTES
    )]
    StreamTooLarge,
    #[error("invalid Responses event: {0}")]
    InvalidEvent(String),
    #[error("opaque reasoning model identity changed")]
    ContinuationMismatch,
    #[error("invalid event-stream UTF-8: {0}")]
    Utf8(#[source] std::str::Utf8Error),
}

#[derive(Clone, Copy, Debug)]
pub enum FailurePhase {
    BeforeSend,
    AwaitingHeaders,
    ReadingBody,
}

impl FailurePhase {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeSend => "before-send",
            Self::AwaitingHeaders => "awaiting-headers",
            Self::ReadingBody => "reading-body",
        }
    }
}

#[derive(Debug, Error)]
pub enum AwsAuthError {
    #[error("broker AWS login failed: {0}")]
    Refused(dekopon_broker_protocol::aws::AwsRefusal),
    #[error("could not reach the AWS signer: {0}")]
    Broker(#[source] Box<dekopon_broker_protocol::ClientError>),
    #[error("AWS credential resolution failed: {0}")]
    Credentials(String),
    #[error("AWS signing parameters: {0}")]
    SigningParameters(#[source] aws_sigv4::sign::v4::signing_params::BuildError),
    #[error("AWS request signing failed: {0}")]
    Signing(#[source] aws_sigv4::http_request::SigningError),
    #[error("invalid AWS signing header: {0}")]
    Header(#[source] http::header::InvalidHeaderValue),
}

impl AwsAuthError {
    pub fn is_temporary(&self) -> bool {
        use dekopon_broker_protocol::{
            ClientError, ERROR_BROKER_STOPPING, ERROR_BROKER_UNAVAILABLE, ERROR_CAPACITY_EXHAUSTED,
            ProtocolError, aws::AwsRefusal,
        };
        match self {
            Self::Refused(AwsRefusal::Timeout | AwsRefusal::Unavailable) => true,
            Self::Broker(error) => match error.as_ref() {
                ClientError::Remote { code, .. } => matches!(
                    code.as_str(),
                    ERROR_CAPACITY_EXHAUSTED | ERROR_BROKER_UNAVAILABLE | ERROR_BROKER_STOPPING
                ),
                ClientError::ConnectTimeout
                | ClientError::Protocol {
                    source: ProtocolError::Timeout | ProtocolError::Io { .. },
                    ..
                } => true,
                ClientError::SocketMetadata { .. } | ClientError::Connect { .. }
                    if error.is_absent_broker() =>
                {
                    true
                }
                ClientError::Connect { source } | ClientError::PeerCredentials { source } => {
                    matches!(
                        source.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::NotConnected
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::Interrupted
                    )
                }
                ClientError::SocketMetadata { .. }
                | ClientError::UnsafeSocket
                | ClientError::ServerIdentity { .. }
                | ClientError::Limits(_)
                | ClientError::Protocol { .. }
                | ClientError::SessionRefused(_)
                | ClientError::MalformedRefusal { .. }
                | ClientError::UnexpectedResponse => false,
            },
            Self::Refused(_)
            | Self::Credentials(_)
            | Self::SigningParameters(_)
            | Self::Signing(_)
            | Self::Header(_) => false,
        }
    }
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error(transparent)]
    Aws(#[from] AwsAuthError),
    #[error("{0}")]
    Credential(#[source] ChatGptError),
    #[error("{0}")]
    Provider(#[source] ProviderFailure),
}

#[derive(Debug, Error)]
#[error("{0}")]
pub struct RateLimitError(#[source] pub ProviderFailure);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_model_calls_name_the_call_and_keep_the_cause() {
        for (error, message, kind) in [
            (
                InferenceError::DeadlineExceeded,
                "model call deadline exceeded",
                "deadline-exceeded",
            ),
            (
                InferenceError::Cancelled,
                "model call interrupted by its caller",
                "cancelled",
            ),
        ] {
            assert_eq!(error.to_string(), message);
            assert_eq!(error.kind().as_str(), kind);
        }
    }

    #[test]
    fn provider_failure_display_omits_option_debug_wrappers() {
        let mut failure = ProviderFailure::new(401, "refused");
        assert_eq!(failure.to_string(), "HTTP 401: refused");
        failure.status = None;
        assert_eq!(failure.to_string(), "HTTP: refused");
    }

    #[test]
    fn a_logged_credential_refusal_keeps_no_part_of_a_long_reply() {
        let max = crate::model::MAX_ERROR_BODY_BYTES as usize;
        let detail = format!("lunch {}", "x".repeat(max - "lunch ".len()));
        let source = ChatGptError::TokenRefused {
            status: 500,
            retry_after: None,
            code: None,
            detail: detail.into(),
        };
        let error = InferenceError::Provider(ProviderFailure::credential(500, None, source));
        assert!(error.to_string().contains("lunch"));
        let logged = dekopon_core::cause_chain(&error);
        assert!(!logged.contains("lunch"), "{logged}");
        assert_eq!(
            logged,
            format!(
                "model request failed: HTTP 500: ChatGPT token endpoint returned HTTP 500: \
                 [{max} bytes of remote text]"
            )
        );
    }

    #[test]
    fn a_logged_provider_failure_keeps_its_status_and_not_the_providers_words() {
        let echoed = "Invalid 'messages[0].content': meet me at noon";
        let failures: [fn(ProviderFailure) -> InferenceError; 3] = [
            InferenceError::Provider,
            |failure| RateLimitError(failure).into(),
            |failure| AuthError::Provider(failure).into(),
        ];
        for (failure, wrapped) in failures.into_iter().zip([
            "model request failed",
            "model rate limited",
            "model authentication failed",
        ]) {
            let error = failure(ProviderFailure::new(400, echoed));
            assert!(error.to_string().contains("meet me at noon"));
            assert_eq!(
                dekopon_core::cause_chain(&error),
                format!("{wrapped}: HTTP 400: [46 bytes of remote text]")
            );
        }
        for echoed in ["lunch", "meet-me-at-noon", "rate_limit_exceeded"] {
            let error = InferenceError::Provider(ProviderFailure::new(429, echoed));
            assert_eq!(
                dekopon_core::cause_chain(&error),
                format!(
                    "model request failed: HTTP 429: [{} bytes of remote text]",
                    echoed.len()
                )
            );
        }
    }
}
