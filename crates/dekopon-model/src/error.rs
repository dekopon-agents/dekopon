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
    #[error("model turn deadline exceeded")]
    DeadlineExceeded,
    #[error("model turn interrupted by its caller")]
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
    pub fn upstream(&self) -> UpstreamFields<'_> {
        match self {
            Self::Provider(failure)
            | Self::Authentication(AuthError::Provider(failure))
            | Self::RateLimited(RateLimitError(failure)) => failure.upstream_fields(),
            Self::Authentication(AuthError::Aws(_) | AuthError::Credential(_))
            | Self::Transport(_)
            | Self::InvalidRequest(_)
            | Self::Protocol(_)
            | Self::Attachment(_)
            | Self::DeadlineExceeded
            | Self::Cancelled
            | Self::OverBudget(_)
            | Self::Unsaved(_) => UpstreamFields::default(),
        }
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
    pub phase: FailurePhase,
    pub code: Option<String>,
    pub request_id: Option<String>,
    pub retry_after: Option<std::time::Duration>,
    pub status: Option<u16>,
    /// The provider's own words, unless `source` wrote them.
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
        // A stream answers HTTP 200, so only the error's own code can say it was a login refusal.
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
    #[error("AWS credential resolution failed: {0}")]
    Credentials(String),
    #[error("AWS signing parameters: {0}")]
    SigningParameters(#[source] aws_sigv4::sign::v4::signing_params::BuildError),
    #[error("AWS request signing failed: {0}")]
    Signing(#[source] aws_sigv4::http_request::SigningError),
    #[error("invalid AWS signing header: {0}")]
    Header(#[source] http::header::InvalidHeaderValue),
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
    fn provider_failure_display_omits_option_debug_wrappers() {
        let mut failure = ProviderFailure::new(401, "refused");
        assert_eq!(failure.to_string(), "HTTP 401: refused");
        failure.status = None;
        assert_eq!(failure.to_string(), "HTTP: refused");
    }

    #[test]
    fn a_logged_credential_refusal_keeps_no_part_of_a_long_reply() {
        // The token endpoint's detail is already as long as a diagnostic may be, so the
        // failure's own prefix pushes the reply's tail past any copy cut to that length.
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
        // A one-word reply can be the person's own word echoed back.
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
