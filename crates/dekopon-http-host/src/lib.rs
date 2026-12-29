#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
pub mod asset;
mod aws;
mod body;
mod exchange;
pub use exchange::{ExchangeLogin, TokenExchange};
mod login;
mod signed_download;
mod stream;
#[cfg(feature = "native-test")]
pub mod test_transport;
mod usage;
mod vm_preconditions;
pub use body::{BodyRefused, BodyReserve};
pub use dekopon_core::HttpErrorCode as ErrorCode;
pub use login::{
    AskedLogin, AskedScope, HostLogin, HostLogins, LOGIN_CLOSED, LOGIN_UNBOUND, LoginRefusal,
    LoginRequest, SECRET_DENIED, SECRET_UNBOUND, UnusableLogin,
};
pub use signed_download::{Coverage, DownloadError, DownloadResponse, Window};
pub use stream::{
    CHUNK_BYTES, FilePart, Part, Representation, StreamedRequest, StreamedResponse, read_decoded,
};
pub use usage::{HttpUsage, UsageFormat};
pub use vm_preconditions::{VmLogin, VmLoginRefusal, vm_login_message};

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    error::Error as _,
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use body::BufferedBody;
use dekopon_capability::{
    ChatSlotValues, HostScope, HttpConstraints, HttpConstraintsError, PathSegment, SecretUseGrant,
    is_destination_scope, is_dns_hostname,
};
use dekopon_core::{
    MAX_FAILURE_MESSAGE_BYTES, ProviderFailureDetail, Redacted, SecretBytes, SecretSinkKind,
    SpanOutcome,
};
use reqwest::{
    Method, Url,
    header::{ACCEPT_ENCODING, AUTHORIZATION, HeaderMap, HeaderName, HeaderValue, USER_AGENT},
    redirect,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio::time::{Instant, timeout};
use tracing::Instrument as _;
use vm_preconditions::{VM_PRECONDITION_HEADER, VmPreconditions};

const DEFAULT_HTTPS_PORT: u16 = 443;
const CHATGPT_ACCOUNT_HEADER: &str = "chatgpt-account-id";
const EGRESS_PUSH_HEADER: &str = "x-dekopon-egress-push";
const EGRESS_RETURN_HEADER: &str = "x-dekopon-egress-return";
const MAX_ERROR_MESSAGE_BYTES: usize = 256;
const MAX_RESOLVED_ADDRESSES: usize = 16;
const REQUEST_ENCODING_OVERHEAD_BYTES: u64 = 128;

pub const DEFAULT_MAX_REQUESTS: u32 = 32;
pub const DEFAULT_MAX_REQUEST_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_MAX_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;
pub const DEFAULT_MAX_HEADERS: usize = 128;
pub const DEFAULT_MAX_HEADER_BYTES: usize = 64 * 1024;
pub const MAX_CREDENTIAL_BYTES: usize = 4096;
pub const MIN_CREDENTIAL_BYTES: usize = 16;
const _: () = assert!(MIN_CREDENTIAL_BYTES == 16);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Header {
    pub name: String,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub method: String,
    pub uri: String,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy)]
enum ResponseMetadata {
    Ordinary,
    SignedDownload,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestRefusal {
    Forbid,
    PolicyError,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum DenialCause {
    Rule,
    Host(String),
    UnboundLogin {
        host: String,
        asked: AskedScope,
    },
    OutsideLogin {
        login: AskedLogin,
        only_query: bool,
        asked: AskedScope,
    },
    ClosedLogin {
        asked: AskedScope,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequestDenial {
    method: String,
    path: String,
    cause: DenialCause,
    advice: String,
}

impl RequestDenial {
    fn new(request: &Request, cause: DenialCause, sent: SentSecrets<'_>) -> Self {
        let method = match Method::from_bytes(request.method.as_bytes()) {
            Ok(method) => denial_text(method.as_str(), sent),
            Err(_) => "[invalid method]".to_owned(),
        };
        let path = match Url::parse(&request.uri) {
            Ok(url) if matches!(url.scheme(), "http" | "https") => denial_text(url.path(), sent),
            Ok(_) => "[non-HTTP URL]".to_owned(),
            Err(error) => format!("[invalid URL: {error}]"),
        };
        Self {
            method,
            path,
            cause,
            advice: String::new(),
        }
    }

    pub fn detail(&self, way_on: &str) -> ProviderFailureDetail {
        let Self {
            method,
            path,
            cause,
            advice,
        } = self;
        let mut message = match cause {
            DenialCause::Rule => format!("a rule here refuses {method} {path}"),
            DenialCause::Host(reason) => format!("{method} {path}: {reason}"),
            DenialCause::OutsideLogin {
                login, only_query, ..
            } => {
                let query = if *only_query { " with a query" } else { "" };
                let outside = match login {
                    AskedLogin::Sends(secret) => secret.as_str(),
                    AskedLogin::SendsNothing => "what this command may send without a login",
                };
                return ProviderFailureDetail::new(
                    self.label(),
                    &format!("{method} {path}{query} is outside {outside}{way_on}"),
                );
            }
            DenialCause::UnboundLogin { host, .. } => {
                return ProviderFailureDetail::new(
                    self.label(),
                    &format!("{LOGIN_UNBOUND} for {host}{way_on}"),
                );
            }
            DenialCause::ClosedLogin { .. } => {
                return ProviderFailureDetail::new(
                    self.label(),
                    &format!("{LOGIN_CLOSED}{way_on}"),
                );
            }
        };
        if !advice.is_empty() {
            message.push('\n');
            message.push_str(advice);
        }
        ProviderFailureDetail::new(self.label(), &message)
    }

    #[must_use]
    pub fn unbound_login_host(&self) -> Option<&str> {
        match &self.cause {
            DenialCause::UnboundLogin { host, .. } => Some(host),
            DenialCause::Rule
            | DenialCause::Host(_)
            | DenialCause::OutsideLogin { .. }
            | DenialCause::ClosedLogin { .. } => None,
        }
    }

    #[must_use]
    pub fn outside_login(&self) -> Option<&AskedLogin> {
        match &self.cause {
            DenialCause::OutsideLogin { login, .. } => Some(login),
            DenialCause::Rule
            | DenialCause::Host(_)
            | DenialCause::UnboundLogin { .. }
            | DenialCause::ClosedLogin { .. } => None,
        }
    }

    #[must_use]
    pub fn asked_of_a_login(&self) -> Option<&AskedScope> {
        match &self.cause {
            DenialCause::UnboundLogin { asked, .. }
            | DenialCause::OutsideLogin { asked, .. }
            | DenialCause::ClosedLogin { asked } => Some(asked),
            DenialCause::Rule | DenialCause::Host(_) => None,
        }
    }

    const fn label(&self) -> &'static str {
        match self.cause {
            DenialCause::Rule | DenialCause::Host(_) | DenialCause::OutsideLogin { .. } => "denied",
            DenialCause::UnboundLogin { .. } => SECRET_UNBOUND,
            DenialCause::ClosedLogin { .. } => SECRET_DENIED,
        }
    }
}

fn denial_text(text: &str, sent: SentSecrets<'_>) -> String {
    let end = text.floor_char_boundary(MAX_FAILURE_MESSAGE_BYTES);
    for secret in sent.values() {
        let value = secret.expose();
        let scan = text.len().min(end.saturating_add(value.len()));
        if contains_bytes(&text.as_bytes()[..scan], value) {
            return dekopon_core::REDACTION_MARKER.to_owned();
        }
    }
    text[..end].to_owned()
}

fn traced_text<'a>(text: &'a str, sent: SentSecrets<'_>) -> Cow<'a, str> {
    if sent.within(text.as_bytes()) {
        return Cow::Borrowed(dekopon_core::REDACTION_MARKER);
    }
    dekopon_core::bounded_attribute(text)
}

fn traced_destination(uri: &str) -> (Option<String>, String) {
    let hosted = Url::parse(uri)
        .ok()
        .filter(|url| url.host_str().is_some_and(|host| !host.is_empty()));
    let Some(mut url) = hosted else {
        // `alice:password@host/a` parses with `alice` as its scheme, so without a host a login has
        // no reliable place except before an `@`.
        let url = uri.rsplit_once('@').map_or(uri, |(_login, rest)| rest);
        return (None, url.to_owned());
    };
    if (!url.username().is_empty() || url.password().is_some())
        && (url.set_username("").is_err() || url.set_password(None).is_err())
    {
        return (None, dekopon_core::REDACTION_MARKER.to_owned());
    }
    let address = url.host_str().map(|host| {
        let host = unbracketed_host(host);
        url.port_or_known_default().map_or_else(
            || canonical_host(host).into_owned(),
            |port| canonical_authority(host, port),
        )
    });
    (address, url.into())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PolicyViolation {
    Denied(Box<RequestDenial>),
    RedirectRefused,
    HostCallLimit {
        max_requests: Option<u32>,
    },
    InvalidHttpRequest,
    ByteLimit(Option<ByteLimitExceeded>),
    WriteResponseTooLarge {
        exceeded: ByteLimitExceeded,
        target: String,
    },
    Login(Box<UnusableLogin>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ByteLimitKey {
    MaxRequestBytes,
    MaxResponseBytes,
}

impl ByteLimitKey {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MaxRequestBytes => "maxRequestBytes",
            Self::MaxResponseBytes => "maxResponseBytes",
        }
    }

    const fn code(self) -> ErrorCode {
        match self {
            Self::MaxRequestBytes => ErrorCode::RequestTooLarge,
            Self::MaxResponseBytes => ErrorCode::ResponseTooLarge,
        }
    }

    const fn direction(self) -> &'static str {
        match self {
            Self::MaxRequestBytes => "request",
            Self::MaxResponseBytes => "response",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ByteLimitExceeded {
    pub key: ByteLimitKey,
    pub limit: u64,
    pub observed: u64,
}

impl fmt::Display for ByteLimitExceeded {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the grant allows {} bytes and the {} is at least {} bytes",
            self.limit,
            self.key.direction(),
            self.observed
        )
    }
}

impl PolicyViolation {
    #[must_use]
    pub const fn span_outcome(&self) -> SpanOutcome {
        match self {
            Self::Login(_) => SpanOutcome::Failed,
            Self::ByteLimit(_)
            | Self::WriteResponseTooLarge { .. }
            | Self::HostCallLimit { .. } => SpanOutcome::OverLimit,
            Self::Denied(_) | Self::RedirectRefused | Self::InvalidHttpRequest => {
                SpanOutcome::RefusedByPolicy
            }
        }
    }

    pub const fn label(&self) -> &'static str {
        match self {
            Self::Denied(denial) => denial.label(),
            Self::RedirectRefused => "redirect-refused",
            Self::HostCallLimit { .. } => "host-call-limit",
            Self::InvalidHttpRequest => "invalid-http-request",
            Self::ByteLimit(_) | Self::WriteResponseTooLarge { .. } => "byte-limit",
            Self::Login(failure) => failure.code,
        }
    }

    fn from_error(error: &HttpError, request: &Request, sent: SentSecrets<'_>) -> Option<Self> {
        let denied = |cause| {
            Some(Self::Denied(Box::new(RequestDenial::new(
                request, cause, sent,
            ))))
        };
        if let Some(login::RefusedLogin { refusal, asked }) = error.login.as_deref() {
            let asked = asked.clone();
            return match refusal.clone() {
                LoginRefusal::Unbound { host } => denied(DenialCause::UnboundLogin { host, asked }),
                LoginRefusal::Outside { login, only_query } => denied(DenialCause::OutsideLogin {
                    login,
                    only_query,
                    asked,
                }),
                LoginRefusal::Closed => denied(DenialCause::ClosedLogin { asked }),
                LoginRefusal::Failed(failure) => Some(Self::Login(Box::new(failure))),
            };
        }
        match error.code {
            ErrorCode::Denied => {
                let cause = match error.refusal {
                    Some(RequestRefusal::Forbid) => DenialCause::Rule,
                    Some(RequestRefusal::PolicyError) => {
                        DenialCause::Host("HTTP request policy evaluation failed".to_owned())
                    }
                    None => DenialCause::Host(denial_text(&error.message, sent)),
                };
                denied(cause)
            }
            ErrorCode::HostCallLimit => Some(Self::HostCallLimit {
                max_requests: error.request_limit,
            }),
            ErrorCode::InvalidMethod | ErrorCode::InvalidUri | ErrorCode::InvalidHeader => {
                Some(Self::InvalidHttpRequest)
            }
            ErrorCode::RequestTooLarge | ErrorCode::ResponseTooLarge => {
                Some(Self::ByteLimit(error.byte_limit))
            }
            ErrorCode::Dns
            | ErrorCode::Connect
            | ErrorCode::Tls
            | ErrorCode::Timeout
            | ErrorCode::Protocol
            | ErrorCode::Internal => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HttpError {
    pub code: ErrorCode,
    pub message: String,
    pub byte_limit: Option<ByteLimitExceeded>,
    body_refused: Option<BodyRefused>,
    request_limit: Option<u32>,
    transport_cause: Option<String>,
    refusal: Option<RequestRefusal>,
    login: Option<Box<login::RefusedLogin>>,
    // Set when `message` names where the request was going, which the console never prints.
    console_message: Option<&'static str>,
}

impl fmt::Display for HttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for HttpError {}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PlaintextHosts {
    hosts: Arc<BTreeSet<String>>,
}

impl PlaintextHosts {
    pub fn new<I>(entries: I) -> Result<Self, PlaintextHostError>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mut hosts = BTreeSet::new();
        for entry in entries {
            let entry = entry.as_ref().trim();
            if entry.is_empty() {
                return Err(PlaintextHostError::Empty);
            }
            let owned = || entry.to_owned();
            if entry.contains("://") {
                return Err(PlaintextHostError::Scheme { entry: owned() });
            }
            if entry.contains('*') {
                return Err(PlaintextHostError::Wildcard { entry: owned() });
            }
            if entry.contains('/') {
                return Err(PlaintextHostError::Path { entry: owned() });
            }
            if entry.contains(':') {
                return Err(PlaintextHostError::Port { entry: owned() });
            }
            if !is_bare_hostname(entry) {
                return Err(PlaintextHostError::InvalidHost { entry: owned() });
            }
            hosts.insert(entry.to_ascii_lowercase());
        }
        Ok(Self {
            hosts: Arc::new(hosts),
        })
    }

    #[must_use]
    pub fn contains(&self, host: &str) -> bool {
        self.hosts.contains(host.to_ascii_lowercase().as_str())
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hosts.is_empty()
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = &str> {
        self.hosts.iter().map(String::as_str)
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum PlaintextHostError {
    #[error("a plaintext host entry is empty")]
    Empty,
    #[error("plaintext host `{entry}` must be a bare hostname, without a scheme")]
    Scheme { entry: String },
    #[error("plaintext host `{entry}` must be a bare hostname, without a path")]
    Path { entry: String },
    #[error("plaintext host `{entry}` must carry no port: the port is irrelevant to this rule")]
    Port { entry: String },
    #[error("plaintext host `{entry}` must be an exact hostname: wildcards are not accepted")]
    Wildcard { entry: String },
    #[error("plaintext host `{entry}` is not a hostname")]
    InvalidHost { entry: String },
}

fn is_bare_hostname(entry: &str) -> bool {
    entry
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
        && !entry.starts_with(['-', '.'])
        && !entry.ends_with(['-', '.'])
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NonPublicHttpsAuthority {
    pub authority: String,
}

impl NonPublicHttpsAuthority {
    pub fn new(authority: &str) -> Result<Self, &'static str> {
        let url = Url::parse(&format!("https://{authority}"))
            .map_err(|_error| "authority must be a DNS hostname and explicit port")?;
        let host = url.host_str().ok_or("authority must have a hostname")?;
        if url.username() != ""
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !is_bare_hostname(host)
            || host.parse::<IpAddr>().is_ok()
            || !authority.eq_ignore_ascii_case(&format!(
                "{host}:{}",
                url.port_or_known_default().unwrap_or_default()
            ))
        {
            return Err("authority must be an exact DNS hostname and explicit port");
        }
        Ok(Self {
            authority: authority.to_ascii_lowercase(),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoopbackHttpsPin {
    #[cfg(feature = "native-test")]
    pub dns_names: Vec<String>,
    authority: String,
    address: SocketAddr,
    ca_pem: Vec<u8>,
}

impl LoopbackHttpsPin {
    pub fn new(
        authority: &str,
        address: SocketAddr,
        ca_pem: Vec<u8>,
    ) -> Result<Self, &'static str> {
        let target = NonPublicHttpsAuthority::new(authority)?;
        if !address.ip().is_loopback()
            || address.port().to_string() != authority.rsplit(':').next().unwrap_or("")
            || ca_pem.is_empty()
        {
            return Err("test pin requires an exact loopback HTTPS authority and CA");
        }
        Ok(Self {
            #[cfg(feature = "native-test")]
            dns_names: Vec::new(),
            authority: target.authority,
            address,
            ca_pem,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HttpHostCeilings {
    pub max_requests: u32,
    pub max_request_bytes: u64,
    pub max_response_bytes: u64,
    pub max_headers: usize,
    pub max_header_bytes: usize,
    pub plaintext_hosts: PlaintextHosts,
    pub extra_ca_bundles: Arc<Vec<Vec<u8>>>,
    pub host_ca_bundles: Arc<BTreeMap<String, Vec<u8>>>,
    pub non_public_https: Arc<Vec<NonPublicHttpsAuthority>>,
    pub loopback_https_pin: Option<LoopbackHttpsPin>,
}

impl HttpHostCeilings {
    fn with_roots(
        &self,
        mut builder: reqwest::ClientBuilder,
        authority: &str,
        pinned_ca: Option<&[u8]>,
    ) -> Result<reqwest::ClientBuilder, HttpError> {
        for pem in self
            .extra_ca_bundles
            .iter()
            .chain(self.host_ca_bundles.get(authority))
            .map(Vec::as_slice)
            .chain(pinned_ca)
        {
            for cert in reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|_error| http_error(ErrorCode::Denied, "invalid configured CA bundle"))?
            {
                builder = builder.add_root_certificate(cert);
            }
        }
        Ok(builder)
    }
}

impl Default for HttpHostCeilings {
    fn default() -> Self {
        Self {
            max_requests: DEFAULT_MAX_REQUESTS,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_headers: DEFAULT_MAX_HEADERS,
            max_header_bytes: DEFAULT_MAX_HEADER_BYTES,
            plaintext_hosts: PlaintextHosts::default(),
            extra_ca_bundles: Arc::new(Vec::new()),
            host_ca_bundles: Arc::default(),
            non_public_https: Arc::new(Vec::new()),
            loopback_https_pin: None,
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ConfigurationError {
    #[error("expected an exact HTTPS host or host:port")]
    InvalidAuthority,
    #[error("could not parse HTTPS authority: {reason}")]
    AuthorityParse { reason: String },
    #[error("HTTP host ceiling {field} must be greater than zero")]
    ZeroCeiling { field: &'static str },
    #[error("HTTP authorization is not exact: {source}")]
    InvalidGrant {
        #[source]
        source: HttpConstraintsError,
    },
    #[error("HTTP authorization exceeds native host ceilings")]
    GrantExceedsCeiling,
    #[error("HTTP execution deadline must be greater than zero")]
    ZeroTimeout,
    #[error("HTTP execution deadline is too large")]
    TimeoutOverflow,
    #[error("secret-use grant is invalid")]
    InvalidSecretGrant {
        #[source]
        source: dekopon_capability::SecretUseGrantError,
    },
    #[error("bound credential is invalid: {reason}")]
    InvalidCredential { reason: &'static str },
}

#[allow(
    clippy::map_err_ignore,
    reason = "Utf8Error carries the secret-derived invalid byte offset and valid prefix \
              length; the fixed structural refusal must not expose either"
)]
pub fn check_token_secret(secret: &[u8]) -> Result<&str, ConfigurationError> {
    let invalid = |reason| ConfigurationError::InvalidCredential { reason };
    let token = std::str::from_utf8(secret).map_err(|_| invalid("token secret must be UTF-8"))?;
    if token.len() < MIN_CREDENTIAL_BYTES {
        return Err(invalid("token secret is shorter than the 16-byte minimum"));
    }
    if token.len() > MAX_CREDENTIAL_BYTES
        || token
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(invalid(
            "token secret must be bounded and free of whitespace or controls",
        ));
    }
    Ok(token)
}

pub fn check_basic_secret(password: &[u8]) -> Result<(), ConfigurationError> {
    let invalid = |reason| ConfigurationError::InvalidCredential { reason };
    if password.len() < MIN_CREDENTIAL_BYTES {
        return Err(invalid("Basic secret is shorter than the 16-byte minimum"));
    }
    if password.len() > MAX_CREDENTIAL_BYTES
        || password.iter().any(|byte| matches!(byte, b'\r' | b'\n'))
    {
        return Err(invalid("Basic secret must be bounded and on one line"));
    }
    Ok(())
}

#[derive(Clone)]
pub struct BoundCredential {
    header_name: HeaderName,
    header_value: Redacted<String>,
    assertion: Option<HttpAssertion>,
    companion_header: Option<(HeaderName, Redacted<String>)>,
    destinations: Vec<String>,
    secret_binding: Option<SecretBindingIdentity>,
    vm_preconditions: Option<VmPreconditions>,
    egress_push: Option<EgressPushHeaders>,
    echo_values: Vec<SecretBytes>,
}

pub type AssertionIssuer = Arc<
    dyn Fn(&str, std::ops::Range<u64>, Option<[u8; 32]>) -> Option<Redacted<String>> + Send + Sync,
>;

pub type SiteIssuer = Arc<
    dyn Fn(String) -> futures_util::future::BoxFuture<'static, Result<SecretBytes, UnusableLogin>>
        + Send
        + Sync,
>;

#[derive(Clone)]
enum BearerIssuer {
    Control {
        issue: AssertionIssuer,
        exchange: Option<ExchangeLogin>,
    },
    Site(SiteIssuer),
}

#[derive(Clone)]
struct HttpAssertion {
    scope: AssertionScope,
    issuer: BearerIssuer,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AssertionScope {
    aws: Option<aws::Scope>,
    may_write: bool,
}

impl TryFrom<&SecretUseGrant> for AssertionScope {
    type Error = ConfigurationError;

    fn try_from(grant: &SecretUseGrant) -> Result<Self, ConfigurationError> {
        if grant.sink != SecretSinkKind::HttpBearer {
            return Err(ConfigurationError::InvalidCredential {
                reason: "an attested bearer requires an httpBearer sink",
            });
        }
        Ok(Self {
            aws: None,
            may_write: grant
                .allowed_methods
                .iter()
                .any(|method| !matches!(method.as_str(), "GET" | "HEAD")),
        })
    }
}

#[derive(Clone)]
pub struct EgressPushHeaders {
    pub every: Redacted<String>,
    pub exec: Redacted<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SecretBindingIdentity {
    grant: SecretUseGrant,
}

impl fmt::Debug for BoundCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BoundCredential")
            .field("header_name", &self.header_name)
            .field("header_value", &self.header_value)
            .field(
                "companion_header",
                &self
                    .companion_header
                    .as_ref()
                    .map(|(name, value)| (name, value)),
            )
            .field("destinations", &self.destinations)
            .field("secret_binding", &self.secret_binding.is_some())
            .field("egress_push", &self.egress_push.is_some())
            .field("echo_values", &self.echo_values)
            .finish()
    }
}

impl BoundCredential {
    pub fn bearer(
        scheme: &str,
        secret: Redacted<String>,
        destinations: Vec<String>,
    ) -> Result<Self, ConfigurationError> {
        let invalid = |reason| ConfigurationError::InvalidCredential { reason };
        if scheme.is_empty() || !scheme.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(invalid("scheme must be a printable ASCII token"));
        }
        {
            let value = secret.expose();
            if value.len() < MIN_CREDENTIAL_BYTES {
                return Err(invalid("secret is shorter than the 16-byte minimum"));
            }
            if value.len() > MAX_CREDENTIAL_BYTES {
                return Err(invalid("secret exceeds the credential byte limit"));
            }
            if !value.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err(invalid(
                    "secret contains whitespace, control, or non-ASCII bytes",
                ));
            }
        }
        if destinations.is_empty() {
            return Err(invalid("at least one destination is required"));
        }
        if HostScope::Exact
            .invalid_destinations(&destinations)
            .next()
            .is_some()
        {
            return Err(invalid(
                "destinations must be host or host:port authorities",
            ));
        }
        let echo_value = SecretBytes::new(secret.expose().as_bytes().to_vec());
        let header_value = Redacted::new(format!("{scheme} {}", secret.expose()));
        Ok(Self {
            header_name: AUTHORIZATION,
            header_value,
            assertion: None,
            companion_header: None,
            destinations,
            secret_binding: None,
            vm_preconditions: None,
            egress_push: None,
            echo_values: vec![echo_value],
        })
    }

    pub fn attested_bearer(
        grant: &SecretUseGrant,
        scope: AssertionScope,
        issue: AssertionIssuer,
        exchange: Option<ExchangeLogin>,
    ) -> Self {
        Self::signed_bearer(grant, scope, BearerIssuer::Control { issue, exchange })
    }

    pub fn site_bearer(
        grant: &SecretUseGrant,
        issue: SiteIssuer,
    ) -> Result<Self, ConfigurationError> {
        Ok(Self::signed_bearer(
            grant,
            AssertionScope::try_from(grant)?,
            BearerIssuer::Site(issue),
        ))
    }

    fn signed_bearer(grant: &SecretUseGrant, scope: AssertionScope, issuer: BearerIssuer) -> Self {
        Self {
            header_name: AUTHORIZATION,
            header_value: Redacted::new(String::new()),
            assertion: Some(HttpAssertion { scope, issuer }),
            companion_header: None,
            destinations: grant.allowed_hosts.clone(),
            secret_binding: Some(SecretBindingIdentity {
                grant: grant.clone(),
            }),
            vm_preconditions: None,
            egress_push: None,
            echo_values: Vec::new(),
        }
    }

    async fn authorize(
        &mut self,
        request: &mut PreparedRequest,
        remaining: Duration,
        ceilings: &HttpHostCeilings,
    ) -> Result<(), HttpError> {
        let Some(assertion) = &mut self.assertion else {
            let (name, value) = self.render()?;
            request.headers.insert(name, value);
            return Ok(());
        };
        let token = match &mut assertion.issuer {
            BearerIssuer::Site(issue) => {
                let origin = request.url.origin().ascii_serialization();
                timeout(
                    remaining,
                    dekopon_concurrency::wait("http.site_login", issue(origin)),
                )
                .await
                .map_err(|_elapsed| http_error(ErrorCode::Timeout, "site login timed out"))?
                .map_err(|failure| {
                    login::refused(LoginRefusal::Failed(failure), AskedScope::new(request))
                })?
            }
            BearerIssuer::Control { issue, exchange } => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_error| {
                        http_error(ErrorCode::Internal, "assertion clock is unavailable")
                    })?;
                let body_sha256 = (assertion.scope.aws.is_none() && !request.body.is_empty())
                    .then(|| Sha256::digest(&request.body).into());
                let audience = exchange.as_ref().map_or_else(
                    || request.url.origin().ascii_serialization(),
                    ExchangeLogin::audience,
                );
                let token = issue(
                    &audience,
                    now.as_secs()..now.saturating_add(remaining).as_secs(),
                    body_sha256,
                )
                .ok_or_else(|| {
                    http_error(ErrorCode::Denied, "could not issue an attested bearer")
                })?;
                let token = match exchange {
                    Some(exchange) => exchange.token(&token, request, ceilings, remaining).await?,
                    None => exchange::Login::Bearer(token),
                };
                match (&assertion.scope.aws, token) {
                    (Some(scope), exchange::Login::Role(credentials)) => {
                        return scope.inject(
                            request,
                            credentials.into_inner(),
                            &mut self.echo_values,
                            SystemTime::now(),
                        );
                    }
                    (None, exchange::Login::Bearer(token)) => {
                        SecretBytes::new(token.into_inner().into_bytes())
                    }
                    (Some(_), exchange::Login::Bearer(_)) | (None, exchange::Login::Role(_)) => {
                        return Err(http_error(
                            ErrorCode::Denied,
                            "credential exchange does not match the login sink",
                        ));
                    }
                }
            }
        };
        let text = std::str::from_utf8(token.expose()).map_err(|error| {
            tracing::debug!(%error, "invalid signed bearer");
            http_error(ErrorCode::Internal, "could not render a signed bearer")
        })?;
        self.header_value = Redacted::new(format!("Bearer {text}"));
        self.echo_values.push(token);
        let (name, value) = self.render()?;
        request.headers.insert(name, value);
        Ok(())
    }

    pub fn with_chatgpt_account(mut self, account_id: &str) -> Result<Self, ConfigurationError> {
        let invalid = |reason| ConfigurationError::InvalidCredential { reason };
        if self
            .secret_binding
            .as_ref()
            .is_none_or(|identity| identity.grant.sink != SecretSinkKind::HttpBearer)
        {
            return Err(invalid(
                "a ChatGPT account accompanies only a secret-bound Bearer credential",
            ));
        }
        if account_id.is_empty()
            || account_id.len() > MAX_CREDENTIAL_BYTES
            || !account_id.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(invalid(
                "ChatGPT account identifier must be a printable ASCII token",
            ));
        }
        self.companion_header = Some((
            HeaderName::from_static(CHATGPT_ACCOUNT_HEADER),
            Redacted::new(account_id.to_owned()),
        ));
        Ok(self)
    }

    pub fn secret_bearer(
        secret: SecretBytes,
        grant: &SecretUseGrant,
    ) -> Result<Self, ConfigurationError> {
        Self::secret_token(SecretSinkKind::HttpBearer, "Bearer ", secret, grant)
    }

    pub fn secret_bot(
        secret: SecretBytes,
        grant: &SecretUseGrant,
    ) -> Result<Self, ConfigurationError> {
        Self::secret_token(SecretSinkKind::HttpBot, "Bot ", secret, grant)
    }

    pub fn secret_header(
        secret: SecretBytes,
        grant: &SecretUseGrant,
    ) -> Result<Self, ConfigurationError> {
        let header_name = grant
            .header
            .as_deref()
            .and_then(|name| name.parse().ok())
            .ok_or(ConfigurationError::InvalidCredential {
                reason: "header secret use requires a valid header name",
            })?;
        Ok(Self {
            header_name,
            ..Self::secret_token(SecretSinkKind::HttpHeader, "", secret, grant)?
        })
    }

    fn secret_token(
        sink: SecretSinkKind,
        prefix: &str,
        secret: SecretBytes,
        grant: &SecretUseGrant,
    ) -> Result<Self, ConfigurationError> {
        if grant.sink != sink || grant.basic_username.is_some() {
            return Err(ConfigurationError::InvalidCredential {
                reason: "token material does not match the secret-use sink",
            });
        }
        let rendered = format!("{prefix}{}", check_token_secret(secret.expose())?);
        Ok(Self {
            header_name: AUTHORIZATION,
            header_value: Redacted::new(rendered),
            assertion: None,
            companion_header: None,
            destinations: grant.allowed_hosts.clone(),
            vm_preconditions: None,
            egress_push: None,
            secret_binding: Some(SecretBindingIdentity {
                grant: grant.clone(),
            }),
            echo_values: vec![secret],
        })
    }

    pub fn secret_basic(
        password: SecretBytes,
        grant: &SecretUseGrant,
    ) -> Result<Self, ConfigurationError> {
        let Some(username) = grant.basic_username.as_deref() else {
            return Err(ConfigurationError::InvalidCredential {
                reason: "Basic secret use requires a fixed username",
            });
        };
        check_basic_secret(password.expose())?;
        if grant.sink != SecretSinkKind::HttpBasic
            || username.is_empty()
            || username.contains(':')
            || username.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(ConfigurationError::InvalidCredential {
                reason: "Basic credential fields are structurally invalid",
            });
        }
        let mut pair = Vec::with_capacity(username.len() + 1 + password.expose().len());
        pair.extend_from_slice(username.as_bytes());
        pair.push(b':');
        pair.extend_from_slice(password.expose());
        let encoded = STANDARD.encode(&pair);
        let rendered = format!("Basic {encoded}");
        Ok(Self {
            header_name: AUTHORIZATION,
            header_value: Redacted::new(rendered),
            assertion: None,
            companion_header: None,
            destinations: grant.allowed_hosts.clone(),
            vm_preconditions: None,
            egress_push: None,
            secret_binding: Some(SecretBindingIdentity {
                grant: grant.clone(),
            }),
            echo_values: vec![password, SecretBytes::new(encoded.into_bytes())],
        })
    }

    #[must_use]
    pub fn destinations(&self) -> &[String] {
        &self.destinations
    }

    #[must_use]
    pub fn covers(&self, allowed_host: &str) -> bool {
        destinations_cover(&self.destinations, allowed_host)
    }

    fn matches(&self, host: &str, port: u16, scheme: &str) -> bool {
        let matches = match self.assertion.as_ref().map(|assertion| &assertion.issuer) {
            Some(BearerIssuer::Site(_)) if !self.pushes_egress() => authority_matches,
            Some(BearerIssuer::Site(_) | BearerIssuer::Control { .. }) | None => {
                exact_authority_matches
            }
        };
        self.destinations
            .iter()
            .any(|destination| matches(destination, host, port, scheme))
    }

    pub fn with_egress_push(
        mut self,
        headers: EgressPushHeaders,
        pushed_secrets: Vec<SecretBytes>,
    ) -> Result<Self, ConfigurationError> {
        if self.secret_binding.is_none() {
            return Err(ConfigurationError::InvalidCredential {
                reason: "an egress push rides only a secret-bound credential",
            });
        }
        for value in [&headers.every, &headers.exec] {
            let value = value.expose();
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err(ConfigurationError::InvalidCredential {
                    reason: "an egress push must be a printable ASCII token",
                });
            }
        }
        self.echo_values.extend(pushed_secrets);
        self.echo_values.extend(
            [&headers.every, &headers.exec]
                .map(|value| SecretBytes::new(value.expose().as_bytes().to_vec())),
        );
        self.egress_push = Some(headers);
        Ok(self)
    }

    #[must_use]
    pub fn matches_secret_grant(&self, grant: Option<&SecretUseGrant>) -> bool {
        self.secret_binding.as_ref().map(|identity| &identity.grant) == grant
    }

    fn echo_values(&self) -> impl Iterator<Item = &SecretBytes> {
        self.echo_values.iter().chain(
            self.vm_preconditions
                .iter()
                .flat_map(VmPreconditions::echo_values),
        )
    }

    fn render(&self) -> Result<(HeaderName, HeaderValue), HttpError> {
        #[allow(
            clippy::map_err_ignore,
            reason = "`InvalidHeaderValue` reports only that parsing failed, and `bearer` already \
                      restricted these bytes to ASCII graphic; nothing derived from a credential \
                      value may be reported anyway"
        )]
        let mut value = HeaderValue::from_str(self.header_value.expose())
            .map_err(|_| http_error(ErrorCode::Internal, "credential could not be rendered"))?;
        value.set_sensitive(true);
        Ok((self.header_name.clone(), value))
    }

    fn pushes_egress(&self) -> bool {
        self.egress_push.is_some()
    }

    fn render_egress_push(
        &self,
        request: &PreparedRequest,
    ) -> Option<Result<HeaderValue, HttpError>> {
        let push = self.egress_push.as_ref()?;
        let value = if is_vm_exec(request) {
            &push.exec
        } else {
            &push.every
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "`InvalidHeaderValue` reports only that parsing failed, and the constructor \
                      already restricted these bytes to ASCII graphic; nothing derived from a \
                      pushed secret may be reported anyway"
        )]
        let rendered = HeaderValue::from_str(value.expose())
            .map_err(|_| http_error(ErrorCode::Internal, "egress push could not be rendered"));
        Some(rendered.map(|mut rendered| {
            rendered.set_sensitive(true);
            rendered
        }))
    }

    fn render_companion(&self) -> Option<Result<(HeaderName, HeaderValue), HttpError>> {
        let (name, value) = self.companion_header.as_ref()?;
        #[allow(
            clippy::map_err_ignore,
            reason = "`InvalidHeaderValue` reports only that parsing failed, and the constructor \
                      already restricted these bytes to ASCII graphic; nothing derived from a \
                      credential value may be reported anyway"
        )]
        let rendered = HeaderValue::from_str(value.expose())
            .map_err(|_| http_error(ErrorCode::Internal, "credential could not be rendered"));
        Some(rendered.map(|mut rendered| {
            rendered.set_sensitive(true);
            (name.clone(), rendered)
        }))
    }
}

#[derive(Clone, Copy)]
struct SentSecrets<'a> {
    credential: Option<&'a BoundCredential>,
    earlier: &'a [SecretBytes],
}

impl<'a> SentSecrets<'a> {
    fn values(self) -> impl Iterator<Item = &'a SecretBytes> {
        self.credential
            .into_iter()
            .flat_map(BoundCredential::echo_values)
            .chain(self.earlier)
    }

    fn within(self, bytes: &[u8]) -> bool {
        self.values()
            .any(|secret| contains_bytes(bytes, secret.expose()))
    }

    fn scan_stream_chunk(
        self,
        window: &mut Vec<u8>,
        bytes: &[u8],
        overlap: usize,
    ) -> Option<usize> {
        window.extend_from_slice(bytes);
        (!self.within(window)).then(|| window.len() - window.len().min(overlap))
    }

    fn overlap(self) -> usize {
        self.values()
            .map(|secret| secret.expose().len().saturating_sub(1))
            .max()
            .unwrap_or(0)
    }

    fn echoed_by(self, response: &Response) -> bool {
        self.within(&response.body)
            || response
                .headers
                .iter()
                .any(|header| self.within(header.name.as_bytes()) || self.within(&header.value))
    }
}

#[must_use]
pub fn destinations_cover(destinations: &[String], allowed_host: &str) -> bool {
    let allowed = allowed_host.trim().to_ascii_lowercase();
    destinations
        .iter()
        .any(|destination| destination.trim().to_ascii_lowercase() == allowed)
}

#[derive(Clone, Debug)]
pub struct EgressReturnCapture {
    pub call: usize,
    pub value: SecretBytes,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HttpCallEvidence {
    pub method: String,
    pub authority: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    pub request_bytes: u64,
    pub response_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_session: Option<dekopon_core::VmSession>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub credential_injected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<HttpUsage>,
}

impl HttpCallEvidence {
    #[must_use]
    pub fn is_write(&self) -> bool {
        !matches!(self.method.as_str(), "GET" | "HEAD")
    }

    #[must_use]
    pub fn write_target(&self) -> Option<String> {
        self.is_write().then(|| {
            let host = self
                .authority
                .strip_suffix(":443")
                .unwrap_or(&self.authority);
            format!("{} to {host}", self.method)
        })
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

fn contains_bytes(bytes: &[u8], value: &[u8]) -> bool {
    !value.is_empty() && bytes.windows(value.len()).any(|window| window == value)
}

fn secret_raw_path_is_ambiguous(uri: &str, assertion: Option<&AssertionScope>) -> bool {
    let Some((_, authority_and_path)) = uri.split_once("://") else {
        return true;
    };
    if authority_and_path.contains('\\') {
        return true;
    }
    let raw_path = authority_and_path
        .find('/')
        .map_or("/", |index| &authority_and_path[index..]);
    let raw_path = raw_path.split_once('?').map_or(raw_path, |(path, _)| path);
    let raw_path = raw_path.split_once('#').map_or(raw_path, |(path, _)| path);
    let aws = assertion.is_some_and(|scope| scope.aws.is_some());
    raw_path
        .split('%')
        .skip(1)
        .any(|rest| !aws || !rest.starts_with("20"))
        || raw_path.contains("//")
        || raw_path
            .split('/')
            .skip(1)
            .any(|segment| matches!(segment, "." | ".."))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HttpRequestFacts {
    pub method: String,
    pub host: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, Vec<u8>)>,
    pub body: Option<Vec<u8>>,
    pub content_type: Option<String>,
}

pub type RequestAuthorizer =
    std::sync::Arc<dyn Fn(HttpRequestFacts) -> Result<(), RequestRefusal> + Send + Sync>;

pub struct BufferedHttpClient {
    grant: Option<HttpConstraints>,
    request_authorizer: Option<RequestAuthorizer>,
    body_reserve: Option<BodyReserve>,
    secret_grant: Option<SecretUseGrant>,
    credential: Option<BoundCredential>,
    logins: Option<HostLogins>,
    // A server that heard one login can still echo it after a later request picked another.
    earlier_logins: Vec<SecretBytes>,
    slots: ChatSlotValues,
    ceilings: HttpHostCeilings,
    timeout: Duration,
    deadline: Instant,
    calls: u32,
    secret_injections: BTreeMap<String, u32>,
    last_outcome: Option<SpanOutcome>,
    policy_violation: Option<PolicyViolation>,
    asset_over_budget: bool,
    spool_failure: Option<SpanOutcome>,
    evidence: Vec<HttpCallEvidence>,
    // The address a templated request asked for, until its span records that or the rebuilt one.
    asked_url: Option<String>,
    usage_format: Option<UsageFormat>,
    egress_returns: Vec<EgressReturnCapture>,
    resolved: HashMap<String, Vec<SocketAddr>>,
    pinned_client: Option<PinnedClient>,
    #[cfg(feature = "native-test")]
    test_transport: Option<test_transport::Transport>,
    #[cfg(test)]
    signed_download_destination: Option<signed_download::Destination>,
    #[cfg(test)]
    resolver_answer: Option<Vec<SocketAddr>>,
}

impl std::fmt::Debug for BufferedHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufferedHttpClient").finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct PinnedClient {
    authority: String,
    addresses: Vec<SocketAddr>,
    client: reqwest::Client,
}

impl BufferedHttpClient {
    pub fn disabled(
        ceilings: HttpHostCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        validate_configuration(None, &ceilings, timeout)?;
        Self::new(None, None, None, ceilings, timeout)
    }

    pub fn authorized(
        grant: HttpConstraints,
        ceilings: HttpHostCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        validate_configuration(Some(&grant), &ceilings, timeout)?;
        Self::new(Some(grant), None, None, ceilings, timeout)
    }

    pub fn authorized_with_credential(
        grant: HttpConstraints,
        credential: Option<BoundCredential>,
        ceilings: HttpHostCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        validate_configuration(Some(&grant), &ceilings, timeout)?;
        if credential
            .as_ref()
            .is_some_and(|credential| !credential.matches_secret_grant(None))
        {
            return Err(ConfigurationError::InvalidCredential {
                reason: "DRN-bound credential requires an authorization-bound secret grant",
            });
        }
        Self::new(Some(grant), None, credential, ceilings, timeout)
    }

    pub fn authorized_with_secret_credential(
        grant: HttpConstraints,
        secret_grant: SecretUseGrant,
        credential: BoundCredential,
        ceilings: HttpHostCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        validate_configuration(Some(&grant), &ceilings, timeout)?;
        secret_grant
            .validate()
            .map_err(|source| ConfigurationError::InvalidSecretGrant { source })?;
        if !credential.matches_secret_grant(Some(&secret_grant)) {
            return Err(ConfigurationError::InvalidCredential {
                reason: "resolved credential does not match the authorization-bound secret grant",
            });
        }
        Self::new(
            Some(grant),
            Some(secret_grant),
            Some(credential),
            ceilings,
            timeout,
        )
    }

    fn new(
        grant: Option<HttpConstraints>,
        secret_grant: Option<SecretUseGrant>,
        credential: Option<BoundCredential>,
        ceilings: HttpHostCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(ConfigurationError::TimeoutOverflow)?;
        Ok(Self {
            grant,
            request_authorizer: None,
            body_reserve: None,
            secret_grant,
            credential,
            logins: None,
            earlier_logins: Vec::new(),
            slots: ChatSlotValues::default(),
            ceilings,
            timeout,
            deadline,
            calls: 0,
            secret_injections: BTreeMap::new(),
            last_outcome: None,
            policy_violation: None,
            asset_over_budget: false,
            spool_failure: None,
            evidence: Vec::new(),
            asked_url: None,
            usage_format: None,
            egress_returns: Vec::new(),
            resolved: HashMap::new(),
            pinned_client: None,
            #[cfg(feature = "native-test")]
            test_transport: None,
            #[cfg(test)]
            signed_download_destination: None,
            #[cfg(test)]
            resolver_answer: None,
        })
    }

    #[must_use]
    pub fn with_chat_slots(mut self, slots: ChatSlotValues) -> Self {
        self.slots = slots;
        self
    }

    #[cfg(feature = "native-test")]
    pub fn with_test_transport(mut self, transport: test_transport::Transport) -> Self {
        self.test_transport = Some(transport);
        self
    }

    pub fn with_request_authorizer(mut self, authorizer: RequestAuthorizer) -> Self {
        self.request_authorizer = Some(authorizer);
        self
    }

    pub fn set_body_reserve(&mut self, reserve: BodyReserve) {
        self.body_reserve = Some(reserve);
    }

    pub fn set_usage_format(&mut self, format: UsageFormat) {
        self.usage_format = Some(format);
    }

    pub fn asset_over_budget(&self) -> bool {
        self.asset_over_budget
    }

    pub fn asset_spool_failed(&self) -> bool {
        self.spool_failure.is_some()
    }

    pub fn last_outcome(&self) -> Option<SpanOutcome> {
        self.last_outcome
    }

    pub fn policy_violation(&self) -> Option<&PolicyViolation> {
        self.policy_violation.as_ref()
    }

    pub fn take_policy_violation(&mut self, stderr: &str) -> Option<PolicyViolation> {
        let mut violation = self.policy_violation.take()?;
        if let PolicyViolation::Denied(denial) = &mut violation {
            denial.advice = denial_text(stderr.trim_end_matches(['\r', '\n']), self.sent_secrets());
        }
        Some(violation)
    }

    pub fn take_egress_returns(&mut self) -> Vec<EgressReturnCapture> {
        std::mem::take(&mut self.egress_returns)
    }

    pub fn into_evidence(self) -> Vec<HttpCallEvidence> {
        self.evidence
    }

    pub async fn send(&mut self, mut request: Request) -> Result<Response, HttpError> {
        let span = self.open_request_span(&request);
        let evidence_index = self.evidence.len();
        // This must use instrument, not enter: holding an entered guard across these awaits would
        // leave the span current on whatever thread happens to poll unrelated tasks.
        let mut in_flight = InFlight::armed(&span);
        let result = self
            .send_with_metadata(&mut request, ResponseMetadata::Ordinary)
            .instrument(span.clone())
            .await;

        self.record_request(&span, evidence_index, &request, &result);
        in_flight.settle();
        result
    }

    fn open_request_span(&mut self, request: &Request) -> tracing::Span {
        self.last_outcome = Some(SpanOutcome::OutcomeUnknown);
        self.spool_failure = None;
        let span = tracing::info_span!(
            "http.request",
            otel.kind = "client",
            "http.request.method" = tracing::field::Empty,
            "server.address" = tracing::field::Empty,
            "http.response.status_code" = tracing::field::Empty,
            "dekopon.http.request.accounted_bytes" = tracing::field::Empty,
            "dekopon.http.response.accounted_bytes" = tracing::field::Empty,
            "error.code" = tracing::field::Empty,
            "error.message" = tracing::field::Empty,
            "dekopon.http.byte_limit.key" = tracing::field::Empty,
            "dekopon.http.byte_limit.bytes" = tracing::field::Empty,
            "url.full" = tracing::field::Empty,
            error.type = tracing::field::Empty,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        let sent = self.sent_secrets();
        let (address, url) = traced_destination(&request.uri);
        span.record("http.request.method", &*traced_text(&request.method, sent));
        if let Some(address) = address {
            span.record("server.address", &*traced_text(&address, sent));
        }
        // The exporter keeps every value recorded for a field, so a request a template may still
        // rebuild waits for its final address, and one whose login is picked by host waits for the
        // key that address must not show.
        if self.logins.is_some()
            || self
                .grant
                .as_ref()
                .is_some_and(|grant| !grant.request_templates.is_empty())
        {
            self.asked_url = Some(url);
        } else {
            self.asked_url = None;
            self.record_asked_url(&span, Some(url));
        }
        span
    }

    fn record_asked_url(&self, span: &tracing::Span, url: Option<String>) {
        if let Some(url) = url {
            span.record("url.full", &*traced_text(&url, self.sent_secrets()));
        }
    }

    fn record_request<T>(
        &mut self,
        span: &tracing::Span,
        evidence_index: usize,
        request: &Request,
        result: &Result<T, HttpError>,
    ) {
        let failure = result.as_ref().err();
        let violation = failure
            .and_then(|error| PolicyViolation::from_error(error, request, self.sent_secrets()));
        let outcome = match result {
            Ok(_) => "succeeded",
            Err(_) => violation.as_ref().map_or("failed", PolicyViolation::label),
        };
        let byte_limit = failure.and_then(|error| error.byte_limit);
        let asked_url = self.asked_url.take();
        self.record_asked_url(span, asked_url);
        span.in_scope(|| {
            let evidence = self.evidence.get(evidence_index);
            if let Some(evidence) = evidence {
                span.record(
                    "dekopon.http.request.accounted_bytes",
                    evidence.request_bytes,
                );
                span.record(
                    "dekopon.http.response.accounted_bytes",
                    evidence.response_bytes,
                );
                if let Some(status) = evidence.status {
                    span.record("http.response.status_code", status);
                }
            }
            if let Some(error) = failure {
                span.record("error.code", tracing::field::debug(error.code));
                span.record(
                    "error.message",
                    &*traced_text(&error.message, self.sent_secrets()),
                );
            }
            if let Some(exceeded) = byte_limit {
                span.record("dekopon.http.byte_limit.key", exceeded.key.as_str());
                span.record("dekopon.http.byte_limit.bytes", exceeded.limit);
            }
            let stopped = failure.map(|error| {
                let step = match &violation {
                    Some(violation) => violation.span_outcome(),
                    None if error.code == ErrorCode::Timeout => SpanOutcome::TimedOut,
                    None if error.body_refused.is_some() => SpanOutcome::OverLimit,
                    None => self.spool_failure.unwrap_or(SpanOutcome::Failed),
                };
                (step, if step == SpanOutcome::TimedOut { "timeout" } else { outcome })
            });
            self.last_outcome = Some(record_http_outcome(span, evidence, stopped));

            tracing::info!(
                target: "dekopon_http_host::audit",
                {
                    audit.event = "accounting.http.request",
                    "http.response.status_code" = evidence.and_then(|evidence| evidence.status),
                    "dekopon.http.request.accounted_bytes" =
                        evidence.map(|evidence| evidence.request_bytes),
                    "dekopon.http.response.accounted_bytes" =
                        evidence.map(|evidence| evidence.response_bytes),
                    "error.code" = failure.map(|error| tracing::field::debug(error.code)),
                    "error.cause" = failure.and_then(|error| error.transport_cause.as_deref()),
                    "error.message" = failure
                        .map(|error| error.console_message.unwrap_or(&error.message)),
                    "dekopon.http.byte_limit.key" = byte_limit.map(|exceeded| exceeded.key.as_str()),
                    "dekopon.http.byte_limit.bytes" = byte_limit.map(|exceeded| exceeded.limit),
                    outcome = outcome,
                },
                "accounting.http.request"
            );
        });

        if let Some(violation) = violation {
            self.policy_violation = Some(
                if let PolicyViolation::ByteLimit(Some(exceeded)) = violation
                    && exceeded.key == ByteLimitKey::MaxResponseBytes
                    && let Some(target) = self
                        .evidence
                        .get(evidence_index)
                        .and_then(HttpCallEvidence::write_target)
                {
                    PolicyViolation::WriteResponseTooLarge { exceeded, target }
                } else {
                    violation
                },
            );
        }
    }

    async fn authorize_request(
        &mut self,
        request: &mut Request,
        streamed: Option<stream::RequestLengths>,
    ) -> Result<(PreparedRequest, HttpConstraints, usize), HttpError> {
        let Some(grant) = self.grant.clone() else {
            return Err(http_error(
                ErrorCode::Denied,
                "this invocation has no HTTP authorization",
            ));
        };
        if self.calls >= grant.max_requests {
            return Err(HttpError {
                request_limit: Some(grant.max_requests),
                ..http_error(
                    ErrorCode::HostCallLimit,
                    "the authorized HTTP request limit is exhausted",
                )
            });
        }
        self.calls = self.calls.saturating_add(1);
        // Each request gets the whole timeout: a provider parked on its stdin has done no work.
        self.deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| http_error(ErrorCode::Internal, "request deadline overflowed"))?;

        self.forget_picked_login();
        #[cfg(feature = "native-test")]
        let guest = request.clone();
        let mut prepared = self.prepare(request, &grant, streamed).await?;
        #[cfg(feature = "native-test")]
        if let Some(transport) = &self.test_transport {
            transport.guest(guest);
        }
        // Credential injection happens strictly after every guest-facing check, and its binding is
        // narrower than the grant and fails closed: an allowed-but-unbound destination is refused
        // rather than sent unauthenticated.
        if let Some(secret) = &self.secret_grant
            && self
                .secret_injections
                .get(&secret.binding_id)
                .is_some_and(|spent| *spent >= secret.max_injections)
        {
            return Err(http_error(
                ErrorCode::HostCallLimit,
                "the authorized secret injection limit is exhausted",
            ));
        }
        // Evidence is pushed before the credential decision so a binding refusal still leaves an
        // accounted, status-less record rather than a silent gap.
        let evidence_index = self.evidence.len();
        self.evidence.push(HttpCallEvidence {
            method: prepared.method.as_str().to_owned(),
            authority: prepared.authority.clone(),
            status: None,
            request_bytes: prepared.request_bytes,
            response_bytes: 0,
            upstream_request_id: None,
            vm_session: None,
            credential_injected: false,
            usage: None,
        });
        if grant.propagate_trace
            && let Some(context) = dekopon_telemetry::current_trace_context()
        {
            let value = format!(
                "00-{:032x}-{:016x}-{:02x}",
                u128::from_be_bytes(context.trace_id),
                u64::from_be_bytes(context.span_id),
                context.flags,
            );
            let header = HeaderValue::from_str(&value).map_err(|_error| {
                http_error(ErrorCode::Internal, "trace context could not be rendered")
            })?;
            prepared.headers.insert("traceparent", header);
        }

        if let Some(credential) = self.credential.as_mut() {
            let port = prepared
                .url
                .port_or_known_default()
                .unwrap_or(DEFAULT_HTTPS_PORT);
            if !credential.matches(&prepared.host, port, prepared.url.scheme()) {
                return Err(http_error(
                    ErrorCode::Denied,
                    "destination is outside this credential's binding",
                ));
            }
            if let Some(companion) = credential.render_companion() {
                let (name, value) = companion?;
                prepared.headers.insert(name, value);
            }
            if let Some(push) = credential.render_egress_push(&prepared) {
                prepared
                    .headers
                    .insert(HeaderName::from_static(EGRESS_PUSH_HEADER), push?);
            }
            credential.inject_preconditions(&mut prepared)?;
            credential
                .authorize(
                    &mut prepared,
                    self.deadline.saturating_duration_since(Instant::now()),
                    &self.ceilings,
                )
                .await?;
            self.evidence[evidence_index].credential_injected = true;
            if let Some(grant) = &self.secret_grant {
                let spent = self
                    .secret_injections
                    .entry(grant.binding_id.clone())
                    .or_default();
                *spent = spent.saturating_add(1);
            }
        }

        Ok((prepared, grant, evidence_index))
    }

    async fn send_with_metadata(
        &mut self,
        request: &mut Request,
        metadata: ResponseMetadata,
    ) -> Result<Response, HttpError> {
        let (prepared, grant, evidence_index) = self.authorize_request(request, None).await?;
        match metadata {
            ResponseMetadata::SignedDownload if self.credential.is_none() => {
                return Err(http_error(
                    ErrorCode::Denied,
                    "a signed download needs a login",
                ));
            }
            ResponseMetadata::SignedDownload | ResponseMetadata::Ordinary => {}
        }
        let response = self
            .execute(prepared, &grant, evidence_index, metadata)
            .await?;
        match metadata {
            ResponseMetadata::Ordinary => {
                self.evidence[evidence_index].usage = self.usage_format.and_then(|format| {
                    format.read(serde_json::Deserializer::from_slice(&response.body))
                });
            }
            ResponseMetadata::SignedDownload => {}
        }
        Ok(response)
    }

    async fn prepare(
        &mut self,
        request: &mut Request,
        grant: &HttpConstraints,
        streamed: Option<stream::RequestLengths>,
    ) -> Result<PreparedRequest, HttpError> {
        let mut asked_url = self.asked_url.take();
        let prepared = RequestRules {
            grant,
            secret: self.secret_grant.as_ref(),
            logins: self.logins.as_ref().map_or(&[], HostLogins::grants),
            assertion: self.assertion_scope(),
            slots: &self.slots,
            ceilings: &self.ceilings,
            authorizer: self.request_authorizer.as_ref(),
        }
        .prepare(request, streamed, &mut asked_url);
        let settled = match prepared {
            Ok(prepared) => self
                .settle_login(&request.uri, &prepared, streamed.is_some())
                .await
                .map(|()| prepared),
            Err(error) => Err(error),
        };
        self.record_asked_url(&tracing::Span::current(), asked_url);
        let mut prepared = settled?;

        #[cfg(feature = "native-test")]
        if let Some(transport) = &self.test_transport {
            if streamed.is_some() {
                return Err(http_error(
                    ErrorCode::Denied,
                    "streamed requests have no test script",
                ));
            }
            transport.admit(&prepared.url)?;
            return Ok(prepared);
        }
        let PreparedRequest {
            url,
            host,
            authority,
            ..
        } = &prepared;

        // DNS resolution is cached for this context's lifetime, but every cached address is still
        // validated on each call, so caching narrows latency, not what may be reached.
        let answer = if let Some(answer) = self.resolved.get(authority) {
            answer.clone()
        } else {
            let remaining = self.remaining()?;
            #[allow(
                clippy::map_err_ignore,
                reason = "`tokio::time::error::Elapsed` carries only \"deadline has elapsed\", which \
                          the Timeout message already states"
            )]
            let answer = if let Some(pin) = self
                .ceilings
                .loopback_https_pin
                .as_ref()
                .filter(|pin| pin.authority == *authority && url.scheme() == "https")
            {
                vec![pin.address]
            } else {
                timeout(
                    remaining,
                    dekopon_concurrency::wait(
                        "http.dns",
                        self.resolve(
                            host,
                            url.port_or_known_default().unwrap_or(DEFAULT_HTTPS_PORT),
                        ),
                    ),
                )
                .await
                .map_err(|_| http_error(ErrorCode::Timeout, "destination resolution timed out"))??
            };
            self.resolved.insert(authority.clone(), answer.clone());
            answer
        };
        let addresses = bounded_addresses(answer.iter().copied())?;
        if !plaintext_permitted(
            url.scheme(),
            host,
            &addresses,
            &self.ceilings.plaintext_hosts,
        ) {
            return Err(destination_denied(
                format!(
                    "plaintext HTTP to {host} is refused: not a loopback destination, and not \
                     listed in the broker's http.plaintextHosts"
                ),
                "plaintext HTTP is refused: not a loopback destination, and not listed in the \
                 broker's http.plaintextHosts",
            ));
        }
        if url.scheme() == "https" {
            let non_public = self
                .ceilings
                .non_public_https
                .iter()
                .any(|entry| entry.authority == *authority);
            let classified = if non_public { &answer } else { &addresses };
            let pinned_loopback = self
                .ceilings
                .loopback_https_pin
                .as_ref()
                .is_some_and(|pin| pin.authority == *authority && addresses == [pin.address]);
            if !pinned_loopback && !https_addresses_permitted(non_public, classified) {
                return Err(http_error(
                    ErrorCode::Denied,
                    if non_public {
                        "non-public HTTPS requires private unicast or loopback addresses"
                    } else {
                        "destination resolved to a non-public address"
                    },
                ));
            }
        }

        prepared.addresses = addresses;
        Ok(prepared)
    }

    async fn execute(
        &mut self,
        request: PreparedRequest,
        grant: &HttpConstraints,
        evidence_index: usize,
        metadata: ResponseMetadata,
    ) -> Result<Response, HttpError> {
        let remaining = self.remaining()?;
        #[cfg(feature = "native-test")]
        let scripted = self.test_transport.as_ref().map(|transport| {
            transport.response(
                &request.method,
                &request.url,
                &request.headers,
                &request.body,
            )
        });
        #[cfg(not(feature = "native-test"))]
        let scripted: Option<Result<reqwest::Response, HttpError>> = None;
        let response = match scripted {
            Some(response) => response?,
            None => {
                let client = self.pinned_client(&request, remaining)?;

                #[allow(
                    clippy::map_err_ignore,
                    reason = "`tokio::time::error::Elapsed` carries only \"deadline has elapsed\", which \
                      the Timeout message already states"
                )]
                timeout(
                    remaining,
                    client
                        .request(request.method.clone(), request.url)
                        .headers(request.headers)
                        .body(request.body)
                        .send(),
                )
                .await
                .map_err(|_| http_error(ErrorCode::Timeout, "HTTP request timed out"))?
                .map_err(map_reqwest_error)?
            }
        };

        let stream::Head {
            status,
            mut headers,
            bytes: mut response_bytes,
            body: mut decoded,
        } = self.accept_head(&request.method, response, grant, evidence_index, metadata)?;
        let mut redactor = match metadata {
            ResponseMetadata::Ordinary => None,
            ResponseMetadata::SignedDownload if status != 302 => Some(
                signed_download::ApiRedactor::new(&mut headers, self.body_reserve.clone())?,
            ),
            ResponseMetadata::SignedDownload => None,
        };
        let output_head = returned_head_bytes(&headers);
        if output_head > grant.max_response_bytes {
            return Err(byte_limit_error(
                ByteLimitKey::MaxResponseBytes,
                grant.max_response_bytes,
                output_head,
                "redacted headers exceed the authorized byte limit",
            ));
        }
        if redactor.is_some() && output_head > self.ceilings.max_header_bytes as u64 {
            return Err(http_error(
                ErrorCode::ResponseTooLarge,
                "redacted headers exceed the authorized byte limit",
            ));
        }
        let mut body = BufferedBody::new(
            grant.max_response_bytes - output_head,
            self.body_reserve.clone(),
        );
        while let Some(chunk) = decoded.next().await? {
            response_bytes = response_bytes
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| {
                    http_error(ErrorCode::ResponseTooLarge, "response size overflowed")
                })?;
            self.evidence[evidence_index].response_bytes += chunk.len() as u64;
            if response_bytes > grant.max_response_bytes {
                return Err(byte_limit_error(
                    ByteLimitKey::MaxResponseBytes,
                    grant.max_response_bytes,
                    response_bytes,
                    "response exceeds the authorized byte limit",
                ));
            }
            match &mut redactor {
                Some(redactor) => {
                    for bytes in chunk.chunks(stream::CHUNK_BYTES) {
                        redactor.push(bytes, &mut body)?;
                    }
                }
                None => body.append(&chunk)?,
            }
        }

        if let Some(redactor) = &mut redactor {
            redactor.finish(&mut body)?;
        }

        let response = Response {
            status,
            headers,
            body: body.into_bytes(),
        };
        if self.sent_secrets().echoed_by(&response) {
            return Err(stream::echoed());
        }
        Ok(response)
    }

    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, HttpError> {
        #[cfg(test)]
        if let Some(answer) = self.resolver_answer.clone() {
            return resolve_destination(std::future::ready(Ok(answer.into_iter()))).await;
        }
        #[cfg(feature = "native-test")]
        if port == DEFAULT_HTTPS_PORT
            && let Some(pin) = &self.ceilings.loopback_https_pin
            && pin.dns_names.iter().any(|name| name == host)
        {
            return Ok(vec![pin.address]);
        }
        resolve_destination(tokio::net::lookup_host((host, port))).await
    }

    fn sent_secrets(&self) -> SentSecrets<'_> {
        SentSecrets {
            credential: self.credential.as_ref(),
            earlier: &self.earlier_logins,
        }
    }

    fn assertion_scope(&self) -> Option<&AssertionScope> {
        let credential = self.credential.as_ref()?;
        Some(&credential.assertion.as_ref()?.scope)
    }

    fn pinned_client(
        &mut self,
        request: &PreparedRequest,
        budget: Duration,
    ) -> Result<reqwest::Client, HttpError> {
        let authority = &request.authority;
        let addresses = request.addresses.as_slice();
        if let Some(pinned) = &self.pinned_client
            && pinned.authority == *authority
            && pinned.addresses == addresses
        {
            return Ok(pinned.client.clone());
        }
        let mut builder = reqwest::Client::builder()
            .redirect(redirect::Policy::none())
            .no_proxy()
            .default_headers(HeaderMap::from_iter([(
                ACCEPT_ENCODING,
                HeaderValue::from_static("gzip, deflate"),
            )]))
            .connect_timeout(budget)
            .resolve_to_addrs(&request.host, addresses);
        if self.assertion_scope().is_some_and(|scope| scope.may_write) {
            builder = builder.retry(reqwest::retry::never());
        }
        let pinned_ca = self
            .ceilings
            .loopback_https_pin
            .as_ref()
            .filter(|pin| pin.authority == *authority && addresses == [pin.address])
            .map(|pin| pin.ca_pem.as_slice());
        let builder = self.ceilings.with_roots(builder, authority, pinned_ca)?;
        let client = builder.build().map_err(map_reqwest_error)?;
        self.pinned_client = Some(PinnedClient {
            authority: authority.clone(),
            addresses: addresses.to_vec(),
            client: client.clone(),
        });
        Ok(client)
    }

    fn remaining(&self) -> Result<Duration, HttpError> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| http_error(ErrorCode::Timeout, "invocation deadline expired"))
    }
}

pub struct RequestRules<'a> {
    pub grant: &'a HttpConstraints,
    pub secret: Option<&'a SecretUseGrant>,
    pub logins: &'a [SecretUseGrant],
    pub assertion: Option<&'a AssertionScope>,
    pub slots: &'a ChatSlotValues,
    pub ceilings: &'a HttpHostCeilings,
    pub authorizer: Option<&'a RequestAuthorizer>,
}

impl RequestRules<'_> {
    pub fn check(&self, mut request: Request) -> Result<(), HttpError> {
        self.prepare(&mut request, None, &mut None).map(drop)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn prepare(
        &self,
        request: &mut Request,
        streamed: Option<stream::RequestLengths>,
        asked_url: &mut Option<String>,
    ) -> Result<PreparedRequest, HttpError> {
        let grant = self.grant;
        if self.secret.is_some() && secret_raw_path_is_ambiguous(&request.uri, self.assertion) {
            return Err(login::ambiguous_path());
        }
        #[allow(
            clippy::map_err_ignore,
            reason = "`http::method::InvalidMethod` is an opaque unit error whose whole content is \
                      \"invalid HTTP method\", which the replacement already states"
        )]
        let method = Method::from_bytes(request.method.as_bytes()).map_err(|_| {
            http_error(ErrorCode::InvalidMethod, "method is not a valid HTTP token")
        })?;
        if !request
            .method
            .bytes()
            .all(|byte| !byte.is_ascii_lowercase())
        {
            return Err(http_error(
                ErrorCode::Denied,
                "HTTP method must be uppercase",
            ));
        }
        if !grant
            .allowed_methods
            .iter()
            .any(|allowed| allowed == method.as_str())
        {
            return Err(http_error(
                ErrorCode::Denied,
                "HTTP method is not authorized for this invocation",
            ));
        }
        let bounded_body_bytes =
            streamed.map_or(request.body.len() as u64, |lengths| lengths.literal);
        let minimum_request_bytes =
            encoded_request_bytes(method.as_str(), &request.uri, 0, bounded_body_bytes)
                .ok_or_else(|| http_error(ErrorCode::RequestTooLarge, "request size overflowed"))?;
        if minimum_request_bytes > grant.max_request_bytes {
            return Err(byte_limit_error(
                ByteLimitKey::MaxRequestBytes,
                grant.max_request_bytes,
                minimum_request_bytes,
                "request exceeds the authorized byte limit",
            ));
        }

        let mut url = Url::parse(&request.uri).map_err(|error| {
            http_error(
                ErrorCode::InvalidUri,
                format!("URI is not a valid absolute URL: {error}"),
            )
        })?;
        if url.username() != "" || url.password().is_some() || url.fragment().is_some() {
            return Err(http_error(
                ErrorCode::InvalidUri,
                "URI user information and fragments are prohibited",
            ));
        }
        // host_str() returns IPv6 addresses bracketed, but resolution, pinning, and credential
        // matching all require the bare unbracketed form.
        let host = unbracketed_host(
            url.host_str()
                .ok_or_else(|| http_error(ErrorCode::InvalidUri, "URI has no host"))?,
        )
        .to_ascii_lowercase();
        let port = url.port_or_known_default().ok_or_else(|| {
            http_error(
                ErrorCode::InvalidUri,
                "URI scheme has no recognized default port",
            )
        })?;
        let authority = canonical_authority(&host, port);
        if !grant
            .allowed_hosts
            .iter()
            .any(|allowed| authority_matches(allowed, &host, port, url.scheme()))
        {
            let asked = if url.scheme() == "https" && port == DEFAULT_HTTPS_PORT {
                canonical_host(&host)
            } else {
                Cow::Borrowed(authority.as_str())
            };
            return Err(destination_denied(
                format!(
                    "{asked} isn't open to this command here. Open: {}",
                    grant.allowed_hosts.join(", ")
                ),
                "destination host isn't open to this command",
            ));
        }

        match url.scheme() {
            "https" => {}
            "http" if grant.allow_plaintext_loopback => {}
            "http" => {
                return Err(http_error(
                    ErrorCode::Denied,
                    "plaintext HTTP is not authorized",
                ));
            }
            _ => {
                return Err(http_error(
                    ErrorCode::InvalidUri,
                    "only HTTP and HTTPS URLs are supported",
                ));
            }
        }
        apply_request_templates(grant, self.slots, &method, &mut url)?;
        if let Some(asked) = asked_url {
            url.as_str().clone_into(asked);
        }
        if !grant.request_templates.is_empty()
            && (method == Method::GET || method == Method::HEAD)
            && (bounded_body_bytes > 0 || streamed.is_some())
        {
            return Err(http_error(
                ErrorCode::Denied,
                "a request template's GET or HEAD rule takes no body",
            ));
        }

        if request.headers.len() > self.ceilings.max_headers {
            return Err(http_error(
                ErrorCode::RequestTooLarge,
                "request has too many headers",
            ));
        }
        let login = self.secret.or_else(|| {
            login::select(
                self.logins,
                |login| &login.allowed_hosts,
                &host,
                port,
                url.scheme(),
            )
        });
        let aws = login.is_some_and(|grant| grant.sink == SecretSinkKind::AwsSigV4);
        let login_header = login.and_then(|login| login.header.as_deref());
        let mut headers = HeaderMap::new();
        let mut guest_headers = Vec::with_capacity(request.headers.len());
        let mut header_bytes = 0_u64;
        for header in std::mem::take(&mut request.headers) {
            header_bytes = header_bytes
                .checked_add(header.name.len() as u64)
                .and_then(|size| size.checked_add(header.value.len() as u64))
                .and_then(|size| size.checked_add(4))
                .ok_or_else(|| {
                    http_error(ErrorCode::RequestTooLarge, "request header size overflowed")
                })?;
            if header_bytes > self.ceilings.max_header_bytes as u64 {
                return Err(http_error(
                    ErrorCode::RequestTooLarge,
                    "request headers exceed the host limit",
                ));
            }
            #[allow(
                clippy::map_err_ignore,
                reason = "`InvalidHeaderName` is an opaque unit error naming neither the offending \
                          byte nor its position"
            )]
            let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| {
                http_error(ErrorCode::InvalidHeader, "request header name is invalid")
            })?;
            if is_forbidden_request_header(&name)
                || (aws && aws::signing_header(&name))
                || login_header.is_some_and(|header| name == *header)
            {
                return Err(http_error(
                    ErrorCode::InvalidHeader,
                    "request header is broker-owned or hop-by-hop",
                ));
            }
            #[allow(
                clippy::map_err_ignore,
                reason = "`InvalidHeaderValue` is an opaque unit error naming neither the \
                          offending byte nor its position"
            )]
            let value = HeaderValue::from_bytes(&header.value).map_err(|_| {
                http_error(ErrorCode::InvalidHeader, "request header value is invalid")
            })?;
            guest_headers.push((name.as_str().to_owned(), header.value));
            headers.append(name, value);
        }
        let agent = user_agent(&headers)?;
        headers
            .try_insert(USER_AGENT, agent)
            .and_then(|_previous| {
                // The signer sizes its canonical map by the number of values, including duplicates.
                let extra = if aws {
                    aws::EXTRA_HEADERS.len() + headers.len() - headers.keys_len()
                } else {
                    0
                };
                headers.try_reserve(LATER_HEADERS + extra)
            })
            .map_err(|cause| {
                http_error(
                    ErrorCode::RequestTooLarge,
                    format!(
                        "request headers leave no room for host and transport headers: {cause}"
                    ),
                )
            })?;

        let wire_url = self
            .assertion
            .and_then(|scope| scope.aws.as_ref())
            .and_then(|scope| scope.wire_url(&url));
        let request_bytes = encoded_request_bytes(
            method.as_str(),
            wire_url.as_ref().unwrap_or(&url).as_str(),
            header_bytes,
            bounded_body_bytes,
        )
        .ok_or_else(|| http_error(ErrorCode::RequestTooLarge, "request size overflowed"))?;
        if request_bytes > grant.max_request_bytes {
            return Err(byte_limit_error(
                ByteLimitKey::MaxRequestBytes,
                grant.max_request_bytes,
                request_bytes,
                "request exceeds the authorized byte limit",
            ));
        }

        let content_type = single_content_type(&headers);
        login::check_attested_body(
            self.assertion,
            &method,
            streamed.is_some(),
            content_type,
            &request.body,
        )?;

        if let Some(authorize) = self.authorizer {
            let facts = HttpRequestFacts {
                method: method.as_str().to_owned(),
                host: host.clone(),
                path: url.path().to_owned(),
                query: url.query().unwrap_or_default().to_owned(),
                headers: guest_headers,
                body: (streamed.is_none()).then_some(request.body.clone()),
                content_type: content_type.map(str::to_owned),
            };
            if let Err(refusal) = authorize(facts) {
                let mut error = http_error(ErrorCode::Denied, "HTTP request denied by policy");
                error.refusal = Some(refusal);
                return Err(error);
            }
        }

        let mut prepared = PreparedRequest {
            method,
            url,
            headers,
            body: std::mem::take(&mut request.body),
            host,
            authority,
            addresses: Vec::new(),
            request_bytes: streamed.map_or(request_bytes, |lengths| lengths.total),
        };
        login::check_scope(self.secret, self.assertion, &prepared, streamed.is_some())?;
        if let Some(wire) = wire_url {
            prepared.url = wire;
        }
        Ok(prepared)
    }
}

fn apply_request_templates(
    grant: &HttpConstraints,
    slots: &ChatSlotValues,
    method: &Method,
    url: &mut Url,
) -> Result<(), HttpError> {
    if grant.request_templates.is_empty() {
        return Ok(());
    }
    let decoded = percent_encoding::percent_decode_str(url.path())
        .decode_utf8()
        .map_err(|_error| {
            http_error(
                ErrorCode::Denied,
                "request path is not UTF-8 once decoded, so no request template matches",
            )
        })?;
    let segments = if decoded == "/" {
        Vec::new()
    } else {
        decoded.split('/').skip(1).collect::<Vec<_>>()
    };
    let Some(template) = grant
        .request_templates
        .iter()
        .find(|template| template.method == method.as_str() && template.path.matches(&segments))
    else {
        return Err(http_error(
            ErrorCode::Denied,
            "request matches no request template of this capability",
        ));
    };
    let pairs = url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    for (key, _) in &pairs {
        if template.query.pinned.contains_key(key) {
            return Err(destination_denied(
                format!("query key {key:?} is host-filled by request template {template}"),
                "a query key is host-filled by its request template",
            ));
        }
        if !template.query.allowed.contains(key) {
            return Err(destination_denied(
                format!("request template {template} does not allow one of the query keys"),
                "the request template does not allow one of the query keys",
            ));
        }
    }
    let slot_value = |slot| {
        slots.get(slot).ok_or_else(|| {
            destination_denied(
                format!(
                    "request template {template} needs {{{slot}}}, which this invocation lacks"
                ),
                "the request template needs a value this invocation lacks",
            )
        })
    };
    let mut path = Vec::with_capacity(template.path.segments().len());
    for segment in template.path.segments() {
        path.push(match segment {
            PathSegment::Literal(literal) => literal.as_str(),
            PathSegment::Slot(slot) => slot_value(*slot)?,
        });
    }
    let mut pinned = Vec::with_capacity(template.query.pinned.len());
    for (key, slot) in &template.query.pinned {
        pinned.push((key.as_str(), slot_value(*slot)?));
    }
    url.path_segments_mut()
        .map_err(|()| http_error(ErrorCode::InvalidUri, "URI cannot carry a path"))?
        .clear()
        .extend(path);
    if pairs.is_empty() && pinned.is_empty() {
        url.set_query(None);
    } else {
        url.query_pairs_mut()
            .clear()
            .extend_pairs(&pairs)
            .extend_pairs(pinned);
    }
    Ok(())
}

fn validate_configuration(
    grant: Option<&HttpConstraints>,
    ceilings: &HttpHostCeilings,
    timeout: Duration,
) -> Result<(), ConfigurationError> {
    for (field, value) in [
        ("max_requests", u128::from(ceilings.max_requests)),
        ("max_request_bytes", u128::from(ceilings.max_request_bytes)),
        (
            "max_response_bytes",
            u128::from(ceilings.max_response_bytes),
        ),
        ("max_headers", ceilings.max_headers as u128),
        ("max_header_bytes", ceilings.max_header_bytes as u128),
    ] {
        if value == 0 {
            return Err(ConfigurationError::ZeroCeiling { field });
        }
    }
    if timeout.is_zero() {
        return Err(ConfigurationError::ZeroTimeout);
    }
    if let Some(grant) = grant {
        grant
            .validate()
            .map_err(|source| ConfigurationError::InvalidGrant { source })?;
        if grant.max_requests > ceilings.max_requests
            || grant.max_request_bytes > ceilings.max_request_bytes
            || grant.max_response_bytes > ceilings.max_response_bytes
        {
            return Err(ConfigurationError::GrantExceedsCeiling);
        }
    }
    Ok(())
}

struct PreparedRequest {
    method: Method,
    url: Url,
    headers: HeaderMap,
    body: Vec<u8>,
    host: String,
    authority: String,
    addresses: Vec<SocketAddr>,
    request_bytes: u64,
}

fn single_content_type(headers: &HeaderMap) -> Option<&str> {
    let mut types = headers.get_all(reqwest::header::CONTENT_TYPE).iter();
    let value = types.next()?;
    if types.next().is_some() {
        return None;
    }
    value.to_str().ok()
}

async fn resolve_destination(
    lookup: impl Future<Output = std::io::Result<impl Iterator<Item = SocketAddr>>>,
) -> Result<Vec<SocketAddr>, HttpError> {
    lookup.await.map(Iterator::collect).map_err(|error| {
        tracing::debug!(error = %error, "http.destination.unresolved");
        http_error(ErrorCode::Dns, "destination could not be resolved")
    })
}

fn bounded_addresses(
    addresses: impl IntoIterator<Item = SocketAddr>,
) -> Result<Vec<SocketAddr>, HttpError> {
    let mut unique = BTreeSet::new();
    for address in addresses {
        unique.insert(address);
        if unique.len() == MAX_RESOLVED_ADDRESSES {
            break;
        }
    }
    if unique.is_empty() {
        return Err(http_error(
            ErrorCode::Dns,
            "destination resolved to no addresses",
        ));
    }
    Ok(unique.into_iter().collect())
}

fn unbracketed_host(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

fn canonical_host(host: &str) -> Cow<'_, str> {
    if host.contains(':') {
        Cow::Owned(format!("[{host}]"))
    } else {
        Cow::Borrowed(host)
    }
}

fn canonical_authority(host: &str, port: u16) -> String {
    format!("{}:{port}", canonical_host(host))
}

fn plaintext_permitted(
    scheme: &str,
    host: &str,
    addresses: &[SocketAddr],
    allowed: &PlaintextHosts,
) -> bool {
    scheme != "http"
        || addresses.iter().all(|address| address.ip().is_loopback())
        || allowed.contains(host)
}

pub fn https_authority(entry: &str) -> Result<String, ConfigurationError> {
    if entry.len() > dekopon_capability::MAX_HTTP_HOST_BYTES || !is_destination_scope(entry) {
        return Err(ConfigurationError::InvalidAuthority);
    }
    let url = Url::parse(&format!("https://{entry}")).map_err(|source| {
        ConfigurationError::AuthorityParse {
            reason: source.to_string(),
        }
    })?;
    let host = unbracketed_host(url.host_str().ok_or(ConfigurationError::InvalidAuthority)?);
    let port = url.port().unwrap_or(DEFAULT_HTTPS_PORT);
    if !exact_authority_matches(entry, host, port, "https") || port == 0 {
        return Err(ConfigurationError::InvalidAuthority);
    }
    Ok(canonical_authority(host, port))
}

fn authority_matches(allowed: &str, host: &str, port: u16, scheme: &str) -> bool {
    if let Some(suffix) = allowed.strip_prefix("*.") {
        return scheme == "https"
            && port == DEFAULT_HTTPS_PORT
            && host.len() > suffix.len()
            && is_dns_hostname(host)
            && host
                .split_at_checked(host.len() - suffix.len())
                .is_some_and(|(prefix, tail)| {
                    prefix.ends_with('.') && tail.eq_ignore_ascii_case(suffix)
                });
    }
    exact_authority_matches(allowed, host, port, scheme)
}

fn exact_authority_matches(allowed: &str, host: &str, port: u16, scheme: &str) -> bool {
    let allowed = allowed.trim();
    allowed.eq_ignore_ascii_case(&canonical_authority(host, port))
        || (scheme == "https"
            && port == DEFAULT_HTTPS_PORT
            && allowed.eq_ignore_ascii_case(&canonical_host(host)))
}

const LATER_HEADERS: usize = [
    "credential",
    "credential companion",
    EGRESS_PUSH_HEADER,
    VM_PRECONDITION_HEADER,
    "traceparent",
    "accept",
    "accept-encoding",
    "content-length",
    "transfer-encoding",
    "host",
    "entry spare",
]
.len();

const USER_AGENT_SUFFIX: &str = concat!(
    "dekopon/",
    env!("CARGO_PKG_VERSION"),
    " (+",
    env!("CARGO_PKG_REPOSITORY"),
    ")"
);

fn user_agent(headers: &HeaderMap) -> Result<HeaderValue, HttpError> {
    let value = headers
        .get_all(USER_AGENT)
        .iter()
        .map(HeaderValue::as_bytes)
        .chain([USER_AGENT_SUFFIX.as_bytes()])
        .collect::<Vec<_>>()
        .join(&b' ');
    #[allow(
        clippy::map_err_ignore,
        reason = "`InvalidHeaderValue` is an opaque unit error naming neither the offending byte \
                  nor its position"
    )]
    HeaderValue::from_bytes(&value)
        .map_err(|_| http_error(ErrorCode::InvalidHeader, "request user agent is invalid"))
}

#[must_use]
pub fn is_forbidden_request_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "authorization"
            | CHATGPT_ACCOUNT_HEADER
            | EGRESS_PUSH_HEADER
            | VM_PRECONDITION_HEADER
            | EGRESS_RETURN_HEADER
            | "connection"
            | "content-length"
            | "cookie"
            | "host"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "traceparent"
            | "tracestate"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn is_forbidden_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | EGRESS_PUSH_HEADER
            | VM_PRECONDITION_HEADER
            | EGRESS_RETURN_HEADER
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "set-cookie"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "www-authenticate"
    )
}

fn is_vm_exec(request: &PreparedRequest) -> bool {
    request.method == reqwest::Method::POST && is_vm_exec_path(request.url.path())
}

#[must_use]
pub fn is_vm_exec_path(path: &str) -> bool {
    let mut segments = path.rsplit('/');
    segments.next() == Some("exec")
        && segments.next().is_some_and(|session| !session.is_empty())
        && segments.next() == Some("sessions")
        && segments.next() == Some("v1")
}

fn encoded_request_bytes(
    method: &str,
    uri: &str,
    header_bytes: u64,
    body_bytes: u64,
) -> Option<u64> {
    REQUEST_ENCODING_OVERHEAD_BYTES
        .checked_add(method.len() as u64)?
        .checked_add(uri.len() as u64)?
        .checked_add(header_bytes)?
        .checked_add(body_bytes)
}

fn https_addresses_permitted(non_public: bool, addresses: &[SocketAddr]) -> bool {
    !addresses.is_empty()
        && addresses.iter().all(|address| {
            if non_public {
                is_private_unicast(address.ip()) || address.ip().is_loopback()
            } else {
                !is_forbidden_public_destination(address.ip())
            }
        })
}

fn is_private_unicast(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_private() && !ip.is_loopback() && !ip.is_link_local(),
        IpAddr::V6(ip) => (ip.segments()[0] & 0xfe00) == 0xfc00,
    }
}

fn is_forbidden_public_destination(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_forbidden_ipv4(ip),
        IpAddr::V6(ip) => is_forbidden_ipv6(ip),
    }
}

fn is_forbidden_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _d] = ip.octets();
    a == 0
        || a == 10
        || a == 127
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224
}

fn is_forbidden_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(ipv4) = ip.to_ipv4_mapped() {
        return is_forbidden_ipv4(ipv4);
    }
    let segments = ip.segments();
    ip.is_unspecified()
        || ip.is_loopback()
        // Permit only global-unicast 2000::/3, then remove IETF special-purpose 2001::/23.
        || (segments[0] & 0xe000) != 0x2000
        || (segments[0] == 0x2001 && (segments[1] & 0xfe00) == 0)
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || segments[0] == 0x2002
        || (segments[0] == 0x3fff && (segments[1] & 0xf000) == 0)
}

fn map_reqwest_error(error: reqwest::Error) -> HttpError {
    if error.is_builder() {
        return http_error(ErrorCode::Internal, "native HTTP client setup failed");
    }
    let code = if error.is_timeout() {
        ErrorCode::Timeout
    } else if error.is_connect() {
        if error_chain_contains(&error, &["tls", "certificate", "cert "]) {
            ErrorCode::Tls
        } else {
            ErrorCode::Connect
        }
    } else {
        ErrorCode::Protocol
    };
    let mut failure = http_error(code, "HTTP transport failed");
    failure.transport_cause = Some(transport_cause(&error.without_url()));
    failure
}

fn transport_cause(error: &reqwest::Error) -> String {
    // Connector and TLS error strings can include the destination even after without_url().
    let mut source = error.source();
    let mut protocol = None;
    while let Some(current) = source {
        if let Some(io) = current.downcast_ref::<std::io::Error>() {
            return io.kind().to_string();
        }
        if let Some(http) = current.downcast_ref::<hyper::Error>() {
            protocol = Some(http);
        }
        source = current.source();
    }
    protocol.map_or_else(|| error.to_string(), ToString::to_string)
}

fn error_chain_contains(error: &reqwest::Error, fragments: &[&str]) -> bool {
    let mut source = error.source();
    while let Some(current) = source {
        let message = current.to_string().to_ascii_lowercase();
        if fragments.iter().any(|fragment| message.contains(fragment)) {
            return true;
        }
        source = current.source();
    }
    false
}

pub(crate) fn http_error(code: ErrorCode, message: impl AsRef<str>) -> HttpError {
    HttpError {
        code,
        message: bounded_message(message.as_ref()),
        byte_limit: None,
        body_refused: None,
        request_limit: None,
        transport_cause: None,
        refusal: None,
        login: None,
        console_message: None,
    }
}

fn destination_denied(message: impl AsRef<str>, console_message: &'static str) -> HttpError {
    HttpError {
        console_message: Some(console_message),
        ..http_error(ErrorCode::Denied, message)
    }
}

pub(crate) fn byte_limit_error(
    key: ByteLimitKey,
    limit: u64,
    observed: u64,
    message: &str,
) -> HttpError {
    HttpError {
        byte_limit: Some(ByteLimitExceeded {
            key,
            limit,
            observed,
        }),
        ..http_error(key.code(), message)
    }
}

fn bounded_message(message: &str) -> String {
    let mut output = String::with_capacity(message.len().min(MAX_ERROR_MESSAGE_BYTES));
    for character in message.chars() {
        if output.len() + character.len_utf8() > MAX_ERROR_MESSAGE_BYTES {
            break;
        }
        if character.is_control() {
            output.push(' ');
        } else {
            output.push(character);
        }
    }
    output
}

fn returned_head_bytes(headers: &[Header]) -> u64 {
    headers.iter().fold(16_u64, |total, header| {
        total.saturating_add((header.name.len() + header.value.len() + 4) as u64)
    })
}

fn response_head_bytes(
    headers: &HeaderMap,
    ceilings: &HttpHostCeilings,
    maximum: u64,
) -> Result<u64, HttpError> {
    if headers.len() > ceilings.max_headers {
        return Err(http_error(
            ErrorCode::ResponseTooLarge,
            "response has too many headers",
        ));
    }
    let mut bytes = 16_u64;
    head_within(bytes, ceilings, maximum)?;
    for (name, value) in headers {
        bytes = bytes
            .checked_add((name.as_str().len() + value.as_bytes().len() + 4) as u64)
            .ok_or_else(|| http_error(ErrorCode::ResponseTooLarge, "response size overflow"))?;
        head_within(bytes, ceilings, maximum)?;
    }
    Ok(bytes)
}

fn head_within(bytes: u64, ceilings: &HttpHostCeilings, maximum: u64) -> Result<(), HttpError> {
    const MESSAGE: &str = "response headers exceed an authorized bound";
    if bytes > maximum {
        return Err(byte_limit_error(
            ByteLimitKey::MaxResponseBytes,
            maximum,
            bytes,
            MESSAGE,
        ));
    }
    if bytes > ceilings.max_header_bytes as u64 {
        return Err(http_error(ErrorCode::ResponseTooLarge, MESSAGE));
    }
    Ok(())
}

fn record_http_outcome(
    span: &tracing::Span,
    evidence: Option<&HttpCallEvidence>,
    failure: Option<(SpanOutcome, &str)>,
) -> SpanOutcome {
    let outcome = if let Some((outcome, reason)) = failure {
        span.record("error.type", reason);
        outcome
    } else if let Some(status) = evidence.and_then(|call| call.status)
        && let Some(outcome) = SpanOutcome::http_error(status)
    {
        span.record("error.type", tracing::field::display(status));
        outcome
    } else {
        SpanOutcome::Succeeded
    };
    outcome.record(span);
    outcome
}

/// Marks an `http.request` span red if the request's future is dropped before it records an
/// outcome: the invocation ran out of time, or its caller went away, while the server had not
/// answered. A request that recorded its outcome settles this first.
#[derive(Debug, Default)]
pub(crate) struct InFlight(Option<tracing::Span>);

impl InFlight {
    pub(crate) fn armed(span: &tracing::Span) -> Self {
        Self(Some(span.clone()))
    }

    pub(crate) fn settle(&mut self) {
        self.0 = None;
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(span) = self.0.take() {
            SpanOutcome::OutcomeUnknown.record(&span);
        }
    }
}

#[cfg(test)]
mod tests;
