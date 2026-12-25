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
mod body;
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
    ChatSlotValues, HttpConstraints, HttpConstraintsError, HttpPathRule, PathSegment,
    SecretUseGrant,
};
use dekopon_core::{
    MAX_FAILURE_MESSAGE_BYTES, ProviderFailureDetail, Redacted, SecretBytes, SecretSinkKind,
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
    HostCallLimit { max_requests: Option<u32> },
    InvalidHttpRequest,
    ByteLimit(Option<ByteLimitExceeded>),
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
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Denied(denial) => denial.label(),
            Self::RedirectRefused => "redirect-refused",
            Self::HostCallLimit { .. } => "host-call-limit",
            Self::InvalidHttpRequest => "invalid-http-request",
            Self::ByteLimit(_) => "byte-limit",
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
    pub non_public_https: Arc<Vec<NonPublicHttpsAuthority>>,
    pub loopback_https_pin: Option<LoopbackHttpsPin>,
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
            non_public_https: Arc::new(Vec::new()),
            loopback_https_pin: None,
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ConfigurationError {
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
    #[error(
        "a mail login takes sink httpBearer, allowedMethods GET and POST, allowedPaths exact /jmap/session and exact /jmap, no allowQuery, and a maxInjections of at most {MAX_MAIL_INJECTIONS}"
    )]
    MailBinding,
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

#[derive(Clone)]
struct HttpAssertion {
    scope: AssertionScope,
    issue: AssertionIssuer,
}

pub type MailCheck = Arc<dyn Fn(Option<&str>, &[u8]) -> Result<(), MailRefusal> + Send + Sync>;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum MailRefusal {
    #[error("this login writes only as {own}, so the mail's From can't be {from}: put {own} there")]
    From { own: String, from: String },
    #[error(
        "this login writes only as {own}, so the envelope's mailFrom can't be {mail_from}: put {own} there"
    )]
    Envelope { own: String, mail_from: String },
    #[error(
        "this login signs only lookups, marking mail read, and one plain-text mail to one address; this request reads as none of them ({reason})"
    )]
    Opaque { reason: &'static str },
}

impl MailRefusal {
    const fn console_message(&self) -> &'static str {
        match self {
            Self::From { .. } | Self::Envelope { .. } => {
                "the mail names a sender other than this login's own address"
            }
            Self::Opaque { .. } => "the mail login can't read this request",
        }
    }
}

const MAIL_REQUESTS: [(&str, &str); 2] = [("GET", "/jmap/session"), ("POST", "/jmap")];
const MAX_MAIL_INJECTIONS: u32 = 3;

#[derive(Clone)]
pub enum AssertionScope {
    Control { method: Method, path: HttpPathRule },
    Mail(MailCheck),
}

impl AssertionScope {
    pub fn mail(grant: &SecretUseGrant, check: MailCheck) -> Result<Self, ConfigurationError> {
        check_mail_grant(grant)?;
        Ok(Self::Mail(check))
    }

    fn carries_body(&self, method: &Method) -> bool {
        match self {
            Self::Control { method: bound, .. } => bound != Method::GET,
            Self::Mail(_) => method != Method::GET,
        }
    }

    fn may_resend(&self) -> bool {
        match self {
            Self::Control { method, .. } => method == Method::GET,
            Self::Mail(_) => false,
        }
    }

    fn permits(&self, request: &PreparedRequest, streamed: bool) -> bool {
        let path = request.url.path();
        let named = match self {
            Self::Control {
                method,
                path: allowed,
            } => request.method == *method && allowed.matches(path),
            Self::Mail(_) => MAIL_REQUESTS.contains(&(request.method.as_str(), path)),
        };
        named
            && request.url.scheme() == "https"
            && request.url.query().is_none()
            && !streamed
            && (self.carries_body(&request.method) || request.body.is_empty())
    }

    fn check_mail(&self, request: &PreparedRequest) -> Result<(), HttpError> {
        match self {
            Self::Mail(check) if self.carries_body(&request.method) => {
                check(single_content_type(&request.headers), &request.body).map_err(|refusal| {
                    destination_denied(refusal.to_string(), refusal.console_message())
                })
            }
            Self::Mail(_) | Self::Control { .. } => Ok(()),
        }
    }
}

pub fn check_mail_grant(grant: &SecretUseGrant) -> Result<(), ConfigurationError> {
    let exact = MAIL_REQUESTS.map(|(_, path)| HttpPathRule::Exact {
        path: path.to_owned(),
    });
    if grant.sink == SecretSinkKind::HttpBearer
        && !grant.allow_query
        && grant.max_injections <= MAX_MAIL_INJECTIONS
        && grant.allowed_methods.len() == MAIL_REQUESTS.len()
        && MAIL_REQUESTS.iter().all(|(method, _)| {
            grant
                .allowed_methods
                .iter()
                .any(|allowed| allowed == method)
        })
        && grant.allowed_paths.len() == exact.len()
        && exact.iter().all(|path| grant.allowed_paths.contains(path))
    {
        return Ok(());
    }
    Err(ConfigurationError::MailBinding)
}

impl TryFrom<&SecretUseGrant> for AssertionScope {
    type Error = ConfigurationError;

    fn try_from(grant: &SecretUseGrant) -> Result<Self, ConfigurationError> {
        let Some((method, path)) = attested_scope(&grant.allowed_methods, &grant.allowed_paths)
        else {
            return Err(ConfigurationError::InvalidCredential {
                reason: "an attested bearer requires one exact GET or PATCH, or one segment-prefix POST",
            });
        };
        if grant.sink != SecretSinkKind::HttpBearer || grant.allow_query {
            return Err(ConfigurationError::InvalidCredential {
                reason: "an attested bearer requires an httpBearer sink without a query",
            });
        }
        Ok(Self::Control {
            method,
            path: path.clone(),
        })
    }
}

fn attested_scope<'a>(
    methods: &[String],
    paths: &'a [HttpPathRule],
) -> Option<(Method, &'a HttpPathRule)> {
    let ([method], [path]) = (methods, paths) else {
        return None;
    };
    let method = match (method.as_str(), path) {
        ("GET", HttpPathRule::Exact { .. }) => Method::GET,
        ("PATCH", HttpPathRule::Exact { .. }) => Method::PATCH,
        ("POST", HttpPathRule::SegmentPrefix { .. }) => Method::POST,
        _ => return None,
    };
    Some((method, path))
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
        if !destinations
            .iter()
            .all(|destination| is_destination_scope(destination))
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
    ) -> Self {
        Self {
            header_name: AUTHORIZATION,
            header_value: Redacted::new(String::new()),
            assertion: Some(HttpAssertion { scope, issue }),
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

    fn sign_assertion(
        &mut self,
        request: &PreparedRequest,
        remaining: Duration,
    ) -> Result<(), HttpError> {
        let Some(assertion) = &self.assertion else {
            return Ok(());
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_error| http_error(ErrorCode::Internal, "assertion clock is unavailable"))?;
        let body_sha256 = assertion
            .scope
            .carries_body(&request.method)
            .then(|| Sha256::digest(&request.body).into());
        let token = (assertion.issue)(
            &request.url.origin().ascii_serialization(),
            now.as_secs()..now.saturating_add(remaining).as_secs(),
            body_sha256,
        )
        .ok_or_else(|| http_error(ErrorCode::Denied, "could not issue an attested bearer"))?;
        self.header_value = Redacted::new(format!("Bearer {}", token.expose()));
        self.echo_values
            .push(SecretBytes::new(token.into_inner().into_bytes()));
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
        self.destinations
            .iter()
            .any(|destination| authority_matches(destination, host, port, scheme))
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

fn is_destination_scope(value: &str) -> bool {
    !value.is_empty()
        && value.trim() == value
        && !value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        && !value.contains(['/', '?', '#', '@', '*'])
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

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

fn contains_bytes(bytes: &[u8], value: &[u8]) -> bool {
    !value.is_empty() && bytes.windows(value.len()).any(|window| window == value)
}

fn secret_raw_path_is_ambiguous(uri: &str) -> bool {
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
    raw_path.contains('%')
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
    attempted: bool,
    policy_violation: Option<PolicyViolation>,
    asset_over_budget: bool,
    asset_spool_failed: bool,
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
    host: String,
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
            attempted: false,
            policy_violation: None,
            asset_over_budget: false,
            asset_spool_failed: false,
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
        self.asset_spool_failed
    }

    pub fn attempted(&self) -> bool {
        self.attempted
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
        self.attempted = true;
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
        let span = tracing::info_span!(
            "http.request",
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
            "agent.message.route" = tracing::field::Empty,
            "agent.message.to" = tracing::field::Empty,
            "agent.message.bytes" = tracing::field::Empty,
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
            span.record("outcome", outcome);
            let status = evidence.and_then(|call| call.status);
            if (failure.is_some() && violation.is_none())
                || server_failed(status)
            {
                span.record("otel.status_code", "error");
            }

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

        if violation.is_some() {
            self.policy_violation = violation;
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
        if let Some(credential) = self.credential.as_mut() {
            credential.sign_assertion(
                &prepared,
                self.deadline.saturating_duration_since(Instant::now()),
            )?;
        }

        let credential_header = self.credential.as_ref().map(|credential| {
            let port = prepared
                .url
                .port_or_known_default()
                .unwrap_or(DEFAULT_HTTPS_PORT);
            if credential.matches(&prepared.host, port, prepared.url.scheme()) {
                credential.render()
            } else {
                Err(http_error(
                    ErrorCode::Denied,
                    "destination is outside this credential's binding",
                ))
            }
        });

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
        if let Some(header) = credential_header {
            let (name, value) = header?;
            prepared.headers.insert(name, value);
            // The companion header is inserted only after accounting, alongside the bearer token,
            // so it never counts against the guest's byte grant.
            if let Some(companion) = self
                .credential
                .as_ref()
                .and_then(BoundCredential::render_companion)
            {
                let (name, value) = companion?;
                prepared.headers.insert(name, value);
            }
            if let Some(push) = self
                .credential
                .as_ref()
                .and_then(|credential| credential.render_egress_push(&prepared))
            {
                prepared
                    .headers
                    .insert(HeaderName::from_static(EGRESS_PUSH_HEADER), push?);
            }
            if let Some(credential) = self.credential.as_mut() {
                credential.inject_preconditions(&mut prepared)?;
            }
            self.evidence[evidence_index].credential_injected = true;
            if let Some(grant) = &self.secret_grant {
                let spent = self
                    .secret_injections
                    .entry(grant.binding_id.clone())
                    .or_default();
                *spent = spent.saturating_add(1);
            }
        }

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
                let client = self.pinned_client(&request.host, &request.addresses, remaining)?;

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
        host: &str,
        addresses: &[SocketAddr],
        budget: Duration,
    ) -> Result<reqwest::Client, HttpError> {
        if let Some(pinned) = &self.pinned_client
            && pinned.host == host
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
            .resolve_to_addrs(host, addresses);
        if self
            .assertion_scope()
            .is_some_and(|scope| !scope.may_resend())
        {
            builder = builder.retry(reqwest::retry::never());
        }
        let pinned_ca = self
            .ceilings
            .loopback_https_pin
            .as_ref()
            .filter(|pin| {
                pin.authority == canonical_authority(host, addresses[0].port())
                    && addresses == [pin.address]
            })
            .map(|pin| pin.ca_pem.as_slice());
        for pem in self
            .ceilings
            .extra_ca_bundles
            .iter()
            .map(Vec::as_slice)
            .chain(pinned_ca)
        {
            for cert in reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|_error| http_error(ErrorCode::Denied, "invalid configured CA bundle"))?
            {
                builder = builder.add_root_certificate(cert);
            }
        }
        let client = builder.build().map_err(map_reqwest_error)?;
        self.pinned_client = Some(PinnedClient {
            host: host.to_owned(),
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
        if self.secret.is_some() && secret_raw_path_is_ambiguous(&request.uri) {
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
        let login_header = self
            .secret
            .or_else(|| {
                self.logins.iter().find(|login| {
                    login
                        .allowed_hosts
                        .iter()
                        .any(|allowed| authority_matches(allowed, &host, port, url.scheme()))
                })
            })
            .and_then(|login| login.header.as_deref());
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
            .and_then(|_previous| headers.try_reserve(LATER_HEADERS))
            .map_err(|cause| {
                http_error(
                    ErrorCode::RequestTooLarge,
                    format!(
                        "request headers leave no room for host and transport headers: {cause}"
                    ),
                )
            })?;

        let request_bytes = encoded_request_bytes(
            method.as_str(),
            url.as_str(),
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

        let prepared = PreparedRequest {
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

fn authority_matches(allowed: &str, host: &str, port: u16, scheme: &str) -> bool {
    let allowed = allowed.trim().to_ascii_lowercase();
    allowed == canonical_authority(host, port)
        || (scheme == "https"
            && allowed == canonical_host(host).as_ref()
            && port == DEFAULT_HTTPS_PORT)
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
        code: key.code(),
        message: bounded_message(message),
        request_limit: None,
        transport_cause: None,
        refusal: None,
        login: None,
        console_message: None,
        byte_limit: Some(ByteLimitExceeded {
            key,
            limit,
            observed,
        }),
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

fn server_failed(status: Option<u16>) -> bool {
    status.is_some_and(|status| (500..600).contains(&status))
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
            span.record("otel.status_code", "error");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
        time::Duration,
    };

    use dekopon_test_support::LoopbackServer;

    use dekopon_capability::{
        ChatSlot, ChatSlotValues, HttpConstraints, HttpConstraintsError, HttpPathRule,
        RequestTemplate, SecretUseGrant,
    };
    use dekopon_core::{Redacted, SecretBytes, SecretSinkKind};

    use super::{
        BoundCredential, BufferedHttpClient, ConfigurationError, EGRESS_PUSH_HEADER,
        EGRESS_RETURN_HEADER, EgressPushHeaders, ErrorCode, Header, HttpCallEvidence,
        HttpHostCeilings, MAX_RESOLVED_ADDRESSES, MIN_CREDENTIAL_BYTES, PlaintextHostError,
        PlaintextHosts, PolicyViolation, Request, authority_matches, bounded_addresses,
        bounded_message, is_forbidden_public_destination, map_reqwest_error, plaintext_permitted,
    };

    fn grant(authority: String, method: &str) -> HttpConstraints {
        HttpConstraints {
            allowed_hosts: vec![authority],
            allowed_methods: vec![method.to_owned()],
            max_requests: 2,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        }
    }

    #[tokio::test]
    async fn request_denials_bound_the_path_and_advice() {
        let authority = "example.test";
        let limit = dekopon_core::MAX_FAILURE_MESSAGE_BYTES;
        let mut client = BufferedHttpClient::authorized(
            grant(authority.to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .unwrap()
        .with_request_authorizer(std::sync::Arc::new(|_| Err(super::RequestRefusal::Forbid)));
        let prefix = "a rule here refuses GET /";
        for (path, advice, expected) in [
            (
                "p".repeat(limit),
                String::new(),
                format!("{prefix}{}…[truncated]", "p".repeat(limit - prefix.len())),
            ),
            (
                "list".to_owned(),
                "é".repeat(limit),
                format!(
                    "{prefix}list\n{}…[truncated]",
                    "é".repeat((limit - prefix.len() - "list\n".len()) / 2)
                ),
            ),
        ] {
            let uri = format!("https://{authority}/{path}?private=query");
            let error = client
                .send(json_request("GET", &uri, b""))
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied);
            let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation(&advice)
            else {
                panic!("expected an HTTP denial");
            };
            assert_eq!(denial.detail("").message, expected);
        }
    }

    #[tokio::test]
    async fn credential_echoes_in_the_request_and_advice_stay_out_of_the_denial() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let authority = "example.test";
        let mut client = BufferedHttpClient::authorized_with_credential(
            grant(authority.to_owned(), "POST"),
            Some(credential_for(authority)),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .unwrap();
        let uri = "https://example.test/fixture-secret-value?private=query";
        let error = client
            .send(json_request("GET", uri, b""))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied);
        let advice = format!(
            "{}fixture-secret-value\n",
            "x".repeat(dekopon_core::MAX_FAILURE_MESSAGE_BYTES - 8)
        );
        let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation(&advice) else {
            panic!("expected an HTTP denial");
        };
        assert_eq!(
            denial.detail("").message,
            "GET [REDACTED]: HTTP method is not authorized for this invocation\n[REDACTED]"
        );
        assert!(!capture.text().contains("fixture-secret-value"));
        assert!(capture.spans_text().contains("url.full=\"[REDACTED]\""));
    }

    #[tokio::test]
    async fn request_hook_sees_effective_guest_facts_and_denial_precedes_resolution() {
        use std::sync::{Arc, Mutex};

        let seen = Arc::new(Mutex::new(Vec::new()));
        let capture = {
            let seen = Arc::clone(&seen);
            Arc::new(move |facts: super::HttpRequestFacts| {
                seen.lock().expect("facts").push(facts);
                Err(super::RequestRefusal::Forbid)
            }) as super::RequestAuthorizer
        };
        let mut client = BufferedHttpClient::authorized(
            grant("no-such-egress.invalid".to_owned(), "POST"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("client")
        .with_request_authorizer(capture);
        let error = client
            .send(Request {
                method: "POST".to_owned(),
                uri: "https://NO-SUCH-EGRESS.INVALID/reply?".to_owned(),
                headers: vec![Header {
                    name: "Content-Type".to_owned(),
                    value: b"application/json; charset=utf-8".to_vec(),
                }],
                body: br#"{"channel":"C0123","thread_ts":"1"}"#.to_vec(),
            })
            .await
            .expect_err("policy refusal, not DNS failure");
        assert_eq!(error.code, ErrorCode::Denied);
        let error = client
            .send(Request {
                method: "POST".to_owned(),
                uri: "https://no-such-egress.invalid/reply".to_owned(),
                headers: vec![
                    Header {
                        name: "CONTENT-TYPE".to_owned(),
                        value: b"application/json".to_vec(),
                    },
                    Header {
                        name: "content-type".to_owned(),
                        value: b"application/problem+json".to_vec(),
                    },
                ],
                body: br#"{"channel":"C0123"}"#.to_vec(),
            })
            .await
            .expect_err("policy refusal with duplicate content type");
        assert_eq!(error.code, ErrorCode::Denied);
        let seen = seen.lock().expect("facts");
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[1].content_type, None);
        assert_eq!(seen[1].headers.len(), 2);
        let facts = &seen[0];
        assert_eq!(facts.method, "POST");
        assert_eq!(facts.host, "no-such-egress.invalid");
        assert_eq!(facts.path, "/reply");
        assert_eq!(facts.query, "");
        assert_eq!(
            facts.headers,
            vec![(
                "content-type".to_owned(),
                b"application/json; charset=utf-8".to_vec()
            )]
        );
        assert_eq!(
            facts.content_type.as_deref(),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(
            facts.body.as_deref(),
            Some(br#"{"channel":"C0123","thread_ts":"1"}"#.as_slice())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_decision_completes_on_the_invocation_thread() {
        let invocation_thread = std::thread::current().id();
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut client = BufferedHttpClient::authorized(
            grant("no-such-egress.invalid".to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("client")
        .with_request_authorizer(std::sync::Arc::new(move |_| {
            sender
                .send(std::thread::current().id())
                .expect("decision observation");
            Err(super::RequestRefusal::Forbid)
        }));
        let result = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "https://no-such-egress.invalid/reply".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await;
        assert!(matches!(
            result,
            Err(super::HttpError {
                code: ErrorCode::Denied,
                ..
            })
        ));
        assert_eq!(
            receiver
                .try_recv()
                .expect("decision completed before the host call returned"),
            invocation_thread,
            "request decision must run inside the calling thread's poll"
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn unmatched_template_and_lowercase_method_never_call_request_hook() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let hook = {
            let calls = Arc::clone(&calls);
            Arc::new(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(super::RequestRefusal::Forbid)
            }) as super::RequestAuthorizer
        };
        let mut client = BufferedHttpClient::authorized(
            slack_replies("127.0.0.1:9"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("client")
        .with_request_authorizer(hook);
        let result = client
            .send(Request {
                method: "POST".to_owned(),
                uri: "http://127.0.0.1:9/api/conversations.replies".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await;
        assert!(matches!(
            result,
            Err(super::HttpError {
                code: ErrorCode::Denied,
                ..
            })
        ));
        let lower_calls = std::sync::Arc::clone(&calls);
        let mut lowercase = BufferedHttpClient::authorized(
            grant("127.0.0.1:9".to_owned(), "get"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("lowercase grant admits the token")
        .with_request_authorizer(std::sync::Arc::new(move |_| {
            lower_calls.fetch_add(1, Ordering::SeqCst);
            Err(super::RequestRefusal::Forbid)
        }));
        let error = lowercase
            .send(Request {
                method: "get".to_owned(),
                uri: "http://127.0.0.1:9/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("lowercase admitted token cannot reach Cedar or the wire");
        assert_eq!(error.code, ErrorCode::Denied);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    fn address(ip: &str, port: u16) -> SocketAddr {
        SocketAddr::new(ip.parse().expect("valid fixture address"), port)
    }

    fn plaintext_hosts(entries: &[&str]) -> PlaintextHosts {
        PlaintextHosts::new(entries).expect("valid fixture host list")
    }

    #[test]
    fn plaintext_reaches_loopback_with_an_empty_allow_list() {
        let empty = PlaintextHosts::default();
        assert!(empty.is_empty());
        assert!(plaintext_permitted(
            "http",
            "localhost",
            &[address("127.0.0.1", 8080)],
            &empty
        ));
        assert!(plaintext_permitted(
            "http",
            "::1",
            &[address("::1", 8080)],
            &empty
        ));
        assert!(!plaintext_permitted(
            "http",
            "rpi.lan",
            &[address("192.168.1.20", 5080)],
            &empty
        ));
    }

    #[test]
    fn plaintext_reaches_a_listed_host_and_nothing_else() {
        let allowed = plaintext_hosts(&["rpi.lan", "openobserve.openobserve.svc"]);
        assert!(plaintext_permitted(
            "http",
            "rpi.lan",
            &[address("192.168.1.20", 5080)],
            &allowed
        ));
        assert!(plaintext_permitted(
            "http",
            "openobserve.openobserve.svc",
            &[address("10.43.7.9", 5080)],
            &allowed
        ));
        for refused in ["evil.rpi.lan", "rpi.lan.evil.test", "lan", "rpi"] {
            assert!(
                !plaintext_permitted("http", refused, &[address("192.168.1.20", 5080)], &allowed),
                "{refused} is not listed"
            );
        }
    }

    #[test]
    fn listed_plaintext_hosts_match_case_insensitively() {
        let allowed = plaintext_hosts(&["RPi.LAN"]);
        assert!(plaintext_permitted(
            "http",
            "rpi.lan",
            &[address("192.168.1.20", 5080)],
            &allowed
        ));
        assert!(allowed.contains("RPI.LAN"));
        assert_eq!(allowed.iter().collect::<Vec<_>>(), vec!["rpi.lan"]);
    }

    #[test]
    fn a_listed_host_does_not_relax_https_or_mixed_loopback_answers() {
        let allowed = plaintext_hosts(&["rpi.lan"]);
        assert!(plaintext_permitted(
            "https",
            "api.example.test",
            &[address("93.184.216.34", 443)],
            &allowed
        ));
        assert!(!plaintext_permitted(
            "http",
            "split.example.test",
            &[address("127.0.0.1", 80), address("93.184.216.34", 80)],
            &allowed
        ));
    }

    #[test]
    fn plaintext_host_entries_must_be_bare_hostnames() {
        for (entry, expected) in [
            ("", PlaintextHostError::Empty),
            ("   ", PlaintextHostError::Empty),
            (
                "http://rpi.lan",
                PlaintextHostError::Scheme {
                    entry: "http://rpi.lan".to_owned(),
                },
            ),
            (
                "rpi.lan/ingest",
                PlaintextHostError::Path {
                    entry: "rpi.lan/ingest".to_owned(),
                },
            ),
            (
                "rpi.lan:5080",
                PlaintextHostError::Port {
                    entry: "rpi.lan:5080".to_owned(),
                },
            ),
            (
                "::1",
                PlaintextHostError::Port {
                    entry: "::1".to_owned(),
                },
            ),
            (
                "*.lan",
                PlaintextHostError::Wildcard {
                    entry: "*.lan".to_owned(),
                },
            ),
            (
                "rpi lan",
                PlaintextHostError::InvalidHost {
                    entry: "rpi lan".to_owned(),
                },
            ),
            (
                "user@rpi.lan",
                PlaintextHostError::InvalidHost {
                    entry: "user@rpi.lan".to_owned(),
                },
            ),
            (
                ".rpi.lan",
                PlaintextHostError::InvalidHost {
                    entry: ".rpi.lan".to_owned(),
                },
            ),
            (
                "rpi.lan.",
                PlaintextHostError::InvalidHost {
                    entry: "rpi.lan.".to_owned(),
                },
            ),
        ] {
            let error = PlaintextHosts::new([entry]).expect_err("{entry} must be refused");
            assert_eq!(error, expected, "{entry}");
        }
        PlaintextHosts::new(["rpi.lan", "http://other.lan"])
            .expect_err("a single invalid entry must refuse the list");
        assert!(plaintext_hosts(&["  rpi.lan  "]).contains("rpi.lan"));
        assert!(plaintext_hosts(&["192.168.1.20"]).contains("192.168.1.20"));
    }

    #[test]
    fn matches_only_exact_authorities() {
        assert!(authority_matches(
            "api.example.test",
            "api.example.test",
            443,
            "https"
        ));
        assert!(authority_matches(
            "api.example.test:8443",
            "api.example.test",
            8443,
            "https"
        ));
        assert!(!authority_matches(
            "example.test",
            "api.example.test",
            443,
            "https"
        ));
        assert!(!authority_matches("127.0.0.1", "127.0.0.1", 80, "http"));
        assert!(authority_matches("127.0.0.1:80", "127.0.0.1", 80, "http"));
    }

    #[test]
    fn renders_ipv6_literal_authorities_with_exactly_one_pair_of_brackets() {
        assert!(authority_matches("[::1]:8080", "::1", 8080, "http"));
        assert!(authority_matches(
            "[2606:4700:4700::1111]",
            "2606:4700:4700::1111",
            443,
            "https"
        ));
        assert!(!authority_matches("[[::1]]:8080", "::1", 8080, "http"));
        assert!(!authority_matches("::1:8080", "::1", 8080, "http"));
    }

    #[test]
    fn rejects_private_and_special_addresses() {
        for ip in [
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            "fd00::1".parse().expect("valid fixture"),
            "2001:db8::1".parse().expect("valid fixture"),
            "2002:7f00:1::1".parse().expect("valid fixture"),
            "3fff::1".parse().expect("valid fixture"),
            "64:ff9b::127.0.0.1".parse().expect("valid fixture"),
        ] {
            assert!(is_forbidden_public_destination(ip), "{ip}");
        }
        assert!(!is_forbidden_public_destination(
            "93.184.216.34".parse().expect("valid fixture")
        ));
        assert!(!is_forbidden_public_destination(
            "2606:4700:4700::1111".parse().expect("valid fixture")
        ));
    }

    #[test]
    fn non_public_https_requires_exact_authority_independent_of_trust() {
        let profile = super::NonPublicHttpsAuthority::new(
            "OpenObserve-TLS.openobserve.svc.cluster.local:5443",
        )
        .expect("valid exact authority");
        assert_eq!(
            profile.authority,
            "openobserve-tls.openobserve.svc.cluster.local:5443"
        );
        for authority in [
            "openobserve-tls.openobserve.svc.cluster.local",
            "openobserve-tls.openobserve.svc.cluster.local:5443/path",
            "*.openobserve.svc.cluster.local:5443",
            "169.254.169.254:5443",
            "openobserve-tls.openobserve.svc.cluster.local:5443@evil.example:443",
            "mail.internal.example",
            "mail.internal.example:",
            "mail.internal.example:0443",
            "user@mail.internal.example:443",
            "mail.internal.example:443/path",
            "10.43.0.1:443",
            "[fd00::1]:443",
        ] {
            assert!(
                super::NonPublicHttpsAuthority::new(authority).is_err(),
                "{authority}"
            );
        }
        for address in ["10.43.0.1", "172.16.0.2", "192.168.1.1", "fd00::1"] {
            assert!(
                super::is_private_unicast(address.parse().unwrap()),
                "{address}"
            );
        }
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "8.8.8.8",
            "::1",
            "fe80::1",
            "2001:db8::1",
        ] {
            assert!(
                !super::is_private_unicast(address.parse().unwrap()),
                "{address}"
            );
        }
        let private = ["10.43.0.1:5443".parse().unwrap()];
        let mixed = [
            "10.43.0.1:5443".parse().unwrap(),
            "8.8.8.8:5443".parse().unwrap(),
        ];
        let public = ["8.8.8.8:443".parse().unwrap()];
        assert!(super::https_addresses_permitted(true, &private));
        assert!(!super::https_addresses_permitted(false, &private));
        assert!(!super::https_addresses_permitted(true, &mixed));
        assert!(!super::https_addresses_permitted(true, &public));
        assert!(super::https_addresses_permitted(false, &public));
    }

    #[test]
    fn rejects_zero_or_overbroad_configuration() {
        let error = BufferedHttpClient::disabled(
            HttpHostCeilings {
                max_headers: 0,
                ..HttpHostCeilings::default()
            },
            Duration::from_secs(1),
        )
        .expect_err("zero native ceiling must fail");
        assert_eq!(
            error,
            ConfigurationError::ZeroCeiling {
                field: "max_headers"
            }
        );

        let error = BufferedHttpClient::authorized(
            HttpConstraints {
                max_requests: 33,
                ..grant("api.example.test".to_owned(), "GET")
            },
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect_err("grant cannot exceed native ceiling");
        assert_eq!(error, ConfigurationError::GrantExceedsCeiling);

        let error = BufferedHttpClient::disabled(HttpHostCeilings::default(), Duration::MAX)
            .expect_err("unrepresentable runtime deadline must fail");
        assert_eq!(error, ConfigurationError::TimeoutOverflow);
    }

    #[test]
    fn rejects_grant_entries_no_authority_can_match() {
        for host in [" api.example.test", "*", "a/b", ""] {
            let error = BufferedHttpClient::authorized(
                grant(host.to_owned(), "GET"),
                HttpHostCeilings::default(),
                Duration::from_secs(1),
            )
            .expect_err("an inexact host must not configure a client");
            assert_eq!(
                error,
                ConfigurationError::InvalidGrant {
                    source: HttpConstraintsError::InvalidHost {
                        value: host.to_owned()
                    }
                }
            );
        }

        let error = BufferedHttpClient::authorized(
            grant("api.example.test".to_owned(), "GET POST"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect_err("an inexact method must not configure a client");
        assert_eq!(
            error,
            ConfigurationError::InvalidGrant {
                source: HttpConstraintsError::InvalidMethod {
                    value: "GET POST".to_owned()
                }
            }
        );
    }

    #[test]
    fn truncates_resolver_fan_out_instead_of_refusing_it() {
        let addresses = (1..=17).map(|last| SocketAddr::from(([192, 0, 2, last], 443)));
        let bounded =
            bounded_addresses(addresses).expect("a large fan-out is truncated, not refused");
        assert_eq!(bounded.len(), MAX_RESOLVED_ADDRESSES);

        let duplicated = (1..=20).map(|_| SocketAddr::from(([192, 0, 2, 1], 443)));
        let bounded = bounded_addresses(duplicated).expect("duplicates collapse before the bound");
        assert_eq!(bounded.len(), 1);

        let error = bounded_addresses(Vec::new()).expect_err("an empty answer is still a failure");
        assert_eq!(error.code, ErrorCode::Dns);
    }

    #[test]
    fn client_builder_failures_are_setup_failures_not_protocol_failures() {
        let error = reqwest::Client::new()
            .get("not an absolute url")
            .build()
            .expect_err("the builder rejects a non-absolute URL");
        assert!(error.is_builder());
        assert_eq!(map_reqwest_error(error).code, ErrorCode::Internal);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sends_extension_methods_duplicate_headers_and_buffered_bodies() {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nX-Value: one\r\nX-Value: two\r\nSet-Cookie: secret=session\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "PROPFIND"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let response = client
            .send(Request {
                method: "PROPFIND".to_owned(),
                uri: format!("http://{authority}/items?private=no"),
                headers: vec![
                    Header {
                        name: "x-probe".to_owned(),
                        value: b"one".to_vec(),
                    },
                    Header {
                        name: "x-probe".to_owned(),
                        value: b"two".to_vec(),
                    },
                ],
                body: b"payload".to_vec(),
            })
            .await
            .expect("bounded request succeeds");

        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok");
        assert_eq!(
            response
                .headers
                .iter()
                .filter(|header| header.name == "x-value")
                .count(),
            2
        );
        assert!(
            response
                .headers
                .iter()
                .all(|header| header.name != "set-cookie")
        );
        let request = server.request();
        assert!(request.starts_with(b"PROPFIND /items?private=no HTTP/1.1\r\n"));
        assert!(request.ends_with(b"\r\n\r\npayload"));
        let evidence = client.into_evidence();
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].authority, authority);
        server.join();
    }

    #[tokio::test]
    async fn every_request_carries_one_user_agent_ending_in_the_host_suffix() {
        for (sent, expected) in [
            (vec![], crate::USER_AGENT_SUFFIX.to_owned()),
            (
                vec!["probe/1"],
                format!("probe/1 {}", crate::USER_AGENT_SUFFIX),
            ),
            (
                vec!["probe/1", "extra/2"],
                format!("probe/1 extra/2 {}", crate::USER_AGENT_SUFFIX),
            ),
        ] {
            let server = LoopbackServer::once(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            );
            let authority = server.authority().to_owned();
            let mut client = BufferedHttpClient::authorized(
                grant(authority.clone(), "GET"),
                HttpHostCeilings::default(),
                Duration::from_secs(5),
            )
            .expect("valid fixture authorization");
            client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("http://{authority}/agent"),
                    headers: sent
                        .into_iter()
                        .map(|value| Header {
                            name: "user-agent".to_owned(),
                            value: value.as_bytes().to_vec(),
                        })
                        .collect(),
                    body: vec![],
                })
                .await
                .expect("bounded request succeeds");
            let request = server.request_text();
            let agents = request
                .lines()
                .filter_map(|line| {
                    line.split_once(':')
                        .filter(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
                        .map(|(_, value)| value.trim())
                })
                .collect::<Vec<_>>();
            assert_eq!(agents, [expected.as_str()]);
            server.join();
        }
    }

    #[tokio::test]
    async fn a_header_map_without_room_for_later_headers_is_refused_and_the_largest_fits() {
        let refused = 24576 - 3;
        let fits = 24576 - 1 - crate::LATER_HEADERS;
        for (count, admitted) in [(24576, false), (refused, false), (fits, true)] {
            let server = LoopbackServer::once(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            );
            let authority = server.authority().to_owned();
            let mut client = BufferedHttpClient::authorized(
                HttpConstraints {
                    max_request_bytes: 1048576,
                    ..grant(authority.clone(), "GET")
                },
                HttpHostCeilings {
                    max_headers: 24576,
                    max_header_bytes: 1048576,
                    ..HttpHostCeilings::default()
                },
                Duration::from_secs(5),
            )
            .expect("valid fixture authorization");
            let result = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("http://{authority}/agent"),
                    headers: (0..count)
                        .map(|index| Header {
                            name: format!("x-{index}"),
                            value: b"x".to_vec(),
                        })
                        .collect(),
                    body: vec![],
                })
                .await;
            if admitted {
                assert_eq!(
                    result.expect("the largest admitted map is sent").status,
                    200
                );
                assert!(
                    server
                        .request_text()
                        .contains(&format!("\r\nx-{}: x\r\n", count - 1))
                );
                server.join();
            } else {
                assert_eq!(
                    result.expect_err("no room for later headers").code,
                    ErrorCode::RequestTooLarge
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_vm_session_response_header_reaches_evidence_only_in_canonical_form() {
        const SESSION: &str = "019a3c2e-7b4d-7c1a-9e2f-0123456789ab";
        let cases = [
            (Some(SESSION), Some(SESSION)),
            (Some("019A3C2E-7B4D-7C1A-9E2F-0123456789AB"), None),
            (Some("019a3c2e-7b4d-4c1a-9e2f-0123456789ab"), None),
            (None, None),
        ];
        for (header, recorded) in cases {
            let session = header
                .map(|value| format!("x-dekopon-vm-session: {value}\r\n"))
                .unwrap_or_default();
            let server = LoopbackServer::once(
                format!("HTTP/1.1 201 Created\r\n{session}Content-Length: 2\r\nConnection: close\r\n\r\n{{}}")
                    .as_bytes(),
            );
            let authority = server.authority().to_owned();
            let mut client = BufferedHttpClient::authorized(
                grant(authority.clone(), "POST"),
                HttpHostCeilings::default(),
                Duration::from_secs(5),
            )
            .expect("valid fixture authorization");
            let response = client
                .send(Request {
                    method: "POST".to_owned(),
                    uri: format!("http://{authority}/v1/sessions"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect("bounded request succeeds");
            let returned = response
                .headers
                .iter()
                .find(|header| header.name == "x-dekopon-vm-session")
                .map(|header| header.value.as_slice());
            assert_eq!(returned, header.map(str::as_bytes));
            let evidence = client.into_evidence();
            assert_eq!(
                evidence[0]
                    .vm_session
                    .as_ref()
                    .map(dekopon_core::VmSession::as_str),
                recorded
            );
            server.join();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_listed_plaintext_host_still_needs_the_authorization_to_allow_it() {
        let ceilings = HttpHostCeilings {
            plaintext_hosts: plaintext_hosts(&["api.example.test"]),
            ..HttpHostCeilings::default()
        };
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                allow_plaintext_loopback: false,
                ..grant("api.example.test:80".to_owned(), "GET")
            },
            ceilings.clone(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://api.example.test/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("a constraint set that forbids plaintext still forbids it");
        assert_eq!(error.code, ErrorCode::Denied);
        assert_eq!(error.message, "plaintext HTTP is not authorized");

        let mut client = BufferedHttpClient::authorized(
            grant("other.example.test:80".to_owned(), "GET"),
            ceilings,
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://api.example.test/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("a listed host the grant does not name is still not a destination");
        assert_eq!(error.code, ErrorCode::Denied);
        assert_eq!(
            error.message,
            "api.example.test:80 isn't open to this command here. Open: other.example.test:80"
        );
    }

    #[tokio::test]
    async fn a_host_refusal_names_a_port_the_open_hosts_exclude_and_keeps_the_message_limit() {
        let many: Vec<String> = (0..40).map(|n| format!("host-{n}.example")).collect();
        for (uri, hosts, expected) in [
            (
                "http://a.example/",
                vec!["a.example".to_owned()],
                "a.example:80 isn't open to this command here. Open: a.example".to_owned(),
            ),
            (
                "https://a.example:8443/",
                vec!["a.example".to_owned()],
                "a.example:8443 isn't open to this command here. Open: a.example".to_owned(),
            ),
            (
                "https://a.example/",
                many.clone(),
                format!(
                    "a.example isn't open to this command here. Open: {}",
                    many.join(", ")
                )[..super::MAX_ERROR_MESSAGE_BYTES]
                    .to_owned(),
            ),
        ] {
            let mut client = BufferedHttpClient::authorized(
                HttpConstraints {
                    allowed_hosts: hosts,
                    ..grant("unused.example".to_owned(), "GET")
                },
                HttpHostCeilings::default(),
                Duration::from_secs(1),
            )
            .unwrap();
            let error = client
                .send(json_request("GET", uri, b""))
                .await
                .unwrap_err();
            assert_eq!(error.message, expected);
            let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation("") else {
                panic!("expected an HTTP denial");
            };
            assert_eq!(denial.detail("").message, format!("GET /: {expected}"));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn denies_other_destinations_and_sensitive_request_headers() {
        let mut client = BufferedHttpClient::authorized(
            grant("127.0.0.1:10".to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://127.0.0.1:9/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("different authority must fail before connection");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(matches!(
            client.policy_violation(),
            Some(PolicyViolation::Denied(_))
        ));

        let mut client = BufferedHttpClient::authorized(
            grant("127.0.0.1:9".to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        for name in ["authorization", "X-Dekopon-VM-Precondition"] {
            let error = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: "http://127.0.0.1:9/".to_owned(),
                    headers: vec![Header {
                        name: name.to_owned(),
                        value: b"Bearer secret".to_vec(),
                    }],
                    body: Vec::new(),
                })
                .await
                .expect_err("guest authorization header must fail before connection");
            assert_eq!(error.code, ErrorCode::InvalidHeader);
            assert_eq!(
                client.policy_violation(),
                Some(&PolicyViolation::InvalidHttpRequest)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn invalid_uris_name_the_rule_they_broke() {
        let mut client = BufferedHttpClient::authorized(
            grant("api.example.test".to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");

        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "/relative/only".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("a relative reference is not an absolute URL");
        assert_eq!(error.code, ErrorCode::InvalidUri);
        assert!(
            error.message.contains("relative URL without a base"),
            "{error}"
        );

        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "https://api.example.test:notaport/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("a malformed port is not an absolute URL");
        assert_eq!(error.code, ErrorCode::InvalidUri);
        assert!(error.message.contains("invalid port number"), "{error}");
        assert!(!error.message.contains("api.example.test"), "{error}");
    }

    fn generated(label: &str) -> String {
        use std::hash::{BuildHasher as _, RandomState};
        let state = RandomState::new();
        format!(
            "{label}-{:016x}{:016x}",
            state.hash_one(1_u8),
            state.hash_one(2_u8)
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_egress_push_rides_each_vm_call_and_its_return_never_reaches_the_guest() {
        let returned = "v1.eyJhcHBsaWVkIjp0cnVlfQ";
        let server = LoopbackServer::serving(
            format!(
                "HTTP/1.1 200 OK\r\n{EGRESS_RETURN_HEADER}: {returned}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            )
            .as_bytes(),
            2,
        );
        let authority = server.authority().to_owned();
        let secret = SecretUseGrant {
            allowed_methods: vec!["POST".to_owned()],
            allowed_paths: vec![HttpPathRule::SegmentPrefix {
                path: "/v1/sessions".to_owned(),
            }],
            max_injections: 2,
            ..secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/v1/sessions")
        };
        let every = generated("v1.every");
        let exec = generated("v1.exec");
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(generated("runner").into_bytes()),
            &secret,
        )
        .expect("valid runner credential")
        .with_egress_push(
            EgressPushHeaders {
                every: Redacted::new(every.clone()),
                exec: Redacted::new(exec.clone()),
            },
            vec![SecretBytes::new(generated("pushed").into_bytes())],
        )
        .expect("valid push");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            HttpConstraints {
                max_requests: 3,
                ..grant(authority.clone(), "POST")
            },
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid secret authorization");

        let forged = client
            .send(Request {
                method: "POST".to_owned(),
                uri: format!("http://{authority}/v1/sessions"),
                headers: vec![Header {
                    name: EGRESS_PUSH_HEADER.to_owned(),
                    value: b"v1.guest".to_vec(),
                }],
                body: Vec::new(),
            })
            .await
            .expect_err("the guest cannot set the push header");
        assert_eq!(forged.code, ErrorCode::InvalidHeader);

        for (path, push) in [("/v1/sessions", &every), ("/v1/sessions/s-1/exec", &exec)] {
            let response = client
                .send(Request {
                    method: "POST".to_owned(),
                    uri: format!("http://{authority}{path}"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect("bounded request succeeds");
            assert!(
                response
                    .headers
                    .iter()
                    .all(|header| header.name != EGRESS_RETURN_HEADER)
            );
            let request = String::from_utf8(server.request()).expect("request is UTF-8");
            let pushes = request
                .lines()
                .filter(|line| line.starts_with(EGRESS_PUSH_HEADER))
                .collect::<Vec<_>>();
            assert_eq!(
                pushes,
                [format!("{EGRESS_PUSH_HEADER}: {push}")],
                "{request}"
            );
        }
        let captured = client.take_egress_returns();
        assert_eq!(
            captured
                .iter()
                .map(|capture| (capture.call, capture.value.expose()))
                .collect::<Vec<_>>(),
            [(0, returned.as_bytes()), (1, returned.as_bytes())]
        );
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_response_reflecting_the_egress_push_is_refused() {
        let push = &generated("v1.reflected");
        let server = LoopbackServer::once(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{push}",
                push.len()
            )
            .as_bytes(),
        );
        let authority = server.authority().to_owned();
        let secret = SecretUseGrant {
            allowed_methods: vec!["POST".to_owned()],
            ..secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/v1/sessions")
        };
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(generated("runner").into_bytes()),
            &secret,
        )
        .expect("valid runner credential")
        .with_egress_push(
            EgressPushHeaders {
                every: Redacted::new(push.clone()),
                exec: Redacted::new(push.clone()),
            },
            Vec::new(),
        )
        .expect("valid push");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.clone(), "POST"),
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid secret authorization");

        let error = client
            .send(Request {
                method: "POST".to_owned(),
                uri: format!("http://{authority}/v1/sessions"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("a reflected push is refused");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(!error.message.contains(push));
        server.join();
    }

    const EXEC: &str = "/v1/sessions/fixture/exec";

    fn vm_client(
        authority: &str,
        header: &str,
        secrets: &[String; 3],
        expires_at: u64,
    ) -> BufferedHttpClient {
        let bearer = SecretUseGrant {
            allowed_methods: vec!["POST".into()],
            allowed_paths: vec![HttpPathRule::SegmentPrefix {
                path: "/v1/sessions".into(),
            }],
            max_injections: 2,
            ..secret_grant(authority, SecretSinkKind::HttpBearer, None, EXEC)
        };
        let logins = secrets[1..]
            .iter()
            .zip(["site", "admin"])
            .map(|(value, name)| {
                let grant = SecretUseGrant {
                    allowed_methods: vec!["POST".into()],
                    ..secret_grant(authority, SecretSinkKind::VmPrecondition, None, EXEC)
                };
                (
                    super::VmLogin {
                        name: name.into(),
                        grant,
                        expires_at: if name == "site" { expires_at } else { u64::MAX },
                    },
                    SecretBytes::new(value.as_bytes().to_vec()),
                )
            })
            .collect();
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(secrets[0].as_bytes().to_vec()),
            &bearer,
        )
        .unwrap()
        .with_vm_preconditions(SecretBytes::new(header.as_bytes().to_vec()), logins)
        .unwrap();
        BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.to_owned(), "POST"),
            bearer,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .unwrap()
    }

    fn vm_request(authority: &str, path: &str) -> Request {
        Request {
            method: "POST".into(),
            uri: format!("http://{authority}{path}"),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    #[tokio::test]
    async fn boot_refuses_echoes_of_the_bearer_each_login_and_the_encoded_header() {
        let secrets = ["runner", "site", "admin"].map(generated);
        let header = generated("v1.header");
        for reflected in secrets.iter().chain([&header]) {
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reflected}",
                reflected.len()
            );
            let server = LoopbackServer::once(response.as_bytes());
            let authority = server.authority();
            let mut client = vm_client(authority, &header, &secrets, u64::MAX);
            let error = client.send(vm_request(authority, EXEC)).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied);
            assert!(
                server
                    .request_text()
                    .contains(&format!("x-dekopon-vm-precondition: {header}"))
            );
            assert!(!format!("{error:?}{:?}", client.into_evidence()).contains(reflected));
            server.join();
        }
    }

    #[tokio::test]
    async fn a_later_request_neither_sends_nor_searches_for_a_boot_login() {
        let secrets = ["runner", "site", "admin"].map(generated);
        let header = generated("v1.header");
        let server = LoopbackServer::sequence(["ok", secrets[1].as_str()].map(|body| {
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        }));
        let authority = server.authority();
        let mut client = vm_client(authority, &header, &secrets, u64::MAX);
        client.send(vm_request(authority, EXEC)).await.unwrap();
        let later = client.send(vm_request(authority, EXEC)).await.unwrap();
        assert_eq!(later.body, secrets[1].as_bytes());
        assert!(server.request_text().contains(&header));
        assert!(!server.request_text().contains("x-dekopon-vm-precondition"));
        server.join();
    }

    #[tokio::test]
    async fn a_bad_scope_or_expired_login_cannot_fall_through_to_a_bare_exec() {
        let secrets = ["runner", "site", "admin"].map(generated);
        let header = generated("v1.header");
        let authority = "127.0.0.1:9";
        for (path, expires_at, expected) in [
            (
                "/v1/sessions/other/exec",
                u64::MAX,
                "site, admin: exec outside login binding (retryable=false)",
            ),
            (EXEC, 0, "site: login expired before exec (retryable=true)"),
            (
                "/v1/sessions/other/exec",
                0,
                "site: login expired before exec (retryable=true); site, admin: exec outside login binding (retryable=false)",
            ),
        ] {
            let mut client = vm_client(authority, &header, &secrets, expires_at);
            for _ in 0..2 {
                let error = client.send(vm_request(authority, path)).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::Denied);
                assert_eq!(error.message, expected);
            }
        }
    }

    fn secret_grant(
        authority: &str,
        sink: SecretSinkKind,
        username: Option<&str>,
        path: &str,
    ) -> SecretUseGrant {
        SecretUseGrant {
            secret: "drn:secret:api/credential".parse().expect("canonical DRN"),
            sink,
            basic_username: username.map(str::to_owned),
            header: None,
            allowed_hosts: vec![authority.to_owned()],
            allowed_methods: vec!["GET".to_owned()],
            allowed_paths: vec![HttpPathRule::Exact {
                path: path.to_owned(),
            }],
            allow_query: false,
            max_injections: 1,
            binding_id: "api-credential".to_owned(),
            map_revision: None,
        }
    }

    fn credential_for(authority: &str) -> BoundCredential {
        BoundCredential::bearer(
            "Bearer",
            Redacted::new("fixture-secret-value".to_owned()),
            vec![authority.to_owned()],
        )
        .expect("valid fixture credential")
    }

    #[test]
    fn bound_credentials_fail_closed_on_structural_problems() {
        let secret = || Redacted::new("fixture-secret-value".to_owned());
        let destinations = || vec!["api.example.test".to_owned()];
        for (scheme, secret, destinations) in [
            ("", secret(), destinations()),
            ("Bea rer", secret(), destinations()),
            ("Bearer", Redacted::new(String::new()), destinations()),
            ("Bearer", Redacted::new("x".repeat(15)), destinations()),
            (
                "Bearer",
                Redacted::new("phrase shaped secret".to_owned()),
                destinations(),
            ),
            (
                "Bearer",
                Redacted::new("tab\tseparated-secret".to_owned()),
                destinations(),
            ),
            ("Bearer", Redacted::new("x".repeat(4097)), destinations()),
            (
                "Bearer",
                Redacted::new("bad\r\nheader-value-here".to_owned()),
                destinations(),
            ),
            ("Bearer", secret(), Vec::new()),
            (
                "Bearer",
                secret(),
                vec!["https://api.example.test/path".to_owned()],
            ),
            ("Bearer", secret(), vec!["*.example.test".to_owned()]),
        ] {
            assert!(matches!(
                BoundCredential::bearer(scheme, secret, destinations),
                Err(ConfigurationError::InvalidCredential { .. })
            ));
        }
        BoundCredential::bearer(
            "Bearer",
            Redacted::new("x".repeat(MIN_CREDENTIAL_BYTES)),
            destinations(),
        )
        .expect("a minimum-length secret is a valid credential");
        let error = BoundCredential::bearer(
            "Bearer",
            Redacted::new("tell-nobody-not-even-once\n".to_owned()),
            destinations(),
        )
        .expect_err("control bytes are refused");
        assert!(!error.to_string().contains("tell-nobody"), "{error}");
    }

    #[test]
    fn drn_credential_identity_commits_the_complete_effective_scope() {
        let original = secret_grant(
            "api.example.test",
            SecretSinkKind::HttpBearer,
            None,
            "/v1/allowed",
        );
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(b"fixture-bearer-token".to_vec()),
            &original,
        )
        .expect("credential");
        let mut swapped = original;
        swapped.allowed_paths = vec![HttpPathRule::Exact {
            path: "/v1/other".to_owned(),
        }];
        let error = BufferedHttpClient::authorized_with_secret_credential(
            grant("api.example.test".to_owned(), "GET"),
            swapped,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect_err("same DRN and binding id cannot hide a swapped scope");
        assert!(matches!(
            error,
            ConfigurationError::InvalidCredential { .. }
        ));
    }

    #[test]
    fn bound_credentials_never_render_their_value() {
        let credential = credential_for("api.example.test");
        let debug = format!("{credential:?}");
        assert!(!debug.contains("fixture-secret-value"), "{debug}");
        assert!(debug.contains("api.example.test"), "{debug}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn injects_a_destination_bound_credential_after_guest_checks() {
        let response: &[u8] =
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        let plain_server = LoopbackServer::once(response);
        let plain_authority = plain_server.authority().to_owned();
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();

        let request_to = |authority: &str| Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/pulls/7"),
            headers: vec![Header {
                name: "x-probe".to_owned(),
                value: b"one".to_vec(),
            }],
            body: Vec::new(),
        };

        let mut plain = BufferedHttpClient::authorized(
            grant(plain_authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        plain
            .send(request_to(&plain_authority))
            .await
            .expect("uncredentialed request succeeds");

        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let facts = std::sync::Arc::clone(&seen);
        let mut credentialed = BufferedHttpClient::authorized_with_credential(
            grant(authority.clone(), "GET"),
            Some(credential_for(&authority)),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization")
        .with_request_authorizer(std::sync::Arc::new(move |request| {
            facts.lock().expect("facts").push(request);
            Ok(())
        }));
        credentialed
            .send(request_to(&authority))
            .await
            .expect("credentialed request succeeds");

        let plain_request =
            String::from_utf8(plain_server.request()).expect("fixture request is UTF-8");
        assert!(
            !plain_request.to_ascii_lowercase().contains("authorization"),
            "{plain_request}"
        );
        let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
        assert!(
            request.contains("authorization: Bearer fixture-secret-value"),
            "{request}"
        );

        let seen = seen.lock().expect("facts");
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0].headers,
            vec![("x-probe".to_owned(), b"one".to_vec())]
        );
        let plain_evidence = plain.into_evidence();
        let evidence = credentialed.into_evidence();
        assert!(!plain_evidence[0].credential_injected);
        assert!(evidence[0].credential_injected);
        let authority_delta = authority.len() as i64 - plain_authority.len() as i64;
        assert_eq!(
            evidence[0].request_bytes as i64 - authority_delta,
            plain_evidence[0].request_bytes as i64
        );

        plain_server.join();
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drn_bound_basic_auth_is_rendered_only_for_the_exact_path() {
        let response: &[u8] =
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let secret = secret_grant(
            &authority,
            SecretSinkKind::HttpBasic,
            Some("userA"),
            "/api/v1/thing",
        );
        let credential =
            BoundCredential::secret_basic(SecretBytes::new(b"fixture-password".to_vec()), &secret)
                .expect("valid Basic credential");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.clone(), "GET"),
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid secret authorization");
        let request = || Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/api/v1/thing"),
            headers: Vec::new(),
            body: Vec::new(),
        };
        client.send(request()).await.expect("exact path succeeds");
        assert_eq!(
            client.send(request()).await.unwrap_err().code,
            ErrorCode::HostCallLimit
        );
        assert_eq!(
            client.policy_violation(),
            Some(&PolicyViolation::HostCallLimit { max_requests: None })
        );
        assert_eq!(
            client.send(request()).await.unwrap_err().code,
            ErrorCode::HostCallLimit
        );
        assert_eq!(
            client.policy_violation(),
            Some(&PolicyViolation::HostCallLimit {
                max_requests: Some(2)
            })
        );
        let request = String::from_utf8(server.request()).expect("request is UTF-8");
        assert!(
            request.contains("authorization: Basic dXNlckE6Zml4dHVyZS1wYXNzd29yZA=="),
            "{request}"
        );
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn secret_scope_denies_path_prefix_confusion_and_queries_before_connection() {
        let secret = secret_grant(
            "127.0.0.1:9",
            SecretSinkKind::HttpBearer,
            None,
            "/api/v1/thing",
        );
        for uri in [
            "http://127.0.0.1:9/api/v1/things",
            "http://127.0.0.1:9/api/v1/thing?reflect=authorization",
            "http://127.0.0.1:9/api/v1/other",
            "http://127.0.0.1:9/api/v1/%74hing",
            "http://127.0.0.1:9\\api\\v1\\thing",
            "http://127.0.0.1:9/api/v1/x/../thing",
            "http://127.0.0.1:9/api//v1/thing",
        ] {
            let credential = BoundCredential::secret_bearer(
                SecretBytes::new(b"fixture-bearer-token".to_vec()),
                &secret,
            )
            .expect("credential");
            let mut client = BufferedHttpClient::authorized_with_secret_credential(
                grant("127.0.0.1:9".to_owned(), "GET"),
                secret.clone(),
                credential,
                HttpHostCeilings::default(),
                Duration::from_secs(1),
            )
            .expect("context");
            let error = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: uri.to_owned(),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect_err("scope confusion is denied");
            assert_eq!(error.code, ErrorCode::Denied, "{uri}");
        }
    }

    fn templated(authority: &str, template: serde_json::Value) -> HttpConstraints {
        HttpConstraints {
            allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
            signed_download: None,
            request_templates: vec![
                serde_json::from_value::<RequestTemplate>(template).expect("template fixture"),
            ],
            ..grant(authority.to_owned(), "GET")
        }
    }

    fn slack_replies(authority: &str) -> HttpConstraints {
        templated(
            authority,
            serde_json::json!({
                "method": "GET",
                "path": "/api/conversations.replies",
                "query": {
                    "pinned": {"channel": "conversation.id", "ts": "conversation.thread"},
                    "allowed": ["limit", "cursor"]
                }
            }),
        )
    }

    fn discord_messages(authority: &str) -> HttpConstraints {
        templated(
            authority,
            serde_json::json!({
                "method": "GET",
                "path": "/channels/{conversation.apiChannel}/messages",
                "query": {"allowed": ["limit", "before"]}
            }),
        )
    }

    fn slots(values: &[(ChatSlot, &str)]) -> ChatSlotValues {
        let mut slots = ChatSlotValues::default();
        for (slot, value) in values {
            slots.insert(*slot, (*value).to_owned());
        }
        slots
    }

    async fn sent_request_line(
        grant: HttpConstraints,
        slots: ChatSlotValues,
        path: &str,
    ) -> String {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: vec![authority.clone()],
                ..grant
            },
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization")
        .with_chat_slots(slots);
        client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}{path}"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("templated request succeeds");
        let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
        server.join();
        request.lines().next().expect("request line").to_owned()
    }

    async fn template_denial(
        grant: HttpConstraints,
        slots: ChatSlotValues,
        method: &str,
        path: &str,
    ) -> super::HttpError {
        template_denial_with_body(grant, slots, method, path, Vec::new(), Vec::new()).await
    }

    async fn template_denial_with_body(
        grant: HttpConstraints,
        slots: ChatSlotValues,
        method: &str,
        path: &str,
        headers: Vec<Header>,
        body: Vec<u8>,
    ) -> super::HttpError {
        let mut client = BufferedHttpClient::authorized(
            grant,
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization")
        .with_chat_slots(slots);
        let error = client
            .send(Request {
                method: method.to_owned(),
                uri: format!("http://127.0.0.1:9{path}"),
                headers,
                body,
            })
            .await
            .expect_err("the request template refuses this request");
        assert_eq!(error.code, ErrorCode::Denied, "{method} {path}");
        assert!(
            error.message.contains("request template"),
            "{method} {path}: {}",
            error.message
        );
        error
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_slack_replies_template_pins_the_attested_channel_and_thread() {
        let line = sent_request_line(
            slack_replies("127.0.0.1:9"),
            slots(&[
                (ChatSlot::ConversationId, "C0123ABC"),
                (ChatSlot::ConversationThread, "1700000000.000100"),
            ]),
            "/api/conversations.replies?limit=5",
        )
        .await;
        assert_eq!(
            line,
            "GET /api/conversations.replies?limit=5&channel=C0123ABC&ts=1700000000.000100 HTTP/1.1"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_slack_replies_template_denies_another_channel_and_unlisted_keys() {
        let attested = slots(&[
            (ChatSlot::ConversationId, "C0123ABC"),
            (ChatSlot::ConversationThread, "1700000000.000100"),
        ]);
        for query in [
            "?channel=C0999ZZZ&limit=5",
            "?ts=1.2",
            "?limit=5&user=U1",
            "?a;channel=C0999ZZZ",
        ] {
            let error = template_denial(
                slack_replies("127.0.0.1:9"),
                attested.clone(),
                "GET",
                &format!("/api/conversations.replies{query}"),
            )
            .await;
            assert_eq!(error.code, ErrorCode::Denied, "{query}");
            assert!(!error.message.contains("C0123ABC"), "{}", error.message);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hook_sees_template_rendered_path_and_pinned_query() {
        use std::sync::{Arc, Mutex};

        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let authority = server.authority().to_owned();
        let grant = templated(
            &authority,
            serde_json::json!({
                "method": "GET",
                "path": "/channels/{conversation.apiChannel}/messages",
                "query": {
                    "pinned": {"channel": "conversation.id"},
                    "allowed": ["limit"]
                }
            }),
        );
        let seen = Arc::new(Mutex::new(Vec::new()));
        let facts = Arc::clone(&seen);
        let mut client = BufferedHttpClient::authorized(
            grant,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("template grant")
        .with_chat_slots(slots(&[
            (ChatSlot::ConversationApiChannel, "1122334455"),
            (ChatSlot::ConversationId, "C0123ABC"),
        ]))
        .with_request_authorizer(Arc::new(move |request| {
            facts.lock().expect("facts").push(request);
            Ok(())
        }));
        client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!(
                    "http://{authority}/channels/%7Bconversation.apiChannel%7D/messages?limit=10"
                ),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("rendered request admitted");
        let facts = seen.lock().expect("facts");
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].path, "/channels/1122334455/messages");
        assert_eq!(facts[0].query, "limit=10&channel=C0123ABC");
        assert!(server.request().starts_with(
            b"GET /channels/1122334455/messages?limit=10&channel=C0123ABC HTTP/1.1\r\n"
        ));
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_discord_template_fills_the_api_channel_into_the_path() {
        let attested = slots(&[(ChatSlot::ConversationApiChannel, "1122334455")]);
        for path in [
            "/channels/{conversation.apiChannel}/messages?limit=10",
            "/channels/%7Bconversation.apiChannel%7D/messages?limit=10",
        ] {
            assert_eq!(
                sent_request_line(discord_messages("127.0.0.1:9"), attested.clone(), path).await,
                "GET /channels/1122334455/messages?limit=10 HTTP/1.1"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_discord_template_denies_another_channel_in_the_path_and_other_methods() {
        let attested = slots(&[(ChatSlot::ConversationApiChannel, "1122334455")]);
        for (method, path) in [
            ("GET", "/channels/9988776655/messages"),
            ("GET", "/channels/{conversation.id}/messages"),
            ("GET", "/channels/{conversation.apiChannel}/messages/1"),
            (
                "GET",
                "/channels/{conversation.apiChannel}/../9988776655/messages",
            ),
            ("POST", "/channels/{conversation.apiChannel}/messages"),
        ] {
            let error = template_denial(
                discord_messages("127.0.0.1:9"),
                attested.clone(),
                method,
                path,
            )
            .await;
            assert_eq!(error.code, ErrorCode::Denied, "{method} {path}");
            assert!(!error.message.contains("1122334455"), "{}", error.message);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_templated_get_with_a_body_is_denied_so_the_body_carries_no_second_channel() {
        let error = template_denial_with_body(
            slack_replies("127.0.0.1:9"),
            slots(&[
                (ChatSlot::ConversationId, "C0123ABC"),
                (ChatSlot::ConversationThread, "1700000000.000100"),
            ]),
            "GET",
            "/api/conversations.replies?limit=5",
            vec![Header {
                name: "content-type".to_owned(),
                value: b"application/x-www-form-urlencoded".to_vec(),
            }],
            b"channel=C0999ZZZ&ts=1.2".to_vec(),
        )
        .await;
        assert!(error.message.contains("takes no body"), "{}", error.message);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_template_slot_the_invocation_lacks_is_denied_before_connection() {
        let error = template_denial(
            slack_replies("127.0.0.1:9"),
            slots(&[(ChatSlot::ConversationId, "C0123ABC")]),
            "GET",
            "/api/conversations.replies",
        )
        .await;
        assert_eq!(error.code, ErrorCode::Denied);
    }

    #[test]
    fn a_drn_bound_bearer_secret_below_the_floor_is_refused() {
        let grant = secret_grant("api.example.test", SecretSinkKind::HttpBearer, None, "/v1");
        let error = BoundCredential::secret_bearer(
            SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES - 1]),
            &grant,
        )
        .expect_err("a short resolved secret is refused");
        assert!(error.to_string().contains("16-byte minimum"), "{error}");
        assert!(!error.to_string().contains('x'), "{error}");
        BoundCredential::secret_bearer(SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES]), &grant)
            .expect("a minimum-length resolved secret is a valid credential");
    }

    #[test]
    fn a_drn_bound_basic_secret_below_the_floor_is_refused() {
        let grant = secret_grant(
            "api.example.test",
            SecretSinkKind::HttpBasic,
            Some("userA"),
            "/v1",
        );
        let error = BoundCredential::secret_basic(
            SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES - 1]),
            &grant,
        )
        .expect_err("a short resolved password is refused");
        assert!(error.to_string().contains("16-byte minimum"), "{error}");
        assert!(!error.to_string().contains('x'), "{error}");
        BoundCredential::secret_basic(SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES]), &grant)
            .expect("a minimum-length resolved password is a valid credential");
    }

    #[tokio::test]
    async fn an_attested_body_must_be_a_strict_json_object_before_request_authorization() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let authority = "control.example.test";
        let valid = br#"{"input":"summarize the thread"}"#.as_slice();
        for (method, rule, path) in [
            (
                "PATCH",
                HttpPathRule::Exact {
                    path: "/v1/settings".to_owned(),
                },
                "/v1/settings",
            ),
            (
                "POST",
                HttpPathRule::SegmentPrefix {
                    path: "/v1/subagents".to_owned(),
                },
                "/v1/subagents/kimi",
            ),
        ] {
            let evaluated = Arc::new(AtomicUsize::new(0));
            let signed = Arc::new(AtomicUsize::new(0));
            let mut secret = secret_grant(authority, SecretSinkKind::HttpBearer, None, path);
            secret.allowed_methods = vec![method.to_owned()];
            secret.allowed_paths = vec![rule];
            let minted = Arc::clone(&signed);
            let credential = BoundCredential::attested_bearer(
                &secret,
                super::AssertionScope::try_from(&secret).unwrap(),
                Arc::new(move |_, _, _| {
                    minted.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            );
            for body in [
                br#"{"set":{"progressDetail":"off"},"set":{}}"#.as_slice(),
                b"not json",
                br#"["summarize the thread"]"#,
                valid,
            ] {
                let evaluated_by_policy = Arc::clone(&evaluated);
                let mut client = BufferedHttpClient::authorized_with_secret_credential(
                    grant(authority.to_owned(), method),
                    secret.clone(),
                    credential.clone(),
                    HttpHostCeilings::default(),
                    Duration::from_secs(5),
                )
                .unwrap()
                .with_request_authorizer(Arc::new(move |facts| {
                    assert_eq!(facts.body.as_deref(), Some(valid));
                    assert_eq!(facts.content_type.as_deref(), Some("application/json"));
                    evaluated_by_policy.fetch_add(1, Ordering::Relaxed);
                    Err(super::RequestRefusal::Forbid)
                }));
                let error = client
                    .send(json_request(
                        method,
                        &format!("https://{authority}{path}"),
                        body,
                    ))
                    .await
                    .unwrap_err();
                assert_eq!(error.code, ErrorCode::Denied);
                assert_eq!(
                    evaluated.load(Ordering::Relaxed),
                    usize::from(body == valid),
                    "{method} {body:?}"
                );
            }
            assert_eq!(signed.load(Ordering::Relaxed), 0, "{method}");
        }
    }

    fn json_request(method: &str, uri: &str, body: &[u8]) -> Request {
        Request {
            method: method.to_owned(),
            uri: uri.to_owned(),
            headers: vec![Header {
                name: "content-type".to_owned(),
                value: b"application/json".to_vec(),
            }],
            body: body.to_vec(),
        }
    }

    fn attested_post_client(
        authority: &str,
        ceilings: HttpHostCeilings,
        issue: super::AssertionIssuer,
    ) -> BufferedHttpClient {
        let mut secret = secret_grant(authority, SecretSinkKind::HttpBearer, None, "/");
        secret.allowed_methods = vec!["POST".to_owned()];
        secret.allowed_paths = vec![HttpPathRule::SegmentPrefix {
            path: "/v1/subagents".to_owned(),
        }];
        let scope = super::AssertionScope::try_from(&secret).unwrap();
        let credential = BoundCredential::attested_bearer(&secret, scope, issue);
        BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.to_owned(), "POST"),
            secret,
            credential,
            ceilings,
            Duration::from_secs(5),
        )
        .unwrap()
    }

    fn fixture_bearer() -> super::AssertionIssuer {
        std::sync::Arc::new(|_, _, _| Some(Redacted::new("fixture-attested-bearer".to_owned())))
    }

    struct ListedLoopback {
        listener: tokio::net::TcpListener,
        acceptor: tokio_rustls::TlsAcceptor,
        authority: String,
        address: SocketAddr,
        ceilings: HttpHostCeilings,
    }

    impl ListedLoopback {
        async fn bind(bind: &str) -> Option<Self> {
            let listener = tokio::net::TcpListener::bind(bind).await.ok()?;
            let address = listener.local_addr().unwrap();
            let authority = format!("localhost:{}", address.port());
            let certified =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            let mut config =
                rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
                    .with_safe_default_protocol_versions()
                    .expect("ring supports the default TLS versions")
                    .with_no_client_auth()
                    .with_single_cert(
                        vec![certified.cert.der().clone()],
                        rustls::pki_types::PrivatePkcs8KeyDer::from(
                            certified.signing_key.serialize_der(),
                        )
                        .into(),
                    )
                    .unwrap();
            config.alpn_protocols = vec![b"h2".to_vec()];
            let ceilings = HttpHostCeilings {
                extra_ca_bundles: std::sync::Arc::new(vec![certified.cert.pem().into_bytes()]),
                non_public_https: std::sync::Arc::new(vec![
                    super::NonPublicHttpsAuthority::new(&authority).unwrap(),
                ]),
                ..HttpHostCeilings::default()
            };
            Some(Self {
                listener,
                acceptor: tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config)),
                authority,
                address,
                ceilings,
            })
        }

        fn resolving_to_itself(&self, client: &mut BufferedHttpClient) {
            client.resolver_answer = Some(vec![self.address]);
        }

        async fn connection(
            &self,
        ) -> h2::server::Connection<
            tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
            bytes::Bytes,
        > {
            let (stream, _) = self.listener.accept().await.unwrap();
            h2::server::handshake(self.acceptor.accept(stream).await.unwrap())
                .await
                .unwrap()
        }

        async fn answer_once(self) -> (http::request::Parts, Vec<u8>) {
            let mut connection = self.connection().await;
            let (request, mut respond) = connection.accept().await.unwrap().unwrap();
            tokio::spawn(async move { while let Some(Ok(_)) = connection.accept().await {} });
            let (parts, mut body) = request.into_parts();
            let mut received = Vec::new();
            while let Some(chunk) = body.data().await {
                let chunk = chunk.unwrap();
                body.flow_control().release_capacity(chunk.len()).unwrap();
                received.extend_from_slice(&chunk);
            }
            respond
                .send_response(http::Response::new(()), true)
                .unwrap();
            (parts, received)
        }

        async fn refuse_every_stream(
            self,
            attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ) {
            loop {
                let mut connection = self.connection().await;
                let attempts = std::sync::Arc::clone(&attempts);
                tokio::spawn(async move {
                    while let Some(Ok((_request, mut respond))) = connection.accept().await {
                        attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                    }
                });
            }
        }
    }

    #[tokio::test]
    async fn an_attested_post_under_its_prefix_signs_the_digest_of_the_body_it_sends() {
        use sha2::{Digest as _, Sha256};
        use std::sync::{Arc, Mutex};

        let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
        let authority = listed.authority.clone();
        let digests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&digests);
        let mut client = attested_post_client(
            &authority,
            listed.ceilings.clone(),
            Arc::new(move |_, _, digest| {
                seen.lock().unwrap().push(digest);
                Some(Redacted::new("fixture-attested-bearer".to_owned()))
            }),
        );
        listed.resolving_to_itself(&mut client);
        let server = tokio::spawn(listed.answer_once());
        let body = br#"{"input":"summarize the thread"}"#;

        let response = client
            .send(json_request(
                "POST",
                &format!("https://{authority}/v1/subagents/kimi-k3.1-pro"),
                body,
            ))
            .await
            .unwrap();

        assert_eq!(response.status, 200);
        let (parts, received) = server.await.unwrap();
        assert_eq!(parts.method, http::Method::POST);
        assert_eq!(parts.uri.path(), "/v1/subagents/kimi-k3.1-pro");
        assert_eq!(
            parts
                .headers
                .get_all("authorization")
                .iter()
                .collect::<Vec<_>>(),
            ["Bearer fixture-attested-bearer"]
        );
        assert_eq!(received, body);
        assert_eq!(
            *digests.lock().unwrap(),
            [Some(<[u8; 32]>::from(Sha256::digest(body)))]
        );
    }

    #[tokio::test]
    async fn a_signed_token_a_later_answer_echoes_is_discarded_when_the_host_picks_the_login() {
        const PATH: &str = "/v1/subagents/kimi";
        for in_header in [true, false] {
            let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
            let authority = listed.authority.clone();
            let mut secret = secret_grant(&authority, SecretSinkKind::HttpBearer, None, PATH);
            secret.allowed_methods = vec!["POST".to_owned()];
            secret.allowed_paths = vec![HttpPathRule::SegmentPrefix {
                path: PATH.to_owned(),
            }];
            secret.max_injections = 2;
            let signed = std::sync::atomic::AtomicU32::new(0);
            let credential = BoundCredential::attested_bearer(
                &secret,
                super::AssertionScope::try_from(&secret).unwrap(),
                std::sync::Arc::new(move |_, _, _| {
                    let nth = signed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Some(Redacted::new(format!("fixture-signed-token-{nth}")))
                }),
            );
            let (logins, mut asked) = crate::HostLogins::queue(vec![secret]);
            let mut client = BufferedHttpClient::authorized(
                HttpConstraints {
                    max_requests: 2,
                    ..grant(authority.clone(), "POST")
                },
                listed.ceilings.clone(),
                Duration::from_secs(5),
            )
            .unwrap()
            .with_host_logins(logins);
            listed.resolving_to_itself(&mut client);
            let server = tokio::spawn(async move {
                let mut connection = listed.connection().await;
                let mut first = None;
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    let token =
                        request.headers()["authorization"].to_str().unwrap()[7..].to_owned();
                    let echoed = first.get_or_insert_with(|| token.clone()).clone();
                    let mut answer = http::Response::new(());
                    let body = if token == echoed {
                        "ok".to_owned()
                    } else if in_header {
                        answer
                            .headers_mut()
                            .insert("x-seen", echoed.parse().unwrap());
                        "ok".to_owned()
                    } else {
                        echoed
                    };
                    respond
                        .send_response(answer, false)
                        .unwrap()
                        .send_data(body.into(), true)
                        .unwrap();
                }
            });
            let uri = format!("https://{authority}{PATH}");

            let calls = async {
                let answered = client.send(json_request("POST", &uri, b"{}")).await;
                assert_eq!(answered.unwrap().body, b"ok");
                let echoed = client.send(json_request("POST", &uri, b"{}")).await;
                assert_eq!(echoed.unwrap_err(), super::stream::echoed());
                assert!(client.evidence.iter().all(|call| call.status == Some(200)));
                drop(client);
            };
            let desk = async {
                while let Some(request) = asked.recv().await {
                    request.answer(Ok(crate::HostLogin::Credential(Box::new(
                        credential.clone(),
                    ))));
                }
            };
            tokio::join!(calls, desk);
            server.abort();
        }
    }

    #[tokio::test]
    async fn an_attested_post_outside_its_segment_prefix_is_refused_before_signing() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let authority = "control.example.test";
        let signed = Arc::new(AtomicUsize::new(0));
        let minted = Arc::clone(&signed);
        let issue: super::AssertionIssuer = Arc::new(move |_, _, _| {
            minted.fetch_add(1, Ordering::Relaxed);
            Some(Redacted::new("fixture-attested-bearer".to_owned()))
        });
        for path in [
            "/v1/subagents-other/kimi",
            "/v1/subagent",
            "/v1",
            "/v2/subagents/kimi",
        ] {
            let mut client =
                attested_post_client(authority, HttpHostCeilings::default(), Arc::clone(&issue));
            client.resolver_answer = Some(vec![address("93.184.216.34", 443)]);
            let error = client
                .send(json_request(
                    "POST",
                    &format!("https://{authority}{path}"),
                    br#"{"input":"summarize the thread"}"#,
                ))
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied, "{path}");
        }
        assert_eq!(signed.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_mail_login_signs_only_its_two_requests_for_an_origin_with_its_port() {
        use std::sync::{Arc, Mutex};

        let authority = "mail.example.test:8443";
        let secret = SecretUseGrant {
            allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
            allowed_paths: ["/jmap/session", "/jmap"]
                .map(|path| HttpPathRule::Exact {
                    path: path.to_owned(),
                })
                .to_vec(),
            max_injections: 3,
            ..secret_grant(authority, SecretSinkKind::HttpBearer, None, "/")
        };
        for (method, target, body, signs) in [
            ("GET", "/jmap/session", "", true),
            ("POST", "/jmap", "{}", true),
            ("GET", "/jmap/session?a=1", "", false),
            ("GET", "/jmap/session?", "", false),
            ("POST", "/jmap?a=1", "{}", false),
            ("GET", "/jmap", "", false),
            ("POST", "/jmap/session", "{}", false),
            ("POST", "/jmap/", "{}", false),
            ("POST", "/jmap/upload/a", "{}", false),
            ("GET", "/jmap/session/", "", false),
            ("GET", "/", "", false),
            ("GET", "/jmap/session", "{}", false),
            ("POST", "/jmap", "not json", false),
            ("POST", "/jmap", "[]", false),
        ] {
            let origins = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::clone(&origins);
            let scope = super::AssertionScope::mail(&secret, Arc::new(|_, _| Ok(()))).unwrap();
            let credential = BoundCredential::attested_bearer(
                &secret,
                scope,
                Arc::new(move |origin, _, _| {
                    seen.lock().unwrap().push(origin.to_owned());
                    None
                }),
            );
            let mut client = BufferedHttpClient::authorized_with_secret_credential(
                HttpConstraints {
                    allowed_methods: secret.allowed_methods.clone(),
                    max_requests: 3,
                    ..grant(authority.to_owned(), "GET")
                },
                secret.clone(),
                credential,
                HttpHostCeilings::default(),
                Duration::from_secs(5),
            )
            .unwrap();
            client.resolver_answer = Some(vec![address("93.184.216.34", 8443)]);
            let error = client
                .send(json_request(
                    method,
                    &format!("https://{authority}{target}"),
                    body.as_bytes(),
                ))
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied, "{method} {target}: {error}");
            let signed: &[String] = if signs {
                &["https://mail.example.test:8443".to_owned()]
            } else {
                &[]
            };
            assert_eq!(*origins.lock().unwrap(), signed, "{method} {target} {body}");
        }
    }

    #[tokio::test]
    async fn an_attested_post_refused_by_http2_is_sent_exactly_once() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
        let authority = listed.authority.clone();
        let mut client =
            attested_post_client(&authority, listed.ceilings.clone(), fixture_bearer());
        listed.resolving_to_itself(&mut client);
        let attempts = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn(listed.refuse_every_stream(Arc::clone(&attempts)));

        client
            .send(json_request(
                "POST",
                &format!("https://{authority}/v1/subagents/kimi"),
                br#"{"input":"summarize the thread"}"#,
            ))
            .await
            .unwrap_err();

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        server.abort();
    }

    async fn a_listed_loopback_answers(listed: ListedLoopback) {
        let uri = format!("https://{}/v1/agent", listed.authority);
        let mut client = BufferedHttpClient::authorized(
            grant(listed.authority.clone(), "GET"),
            listed.ceilings.clone(),
            Duration::from_secs(5),
        )
        .unwrap();
        listed.resolving_to_itself(&mut client);
        let server = tokio::spawn(listed.answer_once());
        let response = client
            .send(Request {
                method: "GET".to_owned(),
                uri,
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(server.await.unwrap().0.uri.path(), "/v1/agent");
    }

    #[tokio::test]
    async fn a_listed_https_authority_reaches_ipv4_and_ipv6_loopback() {
        a_listed_loopback_answers(ListedLoopback::bind("127.0.0.1:0").await.unwrap()).await;
        if let Some(listed) = ListedLoopback::bind("[::1]:0").await {
            a_listed_loopback_answers(listed).await;
        }
    }

    #[tokio::test]
    async fn loopback_https_needs_a_listed_authority_and_an_answer_with_no_public_address() {
        let authority = "localhost:8443";
        let listed = HttpHostCeilings {
            non_public_https: std::sync::Arc::new(vec![
                super::NonPublicHttpsAuthority::new(authority).unwrap(),
            ]),
            ..HttpHostCeilings::default()
        };
        let loopback = address("127.0.0.1", 8443);
        let public = address("93.184.216.34", 8443);
        let beyond_the_dialed_sixteen = (1..=16)
            .map(|last| SocketAddr::from(([127, 0, 0, last], 8443)))
            .chain([public])
            .collect::<Vec<_>>();
        for (label, ceilings, answer) in [
            ("unlisted", HttpHostCeilings::default(), vec![loopback]),
            ("mixed", listed.clone(), vec![loopback, public]),
            ("seventeenth", listed, beyond_the_dialed_sixteen),
        ] {
            let mut client = BufferedHttpClient::authorized(
                grant(authority.to_owned(), "GET"),
                ceilings,
                Duration::from_secs(5),
            )
            .unwrap();
            client.resolver_answer = Some(answer);
            let error = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("https://{authority}/v1/agent"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied, "{label}");
        }
    }

    #[tokio::test]
    async fn a_listed_port_443_opens_a_private_address_on_that_port_only() {
        let ceilings = HttpHostCeilings {
            non_public_https: std::sync::Arc::new(vec![
                super::NonPublicHttpsAuthority::new("mail.internal.example:443").unwrap(),
            ]),
            ..HttpHostCeilings::default()
        };
        for (allowed, uri, port, refused) in [
            (
                "mail.internal.example",
                "https://mail.internal.example/",
                443,
                None,
            ),
            (
                "mail.internal.example:443",
                "https://mail.internal.example:443/",
                443,
                None,
            ),
            (
                "mail.internal.example:8443",
                "https://mail.internal.example:8443/",
                8443,
                Some(ErrorCode::Denied),
            ),
        ] {
            let grant = grant(allowed.to_owned(), "GET");
            let mut client = BufferedHttpClient::authorized(
                grant.clone(),
                ceilings.clone(),
                Duration::from_secs(5),
            )
            .unwrap();
            client.resolver_answer = Some(vec![address("10.43.0.1", port)]);
            let mut request = Request {
                method: "GET".to_owned(),
                uri: uri.to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            };
            let error = client.prepare(&mut request, &grant, None).await.err();
            assert_eq!(error.map(|error| error.code), refused, "{uri}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn direct_credential_echo_is_discarded() {
        let response: &[u8] =
            b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nConnection: close\r\n\r\nfixture-bearer-token";
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let secret = secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/echo");
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(b"fixture-bearer-token".to_vec()),
            &secret,
        )
        .expect("credential");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.clone(), "GET"),
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("context");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/echo"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("an echoed token is never returned");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(!error.message.contains("fixture-bearer-token"), "{error}");
        let evidence = client.into_evidence();
        assert_eq!(evidence[0].status, Some(200));
        assert!(evidence[0].response_bytes > 0);
        server.join();
    }

    fn header_grant(authority: &str) -> SecretUseGrant {
        SecretUseGrant {
            header: Some("X-Api-Key".to_owned()),
            ..secret_grant(authority, SecretSinkKind::HttpHeader, None, "/echo")
        }
    }

    #[test]
    fn a_header_secret_passes_the_bearer_shape_checks() {
        let grant = header_grant("api.example.test");
        for secret in [
            "too-short",
            "sixteen bytes with spaces",
            "sixteen-bytes\r\nx: y",
        ] {
            let error = BoundCredential::secret_header(SecretBytes::new(secret.into()), &grant)
                .expect_err("a malformed key is refused");
            assert!(!error.to_string().contains(secret), "{error}");
        }
        BoundCredential::secret_header(SecretBytes::new(b"fixture-header-key".to_vec()), &grant)
            .expect("a token-shaped key is accepted");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_echoed_header_secret_is_discarded() {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 18\r\nConnection: close\r\n\r\nfixture-header-key",
        );
        let authority = server.authority().to_owned();
        let secret = header_grant(&authority);
        let credential = BoundCredential::secret_header(
            SecretBytes::new(b"fixture-header-key".to_vec()),
            &secret,
        )
        .expect("valid fixture credential");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.clone(), "GET"),
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/echo"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("an echoed key is never returned");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(!error.message.contains("fixture-header-key"), "{error}");
        assert!(
            server
                .request_text()
                .contains("x-api-key: fixture-header-key")
        );
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn legacy_credential_echo_is_discarded() {
        for body in ["fixture-secret-value", "Bearer fixture-secret-value"] {
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let server = LoopbackServer::once(response.as_bytes());
            let authority = server.authority().to_owned();
            let mut client = BufferedHttpClient::authorized_with_credential(
                grant(authority.clone(), "GET"),
                Some(credential_for(&authority)),
                HttpHostCeilings::default(),
                Duration::from_secs(5),
            )
            .expect("valid fixture authorization");
            let error = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("http://{authority}/echo"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect_err("an echoed legacy credential is never returned");
            assert_eq!(error.code, ErrorCode::Denied);
            assert!(!error.message.contains("fixture-secret-value"), "{error}");
            let evidence = client.into_evidence();
            assert_eq!(evidence[0].status, Some(200));
            assert!(evidence[0].credential_injected);
            server.join();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refuses_destinations_outside_the_credential_binding() {
        let mut client = BufferedHttpClient::authorized_with_credential(
            grant("127.0.0.1:9".to_owned(), "GET"),
            Some(credential_for("other.example.test")),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://127.0.0.1:9/".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("unbound destinations are refused, not sent unauthenticated");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(matches!(
            client.policy_violation(),
            Some(PolicyViolation::Denied(_))
        ));
        let evidence = client.into_evidence();
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].authority, "127.0.0.1:9");
        assert_eq!(evidence[0].status, None);
        assert!(!evidence[0].credential_injected);
    }

    fn chatgpt_client(authority: &str, secret_host: &str) -> BufferedHttpClient {
        let secret = secret_grant(
            secret_host,
            SecretSinkKind::HttpBearer,
            None,
            "/images/generations",
        );
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(b"fixture-access-token".to_vec()),
            &secret,
        )
        .and_then(|credential| credential.with_chatgpt_account("acct-fixture"))
        .expect("valid fixture credential");
        BufferedHttpClient::authorized_with_secret_credential(
            grant(authority.to_owned(), "GET"),
            secret,
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chatgpt_subscription_credential_injects_both_headers_outside_accounted_bytes() {
        let response: &[u8] =
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        let plain_server = LoopbackServer::once(response);
        let plain_authority = plain_server.authority().to_owned();
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let request_to = |authority: &str| Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/images/generations"),
            headers: vec![Header {
                name: "x-probe".to_owned(),
                value: b"one".to_vec(),
            }],
            body: Vec::new(),
        };

        let mut plain = BufferedHttpClient::authorized(
            grant(plain_authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        plain
            .send(request_to(&plain_authority))
            .await
            .expect("uncredentialed request succeeds");

        let mut client = chatgpt_client(&authority, &authority);
        client
            .send(request_to(&authority))
            .await
            .expect("credentialed request succeeds");

        let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
        assert!(
            request.contains("authorization: Bearer fixture-access-token"),
            "{request}"
        );
        assert!(
            request.contains("chatgpt-account-id: acct-fixture"),
            "{request}"
        );

        let plain_evidence = plain.into_evidence();
        let evidence = client.into_evidence();
        assert!(evidence[0].credential_injected);
        let authority_delta = authority.len() as i64 - plain_authority.len() as i64;
        assert_eq!(
            evidence[0].request_bytes as i64 - authority_delta,
            plain_evidence[0].request_bytes as i64
        );
        let serialized = serde_json::to_string(&evidence).expect("evidence serializes");
        assert!(!serialized.contains("acct-fixture"), "{serialized}");
        assert!(!serialized.contains("fixture-access-token"), "{serialized}");
        assert!(!serialized.contains("chatgpt"), "{serialized}");

        plain_server.join();
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_guest_chatgpt_account_header_is_refused_with_or_without_a_credential() {
        let forged = || Request {
            method: "GET".to_owned(),
            uri: "http://127.0.0.1:9/images/generations".to_owned(),
            headers: vec![Header {
                name: "chatgpt-account-id".to_owned(),
                value: b"acct-guest-forged".to_vec(),
            }],
            body: Vec::new(),
        };

        let mut client = chatgpt_client("127.0.0.1:9", "127.0.0.1:9");
        let error = client
            .send(forged())
            .await
            .expect_err("a guest-set companion header must be rejected");
        assert_eq!(error.code, ErrorCode::InvalidHeader);

        let mut uncompanioned = BufferedHttpClient::authorized_with_credential(
            grant("127.0.0.1:9".to_owned(), "GET"),
            Some(credential_for("127.0.0.1:9")),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = uncompanioned
            .send(forged())
            .await
            .expect_err("a guest account header is refused beside any credential");
        assert_eq!(error.code, ErrorCode::InvalidHeader);

        let mut unauthenticated = BufferedHttpClient::authorized(
            grant("127.0.0.1:9".to_owned(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = unauthenticated
            .send(forged())
            .await
            .expect_err("a guest account header is refused without a credential");
        assert_eq!(error.code, ErrorCode::InvalidHeader);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chatgpt_subscription_credential_refuses_destinations_outside_its_binding() {
        let mut client = chatgpt_client("127.0.0.1:9", "other.example.test");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://127.0.0.1:9/images/generations".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("unbound destinations are refused, not sent unauthenticated");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(
            client
                .into_evidence()
                .iter()
                .all(|call| !call.credential_injected)
        );
    }

    #[test]
    fn a_chatgpt_account_accompanies_only_a_secret_bearer_and_fails_closed_when_malformed() {
        let bearer = secret_grant("chatgpt.com", SecretSinkKind::HttpBearer, None, "/");
        let token = || SecretBytes::new(b"fixture-access-token".to_vec());
        for account in ["", "acct with space", "acct\u{7f}control"] {
            let error = BoundCredential::secret_bearer(token(), &bearer)
                .and_then(|credential| credential.with_chatgpt_account(account))
                .expect_err("a structurally invalid account identifier is refused");
            let rendered = error.to_string();
            assert!(rendered.contains("account identifier"), "{rendered}");
            assert!(!rendered.contains("fixture-access-token"), "{rendered}");
        }
        let bot = secret_grant("chatgpt.com", SecretSinkKind::HttpBot, None, "/");
        BoundCredential::secret_bot(token(), &bot)
            .and_then(|credential| credential.with_chatgpt_account("acct-fixture"))
            .expect_err("a Bot credential carries no ChatGPT account");
        credential_for("chatgpt.com")
            .with_chatgpt_account("acct-fixture")
            .expect_err("an unbound credential carries no ChatGPT account");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn guest_authorization_is_rejected_not_overwritten_when_a_credential_exists() {
        let mut client = BufferedHttpClient::authorized_with_credential(
            grant("127.0.0.1:9".to_owned(), "GET"),
            Some(credential_for("127.0.0.1:9")),
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://127.0.0.1:9/".to_owned(),
                headers: vec![Header {
                    name: "authorization".to_owned(),
                    value: b"Bearer guest-supplied".to_vec(),
                }],
                body: Vec::new(),
            })
            .await
            .expect_err("guest authorization must still be rejected");
        assert_eq!(error.code, ErrorCode::InvalidHeader);
    }

    #[test]
    fn credential_evidence_flag_defaults_for_old_records_and_serializes_compactly() {
        let old_record = r#"{"method":"GET","authority":"api.example.test:443","requestBytes":10,"responseBytes":20}"#;
        let evidence =
            serde_json::from_str::<HttpCallEvidence>(old_record).expect("old records still parse");
        assert!(!evidence.credential_injected);
        let serialized = serde_json::to_string(&evidence).expect("serializes");
        assert!(!serialized.contains("credentialInjected"), "{serialized}");

        let injected = HttpCallEvidence {
            credential_injected: true,
            ..evidence
        };
        let serialized = serde_json::to_string(&injected).expect("serializes");
        assert!(
            serialized.contains("\"credentialInjected\":true"),
            "{serialized}"
        );
    }

    #[tokio::test]
    async fn an_oversized_request_names_max_request_bytes_and_its_least_size() {
        let mut limited = grant("127.0.0.1:9".to_owned(), "POST");
        limited.max_request_bytes = 64;
        let mut client = BufferedHttpClient::authorized(
            limited,
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "POST".to_owned(),
                uri: "http://127.0.0.1:9/upload".to_owned(),
                headers: Vec::new(),
                body: vec![b'x'; 128],
            })
            .await
            .expect_err("the request bound refuses before sending");
        assert!(matches!(
            error.byte_limit,
            Some(super::ByteLimitExceeded {
                key: super::ByteLimitKey::MaxRequestBytes,
                limit: 64,
                observed,
            }) if observed > 128
        ));
        assert_eq!(
            client.policy_violation(),
            Some(&PolicyViolation::ByteLimit(error.byte_limit))
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn response_headers_over_max_response_bytes_name_the_key() {
        let wire = format!(
            "HTTP/1.1 200 OK\r\nx-pad: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "p".repeat(256)
        );
        let server = LoopbackServer::once(wire.as_bytes());
        let authority = server.authority().to_owned();
        let mut limited = grant(authority.clone(), "GET");
        limited.max_response_bytes = 128;
        let mut client = BufferedHttpClient::authorized(
            limited,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/headers"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("the head alone exceeds the response bound");
        assert_eq!(error.code, ErrorCode::ResponseTooLarge);
        assert!(matches!(
            error.byte_limit,
            Some(super::ByteLimitExceeded {
                key: super::ByteLimitKey::MaxResponseBytes,
                limit: 128,
                observed,
            }) if observed > 128
        ));
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streams_into_response_bound_and_never_follows_redirects() {
        let body = "x".repeat(512);
        let oversized = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let server = LoopbackServer::once(oversized.as_bytes());
        let authority = server.authority().to_owned();
        let mut limited_grant = grant(authority.clone(), "GET");
        limited_grant.max_response_bytes = 128;
        let mut client = BufferedHttpClient::authorized(
            limited_grant,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/large"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("response bound must stop buffering");
        assert_eq!(error.code, ErrorCode::ResponseTooLarge);
        assert!(matches!(
            client.policy_violation(),
            Some(&PolicyViolation::ByteLimit(Some(super::ByteLimitExceeded {
                key: super::ByteLimitKey::MaxResponseBytes,
                limit: 128,
                observed,
            }))) if observed > 128
        ));
        server.join();

        let server = LoopbackServer::once(
            b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let response = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/redirect"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("redirect response is returned without following");
        assert_eq!(response.status, 302);
        assert_eq!(client.into_evidence().len(), 1);
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reaches_ipv6_literal_loopback_destinations() {
        let Some(server) = LoopbackServer::bound(
            "[::1]:0",
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ) else {
            return;
        };
        let authority = server.authority().to_owned();
        assert!(authority.starts_with("[::1]:"), "{authority}");

        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let response = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/items"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("an IPv6 literal loopback destination is reachable");

        assert_eq!(response.status, 200);
        let request = server.request();
        assert!(request.starts_with(b"GET /items HTTP/1.1\r\n"));
        let evidence = client.into_evidence();
        assert_eq!(evidence[0].authority, authority);
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reuses_one_pinned_client_across_calls_to_the_same_authority() {
        // Client-level pinning is deterministic, but whether hyper's connection pool reuses one TCP
        // connection is a background-task race this crate doesn't control, so the fixture tolerates
        // it without requiring it.
        let server = LoopbackServer::pooled(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", 2);
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        for _ in 0..2 {
            let response = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("http://{authority}/items"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect("both calls share one pooled connection");
            assert_eq!(response.status, 200);
        }
        assert_eq!(client.into_evidence().len(), 2);
        server.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_changed_pin_set_builds_a_new_client() {
        let response: &[u8] =
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        let first_server = LoopbackServer::once(response);
        let first = first_server.authority().to_owned();
        let second_server = LoopbackServer::once(response);
        let second = second_server.authority().to_owned();

        let mut grant = grant(first.clone(), "GET");
        grant.allowed_hosts.push(second.clone());
        let mut client = BufferedHttpClient::authorized(
            grant,
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        for (authority, path) in [(&first, "/first"), (&second, "/second")] {
            let response = client
                .send(Request {
                    method: "GET".to_owned(),
                    uri: format!("http://{authority}{path}"),
                    headers: Vec::new(),
                    body: Vec::new(),
                })
                .await
                .expect("each destination is reachable");
            assert_eq!(response.status, 200);
        }

        assert!(
            first_server
                .request()
                .starts_with(b"GET /first HTTP/1.1\r\n")
        );
        assert!(
            second_server
                .request()
                .starts_with(b"GET /second HTTP/1.1\r\n")
        );
        let evidence = client.into_evidence();
        assert_eq!(evidence[0].authority, first);
        assert_eq!(evidence[1].authority, second);
        first_server.join();
        second_server.join();
    }

    #[test]
    fn bounds_and_sanitizes_error_messages() {
        let message = bounded_message(&format!("line one\n{}", "x".repeat(400)));
        assert!(message.len() <= 256);
        assert!(!message.contains('\n'));
    }
}
