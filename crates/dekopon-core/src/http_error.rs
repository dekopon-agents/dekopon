use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpErrorCode {
    InvalidMethod,
    InvalidUri,
    InvalidHeader,
    RequestTooLarge,
    Denied,
    HostCallLimit,
    Dns,
    Connect,
    Tls,
    Timeout,
    Protocol,
    ResponseTooLarge,
    Internal,
}

impl HttpErrorCode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidMethod => "invalid-method",
            Self::InvalidUri => "invalid-uri",
            Self::InvalidHeader => "invalid-header",
            Self::RequestTooLarge => "request-too-large",
            Self::Denied => "denied",
            Self::HostCallLimit => "host-call-limit",
            Self::Dns => "dns",
            Self::Connect => "connect",
            Self::Tls => "tls",
            Self::Timeout => "timeout",
            Self::Protocol => "protocol",
            Self::ResponseTooLarge => "response-too-large",
            Self::Internal => "internal",
        }
    }
}

impl fmt::Display for HttpErrorCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}
