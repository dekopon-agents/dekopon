use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum ExitCode {
    #[serde(rename = "xargs-stopped")]
    XargsStopped,
    #[serde(untagged)]
    Code(u8),
}

impl ExitCode {
    pub const SUCCESS: Self = Self::Code(0);
    pub const FAILURE: Self = Self::Code(1);
    pub const SYNTAX: Self = Self::Code(2);
    pub const UNCERTAIN: Self = Self::Code(5);
    pub const TEMPORARY: Self = Self::Code(75);
    pub const TIMEOUT: Self = Self::Code(124);
    pub const CANCELLED: Self = Self::Code(130);
    pub const DENIED: Self = Self::Code(126);
    pub const NOT_FOUND: Self = Self::Code(127);

    #[must_use]
    pub fn from_script_exit(status: i64) -> Self {
        Self::Code(u8::try_from(status.rem_euclid(256)).unwrap_or(0))
    }

    #[must_use]
    pub const fn span_outcome(self) -> dekopon_core::SpanOutcome {
        match self {
            Self::XargsStopped => dekopon_core::SpanOutcome::ExitedNonzero,
            Self::Code(code) => dekopon_core::SpanOutcome::from_exit(code),
        }
    }

    #[must_use]
    pub const fn get(self) -> u8 {
        match self {
            Self::XargsStopped => Self::TIMEOUT.get(),
            Self::Code(code) => code,
        }
    }
}

impl From<ExitCode> for u8 {
    fn from(code: ExitCode) -> Self {
        code.get()
    }
}

impl From<u8> for ExitCode {
    fn from(code: u8) -> Self {
        Self::Code(code)
    }
}

impl std::fmt::Display for ExitCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.get())
    }
}
