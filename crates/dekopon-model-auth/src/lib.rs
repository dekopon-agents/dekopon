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

pub mod chatgpt;
pub mod claude;
mod credential;
pub mod diagnostic;
pub mod http;
#[cfg(test)]
#[path = "../tests/support/mock.rs"]
#[allow(dead_code, reason = "each test crate drives part of the shared server")]
mod mock;
