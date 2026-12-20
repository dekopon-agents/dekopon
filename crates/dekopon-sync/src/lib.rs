#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::disallowed_methods))]

mod offload;
mod record;
mod wait;

#[cfg(feature = "offload-tracing")]
pub use offload::OffloadTrace;
pub use offload::{Offload, OffloadError, Pool, offload};
pub use wait::wait;
