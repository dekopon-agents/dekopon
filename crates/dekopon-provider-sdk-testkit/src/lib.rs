#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(test, allow(clippy::disallowed_methods))]
#![allow(clippy::disallowed_types, reason = "test fixtures use raw locks")]

mod assets;
mod conformance;
mod odd_texts;
mod round_trip;
mod signed_download;
mod typed;
pub mod web_socket;
pub use web_socket::SocketScript;

pub use dekopon_http_host::test_transport::ObservedRequest;

pub use conformance::{ConformanceError, conformance};
pub use dekopon_broker_host::BrokerHostLimits;
pub use dekopon_capability::{AssetConstraints, ChatSlot, RequestTemplate, StorageAccess};
pub use odd_texts::odd_texts;
pub use round_trip::{TextFailure, TextReply, check_text_round_trip};
pub use typed::{
    ChildInput, ChildRun, ChildScript, ComponentOutput, Harness, HarnessError, HttpMismatch,
    HttpScript, Native, NativeOutput, Run, Workspace,
};
