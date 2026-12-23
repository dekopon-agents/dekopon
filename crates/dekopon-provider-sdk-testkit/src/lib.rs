#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(test, allow(clippy::disallowed_methods))]
#![allow(clippy::disallowed_types, reason = "test fixtures use raw locks")]

mod assets;
mod conformance;
mod signed_download;
mod typed;

pub use dekopon_http_host::test_transport::ObservedRequest;

pub use conformance::{ConformanceError, conformance};
pub use dekopon_broker_host::{BrokerHostLimits, LeftWork, WorkPhase};
pub use dekopon_capability::{AssetConstraints, ChatSlot, RequestTemplate, StorageAccess};
pub use typed::{
    ChildInput, ChildRun, ChildScript, ComponentOutput, Harness, HarnessError, HttpMismatch,
    HttpScript, Native, NativeOutput, Run, Workspace,
};
