#![allow(
    clippy::disallowed_methods,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
mod audit_stdout;
mod check_access;
mod credentials;
mod env_file;
mod examples;
mod gateway_mail;
mod ipc_process;
mod mail_server;
mod probe;
mod provider_skills;
mod refused_start;
mod registry_ca_bundle;
mod secrets;
mod server;

dekopon_test_support::script_worker!();
