mod bind;
mod client;
pub(crate) mod gateways;
mod manifest;
mod request;
pub(crate) mod socket;
mod upload;
pub(crate) mod wire;
pub(crate) mod world;

pub use client::run;
pub use manifest::{FauxlackConfig, ManifestError, ManifestProblem};
pub use world::{Fauxlack, File, Message, PostError, Posted, Server, Thread, Transcript, User};

#[cfg(test)]
mod tests;
