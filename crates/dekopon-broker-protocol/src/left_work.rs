use std::{fmt, sync::Arc};

use dekopon_core::{CapabilityId, SecretDrn, SecretUseProposal};
pub use dekopon_provider_sdk::provider::WorkPhase;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Attestation;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LeftWork {
    pub phase: WorkPhase,
    pub capability: CapabilityId,
    pub input: Value,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkLogin {
    Default(SecretDrn),
    Named(SecretUseProposal),
}

type Declare = dyn Fn(&Attestation, LeftWork, Option<WorkLogin>) + Send + Sync;

#[derive(Clone)]
pub struct WorkSink(Arc<Declare>);

impl WorkSink {
    pub fn new(
        declare: impl Fn(&Attestation, LeftWork, Option<WorkLogin>) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(declare))
    }

    pub(super) fn declare(&self, claim: &Attestation, work: LeftWork, login: Option<WorkLogin>) {
        (self.0)(claim, work, login);
    }
}

impl fmt::Debug for WorkSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("WorkSink").finish_non_exhaustive()
    }
}
