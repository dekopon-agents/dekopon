use axum::{http::StatusCode, response::Response};
use dekopon_broker_protocol::{
    AskedRequest, Attestation, BrokerClient, ClientError, SendQuestion, TraceParent,
};
use dekopon_core::{CapabilityId, InvocationId, ProviderId};

use super::text;

pub(super) struct Question<'a> {
    pub(super) client: BrokerClient,
    pub(super) claim: &'a Attestation,
    pub(super) trace_parent: TraceParent,
    pub(super) invocation: InvocationId,
    pub(super) provider: ProviderId,
}

impl Question<'_> {
    /// Whether the broker would let each request pass, in order. None is sent.
    pub(super) async fn passes(
        &self,
        capability: &CapabilityId,
        requests: &[AskedRequest],
    ) -> Result<Vec<bool>, ClientError> {
        let mut passes = Vec::with_capacity(requests.len());
        for batch in requests.chunks(SendQuestion::MAX_REQUESTS) {
            passes.extend(
                self.client
                    .would_pass(
                        self.claim,
                        self.trace_parent,
                        self.invocation.clone(),
                        SendQuestion {
                            provider: self.provider.clone(),
                            capability: capability.clone(),
                            requests: batch.to_vec(),
                        },
                    )
                    .await?,
            );
        }
        Ok(passes)
    }
}

pub(super) fn unavailable(what: &str) -> Response {
    text(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("{what} could not be checked; try again later"),
    )
}
