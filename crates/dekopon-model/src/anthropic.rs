mod request;
mod stream;

use std::{ops::ControlFlow, time::Duration};

use dekopon_core::Redacted;

use crate::{
    body::SliceBody,
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{Billing, InferenceError, RequestError, TransportFailure},
    http::{InferenceHttp, Progress},
    inference::{Attempt, GenerateRequest, Provider},
    model::{AssistantTurn, Backend, DEFAULT_MAX_OUTPUT_TOKENS, ModelKey},
    stream::TurnEvent,
};

pub const ENDPOINT: &str = "https://api.anthropic.com";

pub struct AnthropicClient {
    http: InferenceHttp,
    endpoint: String,
    name: String,
    model: String,
    key: Redacted<String>,
}

impl AnthropicClient {
    pub fn new(
        name: &str,
        model: &str,
        key: String,
        timeout: Duration,
        ca_bundles: &[Redacted<String>],
    ) -> Result<Self, InferenceError> {
        if model.trim().is_empty() {
            return Err(RequestError::EmptyModel.into());
        }
        if key.trim().is_empty() {
            return Err(RequestError::EmptyCredential.into());
        }
        Ok(Self {
            http: InferenceHttp::new(timeout, ca_bundles)?,
            endpoint: format!("{ENDPOINT}/v1/messages"),
            name: name.into(),
            model: model.into(),
            key: Redacted::new(key),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_loopback_endpoint(mut self, origin: &str) -> Result<Self, InferenceError> {
        let origin = crate::loopback::endpoint(origin)?;
        self.endpoint = format!("{}/v1/messages", origin.trim_end_matches('/'));
        Ok(self)
    }

    pub(crate) fn model_key(&self) -> ModelKey {
        ModelKey::new(Backend::Anthropic, &self.model)
    }

    async fn exchange(
        &self,
        request: GenerateRequest<'_>,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &TurnControl,
        progress: &mut Progress,
    ) -> Result<AssistantTurn, InferenceError> {
        let span = tracing::Span::current();
        span.record("model.stream", true);
        span.record("cache.style", "explicitPrefix");
        span.record(
            "gen_ai.request.max_tokens",
            i64::from(DEFAULT_MAX_OUTPUT_TOKENS.get()),
        );
        let secrets = DiagnosticSecrets::new(Some(&self.key));
        let chunks = control.run(request::encode(&self.model, request)).await??;
        let mut key =
            http::HeaderValue::from_str(self.key.expose()).map_err(RequestError::InvalidApiKey)?;
        key.set_sensitive(true);
        let post = self
            .http
            .post(&self.endpoint)
            .header("x-api-key", key)
            .header("anthropic-version", "2023-06-01")
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .body(reqwest::Body::wrap(
                SliceBody::new(&chunks)
                    .map_err(TransportFailure::Body)?
                    .marking(&progress.request),
            ));
        let response = self
            .http
            .send(post, control, secrets)
            .await?
            .check(control, secrets)
            .await
            .map_err(|mut error| {
                if let InferenceError::Provider(failure) = &mut error
                    && failure.status == Some(400)
                    && failure
                        .diagnostic
                        .trim()
                        .strip_prefix("Your credit balance is too low")
                        .is_some_and(|tail| {
                            tail.is_empty() || tail.starts_with('.') || tail.starts_with(" to ")
                        })
                {
                    failure.billing = Billing::OutOfCredit;
                }
                error
            })?;
        response.require_sse(secrets)?;
        stream::read(response, control, progress, secrets, observe)
            .await
            .map(|turn| turn.with_model_key(self.model_key()))
    }
}

impl Provider for AnthropicClient {
    async fn attempt<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Attempt {
        self.http
            .generation(
                (&self.name, &self.model),
                Backend::Anthropic,
                "messages",
                request.options,
                async {
                    let mut progress = Progress::new();
                    let result = self
                        .exchange(request, observe, control, &mut progress)
                        .await;
                    (result, progress)
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests;
