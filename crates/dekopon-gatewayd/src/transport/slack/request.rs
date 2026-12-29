use std::time::Duration;

use reqwest::{RequestBuilder, Response, StatusCode, header::HeaderMap};
use serde_json::Value;
use tracing::Span;

use super::slack_error;
use crate::transport::{TransportError, deadline::out_of_time, request_failed};

#[derive(Clone, Copy)]
enum Outcome {
    Ok,
    Refused,
    RateLimited,
    HttpError,
    Redirected,
    Malformed,
    TooLarge,
    Timeout,
    Unconnected,
    Failed,
    Cancelled,
}

impl Outcome {
    const fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Refused => "refused",
            Self::RateLimited => "rate-limited",
            Self::HttpError => "http-error",
            Self::Redirected => "redirected",
            Self::Malformed => "malformed-response",
            Self::TooLarge => "too-large",
            Self::Timeout => "timeout",
            Self::Unconnected => "connect",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn of_error(error: &reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_connect() {
            Self::Unconnected
        } else {
            Self::Failed
        }
    }

    // A successful status settles nothing: Slack's own verdict is in the body.
    fn of_status(status: StatusCode) -> Option<Self> {
        if status == StatusCode::TOO_MANY_REQUESTS {
            Some(Self::RateLimited)
        } else if status.is_redirection() {
            Some(Self::Redirected)
        } else if status.is_success() {
            None
        } else {
            Some(Self::HttpError)
        }
    }
}

struct Request {
    span: Span,
    outcome: Option<Outcome>,
}

impl Request {
    fn settle(&mut self, outcome: Outcome) {
        self.outcome.get_or_insert(outcome);
    }

    // A status already names the outcome, but not over a body that never finished arriving.
    async fn read<T>(
        &mut self,
        body: impl Future<Output = Result<T, reqwest::Error>>,
    ) -> Result<T, TransportError> {
        let by_status = self.outcome.take();
        let read = body.await.map_err(|error| {
            self.settle(Outcome::of_error(&error));
            request_failed(error)
        })?;
        self.outcome = by_status;
        Ok(read)
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        let outcome = self.outcome.unwrap_or_else(|| {
            if out_of_time() {
                Outcome::Timeout
            } else {
                Outcome::Cancelled
            }
        });
        self.span.record("outcome", outcome.label());
    }
}

// Holds the request's span open until the answer has been read.
pub(super) struct Answer {
    request: Request,
    response: Response,
}

pub(super) async fn send(
    method: &str,
    limit: Duration,
    builder: RequestBuilder,
) -> Result<Answer, reqwest::Error> {
    let mut request = Request {
        span: tracing::info_span!(
            "slack.request",
            otel.kind = "client",
            slack.method = method,
            http.response.status_code = tracing::field::Empty,
            slack.error = tracing::field::Empty,
            retry_after_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
        ),
        outcome: None,
    };
    let response = match builder.timeout(limit).send().await {
        Ok(response) => response,
        Err(error) => {
            request.settle(Outcome::of_error(&error));
            return Err(error);
        }
    };
    let status = response.status();
    request
        .span
        .record("http.response.status_code", status.as_u16());
    if status == StatusCode::TOO_MANY_REQUESTS
        && let Some(wait) = requested_wait(response.headers())
    {
        request.span.record(
            "retry_after_ms",
            u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        );
    }
    request.outcome = Outcome::of_status(status);
    Ok(Answer { request, response })
}

pub(super) fn requested_wait(headers: &HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

impl Answer {
    pub(super) fn span(&self) -> &Span {
        &self.request.span
    }

    pub(super) fn status(&self) -> StatusCode {
        self.response.status()
    }

    pub(super) fn headers(&self) -> &HeaderMap {
        self.response.headers()
    }

    pub(super) fn content_length(&self) -> Option<u64> {
        self.response.content_length()
    }

    // For a file's bytes, which carry no verdict beyond the status and the end of the body.
    pub(super) fn accepted(&mut self) {
        self.request.settle(Outcome::Ok);
    }

    pub(super) fn too_large(&mut self) {
        self.request.settle(Outcome::TooLarge);
    }

    pub(super) async fn chunk(
        &mut self,
    ) -> Result<Option<impl std::ops::Deref<Target = [u8]> + use<>>, TransportError> {
        self.request.read(self.response.chunk()).await
    }

    pub(super) async fn json(mut self, max_bytes: usize) -> Result<Value, TransportError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            if chunk.len() > max_bytes - bytes.len() {
                self.too_large();
                return Err(TransportError::AssetTooLarge {
                    size: bytes.len().saturating_add(chunk.len()) as u64,
                    limit: max_bytes as u64,
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        parse(&mut self.request, &bytes)
    }
}

fn parse(request: &mut Request, bytes: &[u8]) -> Result<Value, TransportError> {
    let body = serde_json::from_slice::<Value>(bytes).map_err(|error| {
        request.settle(Outcome::Malformed);
        TransportError::MalformedResponse(error)
    })?;
    match body["ok"].as_bool() {
        Some(true) => request.settle(Outcome::Ok),
        Some(false) => {
            request.settle(Outcome::Refused);
            request
                .span
                .record("slack.error", &*slack_error(&body).logged());
        }
        None => request.settle(Outcome::Malformed),
    }
    Ok(body)
}
