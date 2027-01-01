use crate::{
    body::RequestStart,
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{
        AuthError, FailureClass, FailurePhase, InferenceError, ProtocolFailure, ProviderFailure,
        RateLimitError, RequestError, TransportFailure, Upstream, WireError,
    },
    inference::{Attempt, AttemptTiming, StreamEvent},
    model::{AssistantTurn, Backend, CompletionOptions, MAX_ERROR_BODY_BYTES},
    sse::{SseEvent, SseFramer, read_async_stream},
};
use dekopon_core::SpanOutcome;
pub(crate) use dekopon_model_auth::http::MAX_BUFFERED_BYTES;
use dekopon_model_auth::http::retry_after;
use dekopon_telemetry::egress::{Timeout, client_builder};
use std::{future::Future, ops::ControlFlow, time::Duration};
use tokio::time::Instant;
use tracing::Instrument as _;

pub(crate) fn record_phase(phase: FailurePhase) {
    tracing::Span::current().record("error.phase", phase.as_str());
}

pub fn egress_client(
    timeout: Duration,
    extra_ca_bundles: &[dekopon_core::Redacted<String>],
) -> Result<reqwest::Client, InferenceError> {
    egress_client_from(reqwest::Client::builder(), timeout, extra_ca_bundles)
}

fn egress_client_from(
    builder: reqwest::ClientBuilder,
    timeout: Duration,
    extra_ca_bundles: &[dekopon_core::Redacted<String>],
) -> Result<reqwest::Client, InferenceError> {
    if timeout.is_zero() {
        return Err(RequestError::ZeroTimeout.into());
    }
    let mut builder = client_builder(
        builder.use_rustls_tls(),
        Timeout::Connect(timeout.min(Duration::from_secs(10))),
        concat!("dekopon-model/", env!("CARGO_PKG_VERSION")),
        [],
    );
    for pem in extra_ca_bundles {
        let certificates = reqwest::Certificate::from_pem_bundle(pem.expose().as_bytes())
            .map_err(|_error| RequestError::InvalidCaBundle)?;
        if certificates.is_empty() {
            return Err(RequestError::InvalidCaBundle.into());
        }
        for certificate in certificates {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder
        .build()
        .map_err(|source| http_failure(FailurePhase::BeforeSend, None, source))
}

#[derive(Clone)]
pub(crate) struct InferenceHttp {
    client: reqwest::Client,
}

impl InferenceHttp {
    pub(crate) fn new(
        timeout: Duration,
        extra_ca_bundles: &[dekopon_core::Redacted<String>],
    ) -> Result<Self, InferenceError> {
        egress_client(timeout, extra_ca_bundles).map(|client| Self { client })
    }

    pub(crate) fn client(&self) -> reqwest::Client {
        self.client.clone()
    }

    pub(crate) fn post(&self, endpoint: &str) -> reqwest::RequestBuilder {
        self.client.post(endpoint)
    }

    pub(crate) async fn send(
        &self,
        request: reqwest::RequestBuilder,
        control: &TurnControl,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<InferenceResponse, InferenceError> {
        let started = Instant::now();
        let response = control
            .run(request.send())
            .await
            .inspect_err(|_| record_phase(FailurePhase::AwaitingHeaders))?
            .map_err(|source| http_failure(FailurePhase::AwaitingHeaders, None, source))?;
        tracing::Span::current().record("timing.headers_ms", millis(started.elapsed()));
        let mut context = ProviderFailure::new(response.status().as_u16(), "");
        context.phase = FailurePhase::AwaitingHeaders;
        context.request_id = response
            .headers()
            .get("x-request-id")
            .or_else(|| response.headers().get("request-id"))
            .and_then(|value| value.to_str().ok())
            .map(|value| secrets.sanitize(value));
        let span = tracing::Span::current();
        span.record(
            "http.response.status_code",
            i64::from(response.status().as_u16()),
        );
        if let Some(request_id) = &context.request_id {
            span.record("provider.request_id", request_id);
        }
        context.retry_after = retry_after(&response);
        Ok(InferenceResponse { response, context })
    }

    pub(crate) async fn generation(
        &self,
        (name, model): (&str, &str),
        backend: Backend,
        dialect: &str,
        options: &CompletionOptions,
        operation: impl Future<Output = (Result<AssistantTurn, InferenceError>, Progress)> + Send,
    ) -> Attempt {
        let (backend, provider) = backend.trace_names();
        let session = options.session.as_ref();
        let conversation = session.map(|session| &session.conversation);
        let span = tracing::info_span!(
            "model.complete",
            otel.kind = "client",
            gen_ai.operation.name = "chat",
            gen_ai.provider.name = provider,
            gen_ai.agent.name = session.map(|session| session.agent.as_str()),
            gen_ai.conversation.id = conversation.and_then(|conversation| conversation.history_id.as_deref()),
            conversation.id = conversation.map(|conversation| conversation.id.as_str()),
            conversation.kind = conversation.map(|conversation| conversation.kind),
            // Absent parts read as empty, exactly as `gateway.turn` writes them.
            conversation.container = conversation
                .map(|conversation| conversation.container.as_deref().unwrap_or_default()),
            conversation.thread =
                conversation.map(|conversation| conversation.thread.as_deref().unwrap_or_default()),
            gen_ai.request.model = model,
            model.name = name,
            model.backend = backend,
            model.dialect = dialect,
            model.stream = tracing::field::Empty,
            cache.style = tracing::field::Empty,
            tool_choice = tracing::field::Empty,
            parallel_tool_calls = tracing::field::Empty,
            gen_ai.response.model = tracing::field::Empty,
            model.upstream = tracing::field::Empty,
            model.upstream_code = tracing::field::Empty,
            gen_ai.response.id = tracing::field::Empty,
            timing.total_ms = tracing::field::Empty,
            http.request.body.size = tracing::field::Empty,
            timing.body_started_ms = tracing::field::Empty,
            timing.body_sent_ms = tracing::field::Empty,
            timing.headers_ms = tracing::field::Empty,
            timing.first_event_ms = tracing::field::Empty,
            timing.first_content_ms = tracing::field::Empty,
            stream.first_delta_ms = tracing::field::Empty,
            stream.deltas = tracing::field::Empty,
            response.bytes = tracing::field::Empty,
            tool_call.count = tracing::field::Empty,
            gen_ai.usage.input_tokens = tracing::field::Empty,
            gen_ai.usage.cache_read.input_tokens = tracing::field::Empty,
            gen_ai.usage.cache_write.input_tokens = tracing::field::Empty,
            usage.cost = tracing::field::Empty,
            usage.upstream_inference_cost = tracing::field::Empty,
            usage.upstream_inference_prompt_cost = tracing::field::Empty,
            usage.upstream_inference_completions_cost = tracing::field::Empty,
            gen_ai.request.max_tokens = tracing::field::Empty,
            gen_ai.request.temperature = tracing::field::Empty,
            gen_ai.request.top_p = tracing::field::Empty,
            gen_ai.request.reasoning.level = options.effort.map(dekopon_core::Effort::label),
            routing.allow_fallbacks = tracing::field::Empty,
            routing.require_parameters = tracing::field::Empty,
            routing.only = tracing::field::Empty,
            cache.ttl = tracing::field::Empty,
            gen_ai.usage.output_tokens = tracing::field::Empty,
            gen_ai.usage.reasoning.output_tokens = tracing::field::Empty,
            usage.total_tokens = tracing::field::Empty,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
            error.type = tracing::field::Empty,
            error.class = tracing::field::Empty,
            error.phase = tracing::field::Empty,
            http.response.status_code = tracing::field::Empty,
            provider.code = tracing::field::Empty,
            provider.error_type = tracing::field::Empty,
            provider.request_id = tracing::field::Empty,
            finish.reason = tracing::field::Empty,
            stream.events = tracing::field::Empty,
            reasoning.items = tracing::field::Empty,
            tool_call.skipped = tracing::field::Empty,
            delta.unrecognized = tracing::field::Empty,
            output.partial = tracing::field::Empty,
        );
        let started = Instant::now();
        let (result, progress) = operation.instrument(span.clone()).await;
        let elapsed = started.elapsed();
        span.record("timing.total_ms", millis(elapsed));
        let usage = match &result {
            Ok(turn) => {
                SpanOutcome::Succeeded.record(&span);
                span.record("tool_call.count", turn.tool_calls.len());
                turn.usage
            }
            Err(error) => {
                record_failure(&span, error);
                progress.usage
            }
        };
        if let Some(usage) = usage {
            record_usage(&span, usage);
        }
        progress.finish(&span, result, elapsed)
    }
}

fn record_failure(span: &tracing::Span, error: &InferenceError) {
    let context = error.provider_failure();
    let status = context.and_then(ProviderFailure::effective_status);
    let class = error.class();
    let outcome = match class {
        _ if context.is_some_and(ProviderFailure::refused_by_policy) => {
            SpanOutcome::RefusedByService
        }
        Some(FailureClass::OutOfCredit | FailureClass::ContextTooLong) => SpanOutcome::OverLimit,
        None if context.is_some_and(ProviderFailure::rate_limited) => SpanOutcome::OverLimit,
        None => match error {
            InferenceError::RateLimited(_)
            | InferenceError::OverBudget(_)
            | InferenceError::Protocol(
                ProtocolFailure::BufferedTooLarge | ProtocolFailure::StreamTooLarge,
            ) => SpanOutcome::OverLimit,
            InferenceError::DeadlineExceeded => SpanOutcome::TimedOut,
            InferenceError::Cancelled => SpanOutcome::Cancelled,
            InferenceError::Authentication(_)
            | InferenceError::Transport(_)
            | InferenceError::Provider(_)
            | InferenceError::Protocol(_)
            | InferenceError::Attachment(_)
            | InferenceError::InvalidRequest(_)
            | InferenceError::Unsaved(_) => status
                .and_then(SpanOutcome::http_error)
                .unwrap_or(SpanOutcome::Failed),
        },
    };
    outcome.record(span);
    if let Some(status @ 400..=599) = status {
        span.record("error.type", tracing::field::display(status));
    } else {
        span.record("error.type", error.kind().as_str());
    }
    // Only the local transport chain is safe to describe, and a description marks a fault.
    if outcome.is_fault()
        && let InferenceError::Transport(TransportFailure::Http { context, .. }) = error
    {
        span.record(
            "otel.status_description",
            dekopon_core::bounded_attribute(&context.diagnostic).as_ref(),
        );
    }
    if let Some(class) = class {
        span.record("error.class", class.as_str());
    }
    if matches!(
        error,
        InferenceError::InvalidRequest(_)
            | InferenceError::Attachment(_)
            | InferenceError::Authentication(AuthError::Credential(_) | AuthError::Aws(_))
            | InferenceError::Transport(
                TransportFailure::Encoding(_)
                    | TransportFailure::Blocking(_)
                    | TransportFailure::Body(_)
                    | TransportFailure::Credential(_)
            )
    ) {
        span.record("error.phase", FailurePhase::BeforeSend.as_str());
    }
    if let Some(context) = context {
        record_provider_failure(span, context);
    }
}

fn record_usage(span: &tracing::Span, usage: dekopon_model_token_governor::ModelUsage) {
    for (key, value) in [
        ("gen_ai.usage.input_tokens", usage.input_tokens),
        (
            "gen_ai.usage.cache_read.input_tokens",
            usage.cached_input_tokens,
        ),
        (
            "gen_ai.usage.cache_write.input_tokens",
            usage.cache_write_tokens,
        ),
        ("gen_ai.usage.output_tokens", usage.output_tokens),
        (
            "gen_ai.usage.reasoning.output_tokens",
            usage.reasoning_output_tokens,
        ),
        ("usage.total_tokens", usage.total_tokens),
    ] {
        if let Some(value) = value {
            span.record(key, i64::try_from(value).unwrap_or(i64::MAX));
        }
    }
}

fn record_provider_failure(span: &tracing::Span, context: &ProviderFailure) {
    span.record("error.phase", context.phase.as_str());
    if let Some(code) = &context.code {
        span.record("provider.code", code);
    }
    if let Some(id) = &context.request_id {
        span.record("provider.request_id", id);
    }
    let upstream = context.upstream_fields();
    for (field, name) in [
        ("model.upstream", upstream.provider),
        ("model.upstream_code", upstream.code),
        ("provider.error_type", upstream.error_type),
    ] {
        if let Some(name) = name {
            span.record(field, name);
        }
    }
}

pub(crate) struct InferenceResponse {
    response: reqwest::Response,
    context: ProviderFailure,
}

pub(crate) struct ResponseContext(ProviderFailure);

impl ResponseContext {
    pub(crate) fn finish(
        self,
        result: Result<AssistantTurn, InferenceError>,
    ) -> Result<AssistantTurn, InferenceError> {
        result
            .inspect_err(|_| record_phase(FailurePhase::ReadingBody))
            .map_err(|error| response_context(error, self.0))
    }
}

impl InferenceResponse {
    pub(crate) async fn chunk(
        &mut self,
        control: &TurnControl,
    ) -> Result<Option<bytes::Bytes>, InferenceError> {
        control
            .run(self.response.chunk())
            .await?
            .map_err(|source| http_failure(FailurePhase::ReadingBody, self.context.status, source))
    }

    pub(crate) fn status(&self) -> u16 {
        self.response.status().as_u16()
    }

    pub(crate) fn require_sse(&self, secrets: DiagnosticSecrets<'_>) -> Result<(), InferenceError> {
        let content_type = self
            .response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if !content_type
            .to_ascii_lowercase()
            .starts_with("text/event-stream")
        {
            let shown = if content_type.is_empty() {
                "no content type".to_owned()
            } else {
                format!("`{}`", secrets.sanitize(content_type))
            };
            record_phase(FailurePhase::ReadingBody);
            return Err(ProtocolFailure::UnexpectedContentType(shown).into());
        }
        Ok(())
    }

    pub(crate) async fn buffered(
        mut self,
        control: &TurnControl,
        decode: impl FnOnce(&[u8]) -> Result<AssistantTurn, InferenceError> + Send,
    ) -> Result<AssistantTurn, InferenceError> {
        let mut bytes = Vec::new();
        let record_bytes = |bytes: &[u8]| {
            tracing::Span::current().record("response.bytes", bytes.len());
        };
        loop {
            let chunk = match control.run(self.response.chunk()).await.inspect_err(|_| {
                record_bytes(&bytes);
                record_phase(FailurePhase::ReadingBody);
            })? {
                Ok(chunk) => chunk,
                Err(source) => {
                    record_bytes(&bytes);
                    return Err(response_context(
                        http_failure(FailurePhase::ReadingBody, self.context.status, source),
                        self.context,
                    ));
                }
            };
            let Some(chunk) = chunk else {
                break;
            };
            if chunk.len() > MAX_BUFFERED_BYTES - bytes.len() {
                record_bytes(&bytes);
                record_phase(FailurePhase::ReadingBody);
                return Err(ProtocolFailure::BufferedTooLarge.into());
            }
            bytes.extend_from_slice(&chunk);
        }
        record_bytes(&bytes);
        control
            .check()
            .inspect_err(|_| record_phase(FailurePhase::ReadingBody))?;
        ResponseContext(self.context).finish(decode(&bytes))
    }

    pub(crate) async fn check(
        self,
        control: &TurnControl,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<Self, InferenceError> {
        self.check_upstream(control, secrets, |_| None).await
    }

    pub(crate) async fn check_upstream(
        mut self,
        control: &TurnControl,
        secrets: DiagnosticSecrets<'_>,
        upstream: impl FnOnce(&[u8]) -> Option<Upstream> + Send,
    ) -> Result<Self, InferenceError> {
        if self.response.status().is_success() {
            return Ok(self);
        }
        let mut bytes = Vec::new();
        let record_bytes = |bytes: &[u8]| {
            tracing::Span::current().record("response.bytes", bytes.len());
        };
        let limit = MAX_ERROR_BODY_BYTES as usize + 1;
        while bytes.len() < limit {
            let chunk = control.run(self.response.chunk()).await.inspect_err(|_| {
                record_bytes(&bytes);
                record_phase(FailurePhase::ReadingBody);
            })?;
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(source) => {
                    record_bytes(&bytes);
                    self.context.phase = FailurePhase::ReadingBody;
                    let source = source.without_url();
                    self.context.diagnostic =
                        secrets.sanitize(&dekopon_core::error_chain(&source)).into();
                    return Err(TransportFailure::Http {
                        context: self.context,
                        source,
                    }
                    .into());
                }
            };
            let Some(chunk) = chunk else {
                break;
            };
            bytes.extend_from_slice(&chunk[..chunk.len().min(limit - bytes.len())]);
        }
        record_bytes(&bytes);
        let truncated = bytes.len() == limit;
        self.context.phase = FailurePhase::ReadingBody;
        self.context.diagnostic = if truncated {
            secrets.sanitize_truncated(&bytes)
        } else {
            secrets.sanitize(&String::from_utf8_lossy(&bytes))
        }
        .into();
        #[derive(serde::Deserialize)]
        struct Envelope {
            error: WireError,
        }
        if !truncated && let Ok(Envelope { error }) = serde_json::from_slice(&bytes) {
            error.describe(&mut self.context, secrets);
            if let Some(message) = error.message {
                self.context.diagnostic = secrets.sanitize(&message).into();
            }
        }
        if let Some(upstream) = upstream(&bytes) {
            self.context = self.context.with_upstream(upstream);
        }
        Err(match self.status() {
            401 | 403 => AuthError::Provider(self.context).into(),
            429 => RateLimitError(self.context).into(),
            _ => self.context.into(),
        })
    }

    pub(crate) async fn sse(
        self,
        control: &TurnControl,
        progress: &mut Progress,
        on_event: &mut (
                 impl FnMut(SseEvent<'_>, &mut Progress) -> Result<ControlFlow<()>, InferenceError>
                 + Send
             ),
    ) -> Result<ResponseContext, InferenceError> {
        let mut framer = SseFramer::default();
        let result = read_async_stream(
            self.response.bytes_stream(),
            control,
            &mut framer,
            &mut |event| {
                progress.event();
                on_event(event, progress)
            },
        )
        .await;
        progress.stream = if result.is_err() && framer.eof {
            StreamEnd::FailedAtEof(self.context.retry_after)
        } else {
            StreamEnd::Read(self.context.retry_after)
        };
        match result {
            Ok(()) => Ok(ResponseContext(self.context)),
            Err(error) => {
                record_phase(FailurePhase::ReadingBody);
                Err(response_context(error, self.context))
            }
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn response_context(error: InferenceError, metadata: ProviderFailure) -> InferenceError {
    match error {
        InferenceError::Provider(mut context) => {
            context.status = metadata.status;
            context.request_id = metadata.request_id;
            context.retry_after = context.retry_after.or(metadata.retry_after);
            context.into()
        }
        InferenceError::Transport(TransportFailure::Http {
            mut context,
            source,
        }) => {
            context.status = metadata.status;
            context.request_id = metadata.request_id;
            context.retry_after = metadata.retry_after;
            TransportFailure::Http { context, source }.into()
        }
        other => other,
    }
}

pub(crate) fn http_failure(
    phase: FailurePhase,
    status: Option<u16>,
    source: reqwest::Error,
) -> InferenceError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&source);
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<crate::body::ReadFailure>() {
            return TransportFailure::Body(std::io::Error::from(error.kind)).into();
        }
        if let Some(error) = error.downcast_ref::<std::io::Error>()
            && let Some(marker) = error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<crate::body::ReadFailure>())
        {
            return TransportFailure::Body(std::io::Error::from(marker.kind)).into();
        }
        cause = error.source();
    }
    let source = source.without_url();
    let mut context =
        ProviderFailure::new(status.unwrap_or(0), &dekopon_core::error_chain(&source));
    context.status = status;
    context.phase = phase;
    TransportFailure::Http { context, source }.into()
}

pub(crate) enum StreamEnd {
    Read(Option<Duration>),
    FailedAtEof(Option<Duration>),
}

pub(crate) struct Progress {
    stream: StreamEnd,
    pub(crate) usage: Option<dekopon_model_token_governor::ModelUsage>,
    pub(crate) request: RequestStart,
    first_content: Option<Instant>,
    started: Instant,
    events: u64,
    deltas: u64,
}

impl Progress {
    pub(crate) fn new() -> Self {
        Self {
            stream: StreamEnd::Read(None),
            usage: None,
            request: RequestStart::default(),
            first_content: None,
            started: Instant::now(),
            events: 0,
            deltas: 0,
        }
    }
    pub(crate) fn event(&mut self) {
        if self.events == 0 {
            tracing::Span::current()
                .record("timing.first_event_ms", millis(self.started.elapsed()));
        }
        self.events += 1;
    }
    pub(crate) fn observe(
        &mut self,
        event: StreamEvent,
        observer: &mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        match &event {
            StreamEvent::Text(_) => {
                let now = self.content();
                if self.deltas == 0 {
                    tracing::Span::current().record(
                        "stream.first_delta_ms",
                        millis(now.duration_since(self.started)),
                    );
                }
                self.deltas += 1;
            }
            StreamEvent::NonText => {
                self.content();
            }
            StreamEvent::ModelVerified | StreamEvent::Framing => {}
        }
        observer(event)
    }
    fn content(&mut self) -> Instant {
        let now = Instant::now();
        if self.first_content.is_none() {
            self.first_content = Some(now);
            tracing::Span::current().record(
                "timing.first_content_ms",
                millis(now.duration_since(self.started)),
            );
        }
        now
    }
    fn finish(
        self,
        span: &tracing::Span,
        result: Result<AssistantTurn, InferenceError>,
        duration: Duration,
    ) -> Attempt {
        span.record("stream.events", self.events);
        if self.deltas > 0 {
            span.record("stream.deltas", self.deltas);
        }
        if result.is_err() {
            span.record("output.partial", self.deltas > 0);
        }
        Attempt {
            result,
            stream: self.stream,
            usage: self.usage,
            timing: AttemptTiming {
                request_started: self.request.at(),
                first_content: self.first_content,
                duration,
            },
        }
    }
}

pub(crate) fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::{MockResponse, MockServer};

    #[tokio::test]
    async fn a_logged_dropped_connection_names_each_cause_once_and_no_address() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let dropping = std::thread::spawn(move || drop(listener.accept()));
        let source = reqwest::Client::new()
            .post(format!("http://{address}/v1/responses?key=secret"))
            .send()
            .await
            .unwrap_err();
        dropping.join().unwrap();
        let error = http_failure(FailurePhase::AwaitingHeaders, None, source);
        let logged = dekopon_core::cause_chain(&error);
        let InferenceError::Transport(TransportFailure::Http { source, .. }) = &error else {
            panic!("{error:?}");
        };
        let mut link: Option<&(dyn std::error::Error + 'static)> = Some(source);
        while let Some(cause) = link {
            let text = cause.to_string();
            assert_eq!(logged.matches(&text).count(), 1, "{text:?} in {logged:?}");
            link = cause.source();
        }
        assert!(
            !logged.contains("secret") && !logged.contains("127.0.0.1"),
            "{logged}"
        );
    }

    #[tokio::test]
    async fn the_shared_client_ignores_ambient_proxy_configuration() {
        let server = MockServer::start(vec![MockResponse::json(serde_json::json!({}))]);
        let client = egress_client_from(
            reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()),
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let endpoint = format!("{}/prefix/proxy", server.base_url());
        assert_eq!(
            client
                .post(&endpoint)
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(server.request_uris(), [endpoint]);
    }

    #[tokio::test]
    async fn the_shared_client_keeps_redirects_off_and_statuses_readable() {
        let server = MockServer::start(vec![
            MockResponse::failure(302, serde_json::json!({"redirect": true}))
                .header("Location", "/escaped"),
        ]);
        let http = InferenceHttp::new(Duration::from_secs(2), &[]).unwrap();
        let endpoint = format!("{}/prefix/redirect", server.base_url());
        let response = http
            .post(&endpoint)
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        assert_eq!(
            response.bytes().await.unwrap().as_ref(),
            br#"{"redirect":true}"#
        );
        assert_eq!(server.request_uris(), [endpoint]);
    }

    #[tokio::test]
    async fn an_egress_client_trusts_the_roots_it_was_given_and_no_other() {
        let (root, config) = crate::mock::generated_refresh_issuer();
        let (other, _) = crate::mock::generated_refresh_issuer();
        let answer = || MockResponse::json(serde_json::json!({}));
        let server = MockServer::start_tls(
            [(); 3]
                .map(|()| (answer(), std::sync::Arc::clone(&config)))
                .into(),
        );
        let mut reached = Vec::new();
        for roots in [vec![], vec![other.clone()], vec![other, root]] {
            let client = egress_client(Duration::from_secs(2), &roots).unwrap();
            reached.push(
                client
                    .post(server.base_url())
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                    .is_ok(),
            );
        }
        assert_eq!(reached, [false, false, true]);
        assert!(matches!(
            egress_client(Duration::ZERO, &[]),
            Err(InferenceError::InvalidRequest(RequestError::ZeroTimeout))
        ));
    }

    async fn refusal_with_body(bytes: usize) -> ProviderFailure {
        let server = MockServer::start(vec![MockResponse::failure(
            500,
            serde_json::Value::String("x".repeat(bytes - 2)),
        )]);
        let http = InferenceHttp::new(Duration::from_secs(2), &[]).unwrap();
        let control =
            TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(2)).unwrap();
        use tracing::instrument::WithSubscriber as _;
        let capture = crate::trace_capture::TraceCapture::default();
        let attempt = http
            .generation(
                ("refusal", "fixture"),
                Backend::OpenAiCompatible,
                "fixture",
                &CompletionOptions::default(),
                async {
                    let result = async {
                        let response = http
                            .send(
                                http.post(&server.base_url()).body("{}"),
                                &control,
                                DiagnosticSecrets::default(),
                            )
                            .await?;
                        match response.check(&control, DiagnosticSecrets::default()).await {
                            Err(error) => Err(error),
                            Ok(_) => panic!("expected refusal"),
                        }
                    }
                    .await;
                    (result, Progress::new())
                },
            )
            .with_subscriber(capture.subscriber())
            .await;
        let Err(InferenceError::Provider(error)) = attempt.result else {
            panic!("expected provider refusal");
        };
        let recorded = bytes.min(MAX_ERROR_BODY_BYTES as usize + 1);
        assert_eq!(capture.field("response.bytes"), Some(recorded.to_string()));
        assert_eq!(server.requests.lock().len(), 1);
        error
    }

    #[tokio::test]
    async fn an_untrusted_certificate_names_the_certificate_problem_in_the_error_and_span_status() {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![certified.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der())
                    .into(),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _refused = acceptor.accept(stream).await;
        });
        let http = InferenceHttp::new(Duration::from_secs(2), &[]).unwrap();
        let control =
            TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(2)).unwrap();
        let (attempt, span) = crate::trace_capture::exported_model_span(http.generation(
            ("tls", "fixture"),
            Backend::OpenAiCompatible,
            "fixture",
            &CompletionOptions::default(),
            async {
                let result = async {
                    http.send(
                        http.post(&format!("https://localhost:{port}/")).body("{}"),
                        &control,
                        DiagnosticSecrets::default(),
                    )
                    .await?;
                    panic!("an untrusted certificate was accepted")
                }
                .await;
                (result, Progress::new())
            },
        ))
        .await;
        server.await.unwrap();
        let Err(InferenceError::Transport(TransportFailure::Http { context, .. })) = attempt.result
        else {
            panic!("expected a transport failure");
        };
        assert!(
            context
                .diagnostic
                .contains("invalid peer certificate: UnknownIssuer"),
            "{}",
            context.diagnostic
        );
        let opentelemetry::trace::Status::Error { description } = &span.status else {
            panic!("span status {:?}", span.status);
        };
        assert_eq!(description.as_ref(), context.diagnostic.as_str());
        assert!(
            span.attributes
                .iter()
                .any(|attribute| attribute.key.as_str() == "error.type"
                    && attribute.value.as_str() == "transport")
        );
    }

    #[tokio::test]
    async fn a_stalled_call_shows_whether_its_connection_ever_took_the_body() {
        use tokio::io::AsyncReadExt as _;
        use tracing::instrument::WithSubscriber as _;
        const TLS_HANDSHAKE: &[u8] = &[0x16];
        for (scheme, reached, took_body) in [("https", TLS_HANDSHAKE, false), ("http", b"{}", true)]
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (cancel, cancelled) = tokio::sync::watch::channel(false);
            let control = TurnControl::new(cancelled, Duration::from_secs(10)).unwrap();
            let silent_server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.windows(reached.len()).any(|window| window == reached) {
                    assert_ne!(socket.read_buf(&mut bytes).await.unwrap(), 0);
                }
                cancel.send(true).unwrap();
                socket
            };
            let http = InferenceHttp::new(Duration::from_secs(10), &[]).unwrap();
            let capture = crate::trace_capture::TraceCapture::default();
            let options = CompletionOptions::default();
            let call = http
                .generation(
                    ("stall", "fixture"),
                    Backend::OpenAiCompatible,
                    "fixture",
                    &options,
                    async {
                        let body = crate::body::SliceBody::new(&[crate::body::Chunk::Literal(
                            bytes::Bytes::from_static(b"{}"),
                        )])
                        .unwrap();
                        let sent = http
                            .send(
                                http.post(&format!("{scheme}://{address}/"))
                                    .body(reqwest::Body::wrap(body)),
                                &control,
                                DiagnosticSecrets::default(),
                            )
                            .await;
                        (
                            sent.map(|_| panic!("a silent server answered")),
                            Progress::new(),
                        )
                    },
                )
                .with_subscriber(capture.subscriber());
            let (attempt, _socket) = tokio::join!(call, silent_server);
            assert!(matches!(attempt.result, Err(InferenceError::Cancelled)));
            assert_eq!(
                capture.field("http.request.body.size").as_deref(),
                Some("2")
            );
            assert!(attempt.timing.first_content.is_none());
            for field in ["timing.body_started_ms", "timing.body_sent_ms"] {
                assert_eq!(
                    capture.field(field).is_some(),
                    took_body,
                    "{scheme} {field}"
                );
            }
            assert!(capture.field("timing.headers_ms").is_none());
        }
    }

    #[tokio::test]
    async fn a_short_refusal_records_all_consumed_response_bytes() {
        let error = refusal_with_body(128).await;
        assert_eq!(error.diagnostic.len(), 128);
    }

    #[tokio::test]
    async fn a_long_error_body_is_truncated() {
        let error = refusal_with_body(2 * MAX_ERROR_BODY_BYTES as usize).await;
        assert_eq!(error.diagnostic.len(), MAX_ERROR_BODY_BYTES as usize);
    }
}
