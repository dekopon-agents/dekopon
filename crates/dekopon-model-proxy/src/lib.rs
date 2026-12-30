#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn freely; production sites carry their own expectation"
    )
)]

mod dialect;
mod tee;
pub mod tls;

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::Response,
    routing::post,
};
use bytes::Bytes;
use dekopon_concurrency::offload;
use dekopon_core::{AgentId, Redacted, VM_SESSION_HEADER, VmSession};
use dekopon_model::wire::{Field, PeekError, RequestPeek};
use dekopon_model_auth::chatgpt::{CredentialFile, RefreshClient};
use dekopon_model_token_governor::{
    Admission, Call, Estimate, Metering, ModelUsage, NotAdmitted, Outcome, Sizes, Tokens, Unsaved,
    Via,
};
use tracing::{Instrument as _, Span, field::Empty};

use dialect::Problem;
pub use dialect::{Dialect, SANDBOX};
use tee::{Shape, Timing};

pub const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
pub const SUBJECT_HEADER: &str = "x-dekopon-vm-subject";
const MAX_LABEL_BYTES: usize = 128;
pub const PING_INTERVAL: Duration = Duration::from_secs(20);
pub const UPSTREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_ERROR_BYTES: usize = 64 * 1024;
const UNSAVED: &str = "the gateway could not save this call against its agent's token budget, so the call was not sent. Try it again in a minute.";
const PASSED_HEADERS: [&str; 3] = ["anthropic-version", "anthropic-beta", "x-request-id"];
const RETURNED_HEADERS: [&str; 5] = [
    "content-type",
    "x-request-id",
    "request-id",
    "cache-control",
    "retry-after",
];

pub use dekopon_model::anthropic::ENDPOINT as ANTHROPIC_ENDPOINT;
pub const OPENROUTER_ENDPOINT: &str = "https://openrouter.ai/api";
pub const CODEX_ENDPOINT: &str = "https://chatgpt.com/backend-api/codex";

#[derive(Clone)]
pub enum Upstream {
    Codex {
        endpoint: String,
        credential: Arc<CredentialFile>,
        refresh: RefreshClient,
    },
    OpenRouter {
        endpoint: String,
        api_key: Redacted<String>,
        settings: Vec<(Field, String)>,
    },
    Anthropic {
        endpoint: String,
        api_key: Redacted<String>,
    },
}

impl Upstream {
    const fn serves(&self, dialect: Dialect) -> bool {
        match (self, dialect) {
            (Self::Anthropic { .. }, Dialect::Messages | Dialect::CountTokens)
            | (Self::Codex { .. }, Dialect::Responses)
            | (Self::OpenRouter { .. }, Dialect::Chat | Dialect::Messages) => true,
            (Self::Anthropic { .. }, Dialect::Responses | Dialect::Chat)
            | (Self::Codex { .. }, Dialect::Messages | Dialect::CountTokens | Dialect::Chat)
            | (Self::OpenRouter { .. }, Dialect::CountTokens | Dialect::Responses) => false,
        }
    }

    const fn path(&self) -> &'static str {
        match self {
            Self::Anthropic { .. } => "`/v1/messages` or `/v1/messages/count_tokens`",
            Self::Codex { .. } => "`/v1/responses`",
            Self::OpenRouter { .. } => "`/v1/chat/completions` or `/v1/messages`",
        }
    }

    fn url(&self, dialect: Dialect) -> String {
        let (endpoint, path) = match (self, dialect) {
            (Self::Anthropic { endpoint, .. }, Dialect::CountTokens) => {
                (endpoint, "/v1/messages/count_tokens")
            }
            (Self::Anthropic { endpoint, .. }, _) => (endpoint, "/v1/messages"),
            (Self::Codex { endpoint, .. }, _) => (endpoint, "/responses"),
            (Self::OpenRouter { endpoint, .. }, Dialect::Messages) => (endpoint, "/v1/messages"),
            (Self::OpenRouter { endpoint, .. }, _) => (endpoint, "/v1/chat/completions"),
        };
        format!("{}{path}", endpoint.trim_end_matches('/'))
    }
}

pub struct ProxyModel {
    pub name: String,
    pub wire_model: String,
    pub effort: Option<dekopon_core::Effort>,
    pub backend: &'static str,
    pub reserve: Tokens,
    pub upstream: Upstream,
}

pub struct Grant {
    pub agent: AgentId,
    pub models: Granted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Granted {
    Listed(BTreeSet<String>),
    Inherited(String),
}

impl Granted {
    fn names(&self) -> Vec<&str> {
        match self {
            Self::Listed(models) => models.iter().map(String::as_str).collect(),
            Self::Inherited(model) => vec![model.as_str()],
        }
    }
}

pub struct ModelProxy {
    models: HashMap<String, ProxyModel>,
    guests: HashMap<String, Grant>,
    metering: Arc<Metering>,
    http: reqwest::Client,
    timing: Timing,
}

#[derive(Debug, thiserror::Error)]
#[error("model proxy HTTP client could not be built")]
pub struct ClientError(#[source] reqwest::Error);

impl ModelProxy {
    pub fn new(
        models: Vec<ProxyModel>,
        guests: HashMap<String, Grant>,
        metering: Arc<Metering>,
    ) -> Result<Self, ClientError> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .read_timeout(UPSTREAM_IDLE_TIMEOUT)
            .build()
            .map_err(ClientError)?;
        Ok(Self {
            models: models
                .into_iter()
                .map(|model| (model.name.clone(), model))
                .collect(),
            guests,
            metering,
            http,
            timing: Timing {
                ping: PING_INTERVAL,
                idle: UPSTREAM_IDLE_TIMEOUT,
            },
        })
    }

    #[cfg(test)]
    fn with_timing(mut self, ping: Duration, idle: Duration) -> Self {
        self.timing = Timing { ping, idle };
        self
    }

    fn peek(
        &self,
        grant: &Granted,
        dialect: Dialect,
        body: &[u8],
    ) -> Result<RequestPeek, PeekError> {
        match (grant, dialect) {
            (Granted::Inherited(name), Dialect::Messages)
                if self
                    .models
                    .get(name)
                    .is_some_and(|model| model.effort.is_some()) =>
            {
                RequestPeek::messages(body)
            }
            (Granted::Listed(_), _) | (Granted::Inherited(_), Dialect::Messages) => {
                RequestPeek::of(body)
            }
            (Granted::Inherited(_), Dialect::CountTokens | Dialect::Responses | Dialect::Chat) => {
                RequestPeek::with_settings(body)
            }
        }
    }

    fn model_rule(&self, grant: &Grant, dialect: Dialect) -> String {
        let granted = || {
            grant
                .models
                .names()
                .into_iter()
                .filter_map(|name| self.models.get(name))
        };
        let served = granted()
            .filter(|model| model.upstream.serves(dialect))
            .map(|model| format!("`{}`", model.name))
            .collect::<Vec<_>>();
        if served.is_empty() {
            let elsewhere = granted()
                .map(|model| format!("`{}` on {}", model.name, model.upstream.path()))
                .collect::<Vec<_>>();
            format!(
                "this agent may only call its configured models, and none is served on this path: {}. Call one on its own path.",
                elsewhere.join(", ")
            )
        } else {
            format!(
                "this agent may only call its configured models: {}. Set the model to one of them.",
                served.join(", ")
            )
        }
    }

    pub fn router_current<C: CurrentProxy>(current: C) -> Router {
        Router::new()
            .route(
                "/v1/messages",
                post(|state, headers, body| {
                    handle_current::<C>(state, Dialect::Messages, headers, body)
                }),
            )
            .route(
                "/v1/messages/count_tokens",
                post(|state, headers, body| {
                    handle_current::<C>(state, Dialect::CountTokens, headers, body)
                }),
            )
            .route(
                "/v1/responses",
                post(|state, headers, body| {
                    handle_current::<C>(state, Dialect::Responses, headers, body)
                }),
            )
            .route(
                "/v1/chat/completions",
                post(|state, headers, body| {
                    handle_current::<C>(state, Dialect::Chat, headers, body)
                }),
            )
            .with_state(current)
    }

    pub fn router(self: Arc<Self>) -> Router {
        Self::router_current(self)
    }
}

struct CallSpan {
    inner: Span,
    session: Option<VmSession>,
    usage: ModelUsage,
    settled: bool,
}

impl CallSpan {
    fn open(headers: &HeaderMap) -> Self {
        let session = headers
            .get(VM_SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(VmSession::parse);
        Self {
            inner: tracing::info_span!(
                target: "model",
                "model.proxy.call",
                vm.subject = label(headers, SUBJECT_HEADER),
                vm.session = session.as_ref().map_or("", VmSession::as_str),
                agent = Empty,
                model.name = Empty,
                gen_ai.request.reasoning.level = Empty,
                http.response.status_code = Empty,
                gen_ai.usage.input_tokens = Empty,
                gen_ai.usage.output_tokens = Empty,
                outcome = Empty,
            ),
            session,
            usage: ModelUsage::default(),
            settled: false,
        }
    }

    fn observe(&mut self, usage: ModelUsage) {
        self.usage = self.usage.merged(usage);
    }

    fn refused(mut self, response: Response) -> Response {
        self.end("refused");
        response
    }

    fn settle(&mut self, outcome: Outcome) {
        self.end(outcome.as_str());
    }

    fn end(&mut self, outcome: &'static str) {
        self.settled = true;
        let tokens = |count| i64::try_from(count).unwrap_or(i64::MAX);
        self.inner
            .record(
                "gen_ai.usage.input_tokens",
                self.usage.input_tokens.map(tokens),
            )
            .record(
                "gen_ai.usage.output_tokens",
                self.usage.output_tokens.map(tokens),
            )
            .record("outcome", outcome);
    }
}

impl Drop for CallSpan {
    fn drop(&mut self) {
        if !self.settled {
            self.end(Outcome::Cancelled.as_str());
        }
    }
}

fn label<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| {
            value.len() <= MAX_LABEL_BYTES && value.bytes().all(|byte| matches!(byte, b' '..=b'~'))
        })
        .unwrap_or("")
}

pub trait CurrentProxy: Clone + Send + Sync + 'static {
    fn current(&self) -> Option<Arc<ModelProxy>>;
}

impl CurrentProxy for Arc<ModelProxy> {
    fn current(&self) -> Option<Arc<ModelProxy>> {
        Some(Arc::clone(self))
    }
}

async fn handle_current<C: CurrentProxy>(
    State(current): State<C>,
    dialect: Dialect,
    headers: HeaderMap,
    body: Body,
) -> Response {
    match current.current() {
        Some(proxy) => handle(State(proxy), dialect, headers, body).await,
        None => CallSpan::open(&headers).refused(dialect.sandbox(
            Problem::Forbidden,
            "this VM is granted no model. Ask the operator to grant its agent one.",
        )),
    }
}

async fn handle(
    State(proxy): State<Arc<ModelProxy>>,
    dialect: Dialect,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let span = CallSpan::open(&headers);
    let current = span.inner.clone();
    call(&proxy, dialect, &headers, body, span)
        .instrument(current)
        .await
}

async fn call(
    proxy: &ModelProxy,
    dialect: Dialect,
    headers: &HeaderMap,
    body: Body,
    mut span: CallSpan,
) -> Response {
    let Some(grant) = headers
        .get(SUBJECT_HEADER)
        .and_then(|subject| subject.to_str().ok())
        .and_then(|subject| proxy.guests.get(subject))
    else {
        return span.refused(dialect.sandbox(
            Problem::Forbidden,
            "this VM is granted no model. Ask the operator to grant its agent one.",
        ));
    };
    span.inner.record("agent", grant.agent.as_str());
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => {
            tracing::debug!(name: "proxy.request.body.refused", target: "model", error = %error, "proxy.request.body.refused");
            return span.refused(dialect.sandbox(
                Problem::TooLarge,
                "a request body may be at most 8 MiB. Send a smaller request.",
            ));
        }
    };
    let peek = match proxy.peek(&grant.models, dialect, &body) {
        Ok(peek) => peek,
        Err(error) => {
            return span.refused(dialect.sandbox(Problem::Invalid, &peek_rule(&error, grant)));
        }
    };
    let model = match &grant.models {
        Granted::Listed(models) => proxy
            .models
            .get(&peek.model)
            .filter(|model| models.contains(&model.name) && model.upstream.serves(dialect)),
        Granted::Inherited(name) => match proxy.models.get(name) {
            Some(model) if !model.upstream.serves(dialect) => {
                return span.refused(dialect.sandbox(
                    Problem::Forbidden,
                    &format!(
                        "this VM runs on its agent's model `{}`, which is served on {}, not `{}`. Call it on its own path.",
                        model.name,
                        model.upstream.path(),
                        dialect.path()
                    ),
                ));
            }
            served => served,
        },
    };
    let Some(model) = model else {
        return span
            .refused(dialect.sandbox(Problem::Forbidden, &proxy.model_rule(grant, dialect)));
    };
    span.inner.record("model.name", model.name.as_str());
    let wire_model = serde_json::Value::from(model.wire_model.as_str()).to_string();
    let mut replacements = vec![(Field::Model, wire_model.as_str())];
    match (&model.upstream, &grant.models) {
        (Upstream::Codex { .. }, _) if peek.stream != Some(true) => {
            return span.refused(dialect.sandbox(
                Problem::Invalid,
                "this model is served only as a stream. Set `stream` to true.",
            ));
        }
        (Upstream::Codex { .. }, _) => replacements.push((Field::Store, "false")),
        (Upstream::OpenRouter { .. }, _) if peek.has(Field::Models) || peek.has(Field::Route) => {
            return span.refused(dialect.sandbox(
                Problem::Invalid,
                "OpenRouter fallback routing (`models` / `route`) is not allowed; the sandbox pins each call to one configured model. Remove the field.",
            ));
        }
        (Upstream::OpenRouter { settings, .. }, Granted::Inherited(_)) => {
            if dialect == Dialect::Chat {
                replacements.extend(settings.iter().map(|(field, raw)| (*field, raw.as_str())));
            }
        }
        (Upstream::Anthropic { .. }, _) | (Upstream::OpenRouter { .. }, Granted::Listed(_)) => {}
    }
    let effort = match (&grant.models, dialect) {
        (Granted::Listed(_), _) | (_, Dialect::CountTokens) => None,
        (Granted::Inherited(_), Dialect::Messages) => {
            model.effort.map(|level| (Field::OutputConfig, level))
        }
        (Granted::Inherited(_), Dialect::Chat | Dialect::Responses) => {
            model.effort.map(|level| (Field::Reasoning, level))
        }
    };
    let rewritten = match peek.rewrite(&body, &replacements, effort) {
        Ok(body) => body,
        Err(error) => {
            return span.refused(dialect.sandbox(Problem::Invalid, &peek_rule(&error, grant)));
        }
    };
    let effort = effort.map(|(_, level)| level);
    span.inner.record(
        "gen_ai.request.reasoning.level",
        effort.map(dekopon_core::Effort::label),
    );
    drop(body);
    let admission = if dialect == Dialect::CountTokens {
        None
    } else {
        let call = Call {
            agent: grant.agent.clone(),
            model: model.name.clone(),
            backend: model.backend,
            effort,
            via: Via::Proxy {
                session: span.session,
            },
        };
        let estimate = Estimate::from_sizes(
            Sizes {
                bytes: rewritten.len(),
                images: peek.images,
            },
            None,
            model.reserve,
        );
        match admit(proxy, dialect, call, estimate, &span.inner).await {
            Ok(admission) => admission,
            Err(refusal) => return span.refused(refusal),
        }
    };
    let upstream = match send(&proxy.http, model, dialect, headers, Bytes::from(rewritten)).await {
        Ok(response) => response,
        Err(error) => {
            dekopon_core::warn_event!(
                target: "model",
                event: "proxy_upstream_failed",
                class: error.kind(),
                error: &error
            );
            let outcome = match error {
                SendError::Credential(_) => Outcome::NotSent,
                SendError::Request(_) => Outcome::Failed,
            };
            if let Some(admission) = admission {
                admission.settle(outcome);
            }
            span.settle(outcome);
            return dialect.error(Problem::Upstream, "the model upstream could not be reached");
        }
    };
    respond(proxy, dialect, upstream, admission, span).await
}

// The row can be written after the VM has gone, and then nobody is left to send the call.
struct Unsent(Option<Admission>);

impl Drop for Unsent {
    fn drop(&mut self) {
        if let Some(admission) = self.0.take() {
            admission.settle_with_kind(Outcome::NotSent, "cancelled");
        }
    }
}

async fn admit(
    proxy: &ModelProxy,
    dialect: Dialect,
    call: Call,
    estimate: Estimate,
    span: &Span,
) -> Result<Option<Admission>, Response> {
    let metering = Arc::clone(&proxy.metering);
    let span = span.clone();
    let admitted = offload(move || {
        span.in_scope(|| metering.admit(call, estimate))
            .map(|admission| Unsent(Some(admission)))
    });
    match admitted.await {
        Ok(Ok(mut unsent)) => Ok(unsent.0.take()),
        Ok(Err(NotAdmitted::OverBudget(refusal))) => Err(dialect.refusal(&refusal)),
        Ok(Err(NotAdmitted::Unsaved(Unsaved))) => Err(dialect.sandbox(Problem::Upstream, UNSAVED)),
        Err(error) => {
            dekopon_core::error_event!(
                target: "model",
                event: "proxy_admission_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            Err(dialect.sandbox(Problem::Upstream, UNSAVED))
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SendError {
    #[error("Codex credential is unavailable")]
    Credential(#[source] dekopon_model_auth::chatgpt::ChatGptError),
    #[error("upstream request failed")]
    Request(#[source] reqwest::Error),
}

impl SendError {
    fn request(source: reqwest::Error) -> Self {
        Self::Request(source.without_url())
    }

    const fn kind(&self) -> &'static str {
        match self {
            Self::Credential(_) => "credential",
            Self::Request(_) => "request",
        }
    }
}

async fn send(
    http: &reqwest::Client,
    model: &ProxyModel,
    dialect: Dialect,
    guest: &HeaderMap,
    body: Bytes,
) -> Result<reqwest::Response, SendError> {
    let mut request = http
        .post(model.upstream.url(dialect))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.clone());
    for name in PASSED_HEADERS {
        if let Some(value) = guest.get(name) {
            request = request.header(name, value);
        }
    }
    match &model.upstream {
        Upstream::Anthropic { api_key, .. } => request
            .header("x-api-key", api_key.expose().as_str())
            .send()
            .await
            .map_err(SendError::request),
        Upstream::OpenRouter { api_key, .. } => request
            .bearer_auth(api_key.expose())
            .send()
            .await
            .map_err(SendError::request),
        Upstream::Codex {
            credential,
            refresh,
            ..
        } => {
            let request = request
                .header("originator", "dekopon")
                .header("openai-beta", "responses=experimental")
                .header(header::ACCEPT, "text/event-stream");
            let retry = request.try_clone();
            let current = codex_credential(credential, refresh, None).await?;
            let response = request
                .bearer_auth(current.access.expose())
                .header("chatgpt-account-id", &current.account_id)
                .send()
                .await
                .map_err(SendError::request)?;
            match retry {
                Some(retry) if response.status() == StatusCode::UNAUTHORIZED => {
                    drop(response);
                    let refreshed =
                        codex_credential(credential, refresh, Some(current.access)).await?;
                    retry
                        .bearer_auth(refreshed.access.expose())
                        .header("chatgpt-account-id", &refreshed.account_id)
                        .send()
                        .await
                        .map_err(SendError::request)
                }
                Some(_) | None => Ok(response),
            }
        }
    }
}

async fn codex_credential(
    credential: &Arc<CredentialFile>,
    refresh: &RefreshClient,
    rejected: Option<Redacted<String>>,
) -> Result<dekopon_model_auth::chatgpt::ResolvedCredential, SendError> {
    match rejected {
        Some(rejected) => credential.force_refresh(refresh, &rejected).await,
        None => credential.current(refresh).await,
    }
    .map_err(SendError::Credential)
}

async fn respond(
    proxy: &ModelProxy,
    dialect: Dialect,
    upstream: reqwest::Response,
    admission: Option<Admission>,
    mut span: CallSpan,
) -> Response {
    let status = upstream.status();
    span.inner
        .record("http.response.status_code", i64::from(status.as_u16()));
    let mut headers = HeaderMap::new();
    for name in RETURNED_HEADERS {
        if let Some(value) = upstream.headers().get(name) {
            headers.insert(HeaderName::from_static(name), value.clone());
        }
    }
    if !status.is_success() {
        if let Some(admission) = admission {
            admission.settle(Outcome::NotSent);
        }
        span.settle(Outcome::NotSent);
        let body = bounded(upstream, MAX_ERROR_BYTES).await;
        let mut response = Response::new(Body::from(body));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        return response;
    }
    let events = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    let shape = if events { Shape::Events } else { Shape::Json };
    let stream = tee::tee(
        upstream.bytes_stream(),
        dialect,
        shape,
        proxy.timing,
        admission,
        span,
    );
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    if events {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    *response.headers_mut() = headers;
    response
}

fn peek_rule(error: &PeekError, grant: &Grant) -> String {
    match error {
        PeekError::NotJson | PeekError::NotObject => {
            "the request body must be a JSON object. Send one.".to_owned()
        }
        PeekError::NoModel => format!(
            "the request must name a model. Set `model` to one of this agent's configured models: {}.",
            grant
                .models
                .names()
                .into_iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        PeekError::NotSettingsObject(field) => {
            format!("the request field `{field}` must be a JSON object.")
        }
        PeekError::Duplicate(Field::Effort) => {
            "the request repeats `effort`. Send it once.".to_owned()
        }
        PeekError::Duplicate(field) => {
            format!("the request repeats the top-level key `{field}`; send it once.")
        }
    }
}

async fn bounded(mut upstream: reqwest::Response, limit: usize) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        match upstream.chunk().await {
            Ok(Some(chunk)) if body.len() + chunk.len() <= limit => body.extend_from_slice(&chunk),
            Ok(Some(_)) => break,
            Ok(None) => break,
            Err(error) => {
                tracing::debug!(name: "proxy.upstream.error.truncated", target: "model", error = %error, "proxy.upstream.error.truncated");
                break;
            }
        }
    }
    body
}
