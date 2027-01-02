use dekopon_model_token_governor::{Cost, ModelUsage};
mod prefix;
pub mod settings;
use prefix::Prefix;
pub use prefix::ReasoningPrefix;

use crate::{
    body::{Chunk, JsonBody, OpaqueSource},
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{
        FailurePhase, InferenceError, PlainName, ProtocolFailure, ProviderCode, RequestError,
        TransportFailure, Upstream, UpstreamCause, WireError,
    },
    http::{InferenceHttp, Progress, record_phase},
    inference::{Attempt, GenerateRequest, Provider, StreamEvent},
    model::{AssistantTurn, ModelKey, ModelMessage, OpaqueReasoning},
    openai::{
        CacheControl, FinishReason, OpenAiTool, StreamFinish, WireMessage, WireToolCall,
        complete_turn, stream_failure,
    },
    replay::ReplayMessage,
    sse::SseEvent,
    stream::{ModelText, TurnEvent},
};
use dekopon_core::Redacted;
use serde::Deserialize;
use serde_json::{Map, Value};
use settings::{CacheStyle, Settings};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::{ControlFlow, Range},
    time::Duration,
};

const ENDPOINT: &str = "https://openrouter.ai/api/v1/chat/completions";

pub struct OpenRouterClient {
    http: InferenceHttp,
    endpoint: String,
    model: String,
    name: String,
    token: Redacted<String>,
    settings: Settings,
    identity: dekopon_concurrency::RwLock<Option<ModelKey>>,
}

impl OpenRouterClient {
    pub fn new(
        model: impl Into<String>,
        token: String,
        timeout: Duration,
        settings: Settings,
        extra_ca_bundles: &[dekopon_core::Redacted<String>],
    ) -> Result<Self, InferenceError> {
        let model = model.into();
        if model.trim().is_empty() {
            return Err(RequestError::EmptyModel.into());
        }
        if token.trim().is_empty() {
            return Err(RequestError::EmptyCredential.into());
        }
        if let Some(problem) = settings.problems().first() {
            return Err(RequestError::OpenRouterSetting(*problem).into());
        }
        Ok(Self {
            http: InferenceHttp::new(timeout, extra_ca_bundles)?,
            endpoint: ENDPOINT.into(),
            name: model.clone(),
            identity: dekopon_concurrency::RwLock::new("openrouter.identity", None),
            model,
            token: Redacted::new(token),
            settings,
        })
    }

    pub fn model_key(&self) -> crate::model::ModelKey {
        self.identity
            .read()
            .clone()
            .unwrap_or_else(|| self.configured_key())
    }

    fn configured_key(&self) -> ModelKey {
        ModelKey::new(crate::model::Backend::OpenRouter, &self.model)
            .with_reported(Some(self.model.clone()))
    }

    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    pub fn with_loopback_endpoint(mut self, endpoint: &str) -> Result<Self, InferenceError> {
        self.endpoint = crate::loopback::endpoint(endpoint)?;
        Ok(self)
    }

    #[cfg(test)]
    fn with_endpoint(mut self, endpoint: String) -> Self {
        self.endpoint = endpoint;
        self
    }

    #[cfg(test)]
    pub(crate) async fn prepare(
        &self,
        request: GenerateRequest<'_>,
    ) -> Result<Vec<u8>, InferenceError> {
        let key = crate::inference::ReplayModel::resolved_key(self, request.options);
        let (chunks, _) = self.prepare_for(request, &key).await?;
        crate::body::collect(&chunks)
            .await
            .map_err(|error| TransportFailure::Body(error).into())
    }

    async fn prepare_for<'a>(
        &self,
        request: GenerateRequest<'a>,
        identity: &ModelKey,
    ) -> Result<(Vec<Chunk>, Prefix), InferenceError> {
        let explicit = self
            .settings
            .cache
            .as_ref()
            .filter(|cache| cache.style == CacheStyle::ExplicitPrefix);
        let leading = request
            .messages
            .iter()
            .take_while(|message| matches!(message, ModelMessage::System { .. }))
            .count();
        let anchor = request
            .options
            .stable_system()
            .unwrap_or(leading)
            .min(leading);
        let tools = request
            .tools
            .iter()
            .map(|function| OpenAiTool {
                kind: "function",
                function,
            })
            .collect::<Vec<_>>();
        let mut prefix = Prefix::default();
        serde_json::to_writer(&mut prefix, &tools).map_err(TransportFailure::Encoding)?;
        let mut messages = Vec::with_capacity(request.messages.len());
        for (index, message) in request.messages.iter().enumerate() {
            if let ModelMessage::Journal { message } = message {
                let mut sent = Vec::new();
                if let ReplayMessage::Assistant { reasoning, .. } = message {
                    for item in reasoning.iter().filter(|item| &item.model == identity) {
                        prefix
                            .admit(item.prefix, || item.value.clone(), &mut sent)
                            .await?;
                    }
                }
                let mut plain = JsonBody::default();
                message
                    .chat(&mut plain, &[], None)
                    .map_err(TransportFailure::Encoding)?;
                prefix.message();
                prefix.chunks(&plain.finish()).await?;
                messages.push(RouterMessage::Journal {
                    message,
                    sent,
                    cache: None,
                });
            } else if let ModelMessage::Assistant { turn } = message {
                let mut sent = Vec::new();
                if let Some(native) = turn.openrouter_replay()
                    && turn.model_key() == Some(identity)
                {
                    for item in &native.reasoning {
                        prefix
                            .admit(
                                item.prefix(),
                                || OpaqueSource::owned(item.bytes()),
                                &mut sent,
                            )
                            .await?;
                    }
                }
                let mut plain = JsonBody::default();
                assistant(&mut plain, turn, &[]).map_err(TransportFailure::Encoding)?;
                prefix.message();
                prefix.chunks(&plain.finish()).await?;
                messages.push(RouterMessage::Assistant { turn, sent });
            } else {
                let mut wire = WireMessage::prepare(message).await?;
                prefix.message();
                wire.write_unmarked(&mut prefix)
                    .map_err(TransportFailure::Encoding)?;
                if let Some(cache) = explicit
                    && index + 1 == anchor
                {
                    wire.mark_last_text(cache.ttl);
                }
                messages.push(RouterMessage::Ordinary(wire));
            }
        }
        if let Some(cache) = explicit {
            mark_newest_text(request.messages, &mut messages, leading..usize::MAX, None);
            if let Some(stable) = request.options.stable_prefix() {
                mark_newest_text(request.messages, &mut messages, leading..stable, cache.ttl);
            }
        }
        let body = RouterRequest {
            model: &self.model,
            messages,
            tool_choice: crate::openai::tool_choice(&tools),
            tools,
            settings: &self.settings,
            effort: request.options.effort,
            session_id: request.options.prompt_cache_key(),
        };
        tracing::Span::current().record("tool_choice", body.tool_choice);
        let body = body.chunks().map_err(TransportFailure::Encoding)?;
        Ok((body, prefix))
    }

    fn record_settings(&self, secrets: DiagnosticSecrets<'_>) {
        let span = tracing::Span::current();
        span.record(
            "gen_ai.request.max_tokens",
            i64::from(settings::Generation::output_limit(self.settings.generation.as_ref()).get()),
        );
        if let Some(generation) = &self.settings.generation {
            if let Some(value) = generation.temperature {
                span.record("gen_ai.request.temperature", value);
            }
            if let Some(value) = generation.top_p {
                span.record("gen_ai.request.top_p", value);
            }
        }
        if let Some(routing) = &self.settings.routing {
            if let Some(value) = routing.allow_fallbacks {
                span.record("routing.allow_fallbacks", value);
            }
            if let Some(value) = routing.require_parameters {
                span.record("routing.require_parameters", value);
            }
            if let Some(only) = &routing.only {
                span.record("routing.only", secrets.sanitize(&only.join(",")));
            }
        }
        span.record("model.stream", true);
        span.record(
            "cache.style",
            match self.settings.cache.as_ref().map(|cache| &cache.style) {
                None | Some(CacheStyle::Automatic) => "automatic",
                Some(CacheStyle::ExplicitPrefix) => "explicitPrefix",
            },
        );
        if let Some(cache) = &self.settings.cache
            && let Some(ttl) = cache.ttl
        {
            span.record(
                "cache.ttl",
                match ttl {
                    settings::Ttl::FiveMinutes => "5m",
                    settings::Ttl::OneHour => "1h",
                },
            );
        }
    }

    async fn exchange(
        &self,
        request: GenerateRequest<'_>,
        observe: &mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        control: &TurnControl,
        progress: &mut Progress,
        identity: &ModelKey,
    ) -> Result<AssistantTurn, InferenceError> {
        let secrets = DiagnosticSecrets::new(Some(&self.token));
        self.record_settings(secrets);
        let (body, prefix) = control
            .run(self.prepare_for(GenerateRequest { ..request }, identity))
            .await
            .and_then(|result| result)
            .inspect_err(|_| record_phase(FailurePhase::BeforeSend))?;
        let admitted = body.iter().any(|chunk| matches!(chunk, Chunk::Opaque(_)));
        let response = self
            .http
            .send(
                self.http
                    .post(&self.endpoint)
                    .bearer_auth(self.token.expose())
                    .header("content-type", "application/json")
                    .header("accept", "text/event-stream")
                    .header("X-OpenRouter-Cache", "false")
                    .body(reqwest::Body::wrap(
                        crate::body::SliceBody::new(&body)
                            .map_err(TransportFailure::Body)?
                            .marking(&progress.request),
                    )),
                control,
                secrets,
            )
            .await?
            .check_upstream(control, secrets, |body| refused_upstream(body, secrets))
            .await?;
        response.require_sse(secrets)?;
        let mut state = RouterStream::new();
        if !admitted && observe(StreamEvent::ModelVerified).is_break() {
            return Err(InferenceError::Cancelled);
        }
        let mut verified = !admitted;
        let result = response
            .sse(control, progress, &mut |event, progress| match event {
                SseEvent::Done => {
                    state.finish.done();
                    Ok(ControlFlow::Break(()))
                }
                SseEvent::Data(data) => {
                    let chunk: RouterChunk = serde_json::from_str(data)
                        .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
                    let first_model = !verified && chunk.model.is_some() && !state.finish.failed();
                    if first_model {
                        let reported = chunk.model.as_deref().map(|model| secrets.sanitize(model));
                        if identity.clone().with_reported(reported) != *identity {
                            return Err(ProtocolFailure::ContinuationMismatch.into());
                        }
                        verified = true;
                        if observe(StreamEvent::ModelVerified).is_break() {
                            return Err(InferenceError::Cancelled);
                        }
                    }
                    state.apply(
                        chunk,
                        &mut |event| progress.observe(event, observe),
                        secrets,
                    )?;
                    Ok(ControlFlow::Continue(()))
                }
            })
            .await;
        progress.usage = state.usage;
        let context = result?;
        control
            .check()
            .inspect_err(|_| record_phase(FailurePhase::ReadingBody))?;

        let turn = context.finish(state.finish(identity, secrets, prefix))?;
        if let Some(key) = turn.model_key() {
            *self.identity.write() = Some(key.clone());
        }
        Ok(turn)
    }
}

impl crate::inference::ReplayModel for OpenRouterClient {
    fn resolved_key(&self, options: &crate::model::CompletionOptions) -> ModelKey {
        self.identity
            .read()
            .clone()
            .unwrap_or_else(|| options.initial_key(self.configured_key()))
    }
    async fn exchange<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
        progress: &'a mut Progress,
        identity: &'a ModelKey,
    ) -> Result<AssistantTurn, InferenceError> {
        OpenRouterClient::exchange(self, request, observe, control, progress, identity).await
    }
}

impl Provider for OpenRouterClient {
    async fn attempt<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Attempt {
        self.http
            .generation(
                (&self.name, &self.model),
                crate::model::Backend::OpenRouter,
                "chat-completions",
                request.options,
                async {
                    let mut progress = Progress::new();
                    (
                        crate::inference::retry_opaque(
                            self,
                            request,
                            observe,
                            control,
                            &mut progress,
                        )
                        .await,
                        progress,
                    )
                },
            )
            .await
    }
}

struct RouterRequest<'a> {
    model: &'a str,
    messages: Vec<RouterMessage<'a>>,
    tools: Vec<OpenAiTool<'a>>,
    tool_choice: Option<&'static str>,
    settings: &'a Settings,
    effort: Option<dekopon_core::Effort>,
    session_id: Option<&'a str>,
}

impl RouterRequest<'_> {
    fn chunks(&self) -> Result<Vec<crate::body::Chunk>, serde_json::Error> {
        let mut body = crate::body::JsonBody::default();
        body.raw(b"{\"model\":");
        body.value(self.model)?;
        body.raw(b",\"messages\":[");
        for (index, message) in self.messages.iter().enumerate() {
            if index > 0 {
                body.raw(b",");
            }
            match message {
                RouterMessage::Journal {
                    message,
                    sent,
                    cache,
                } => message.chat(&mut body, sent, cache.as_ref())?,
                RouterMessage::Ordinary(wire) => body.value(wire)?,
                RouterMessage::Assistant { turn, sent } => assistant(&mut body, turn, sent)?,
            }
        }
        body.raw(b"]");
        if let Some(tool_choice) = self.tool_choice {
            body.raw(b",\"tools\":");
            body.value(&self.tools)?;
            body.raw(b",\"tool_choice\":");
            body.value(tool_choice)?;
        }
        body.raw(b",\"stream\":true");
        for (field, raw) in self.settings.request_fields()? {
            body.raw(b",\"");
            body.raw(field.name().as_bytes());
            body.raw(b"\":");
            body.raw(raw.as_bytes());
        }
        if let Some(effort) = self.effort {
            body.raw(br#","reasoning":{"effort":"#);
            body.value(&effort)?;
            body.raw(b"}");
        }
        if let Some(value) = self.session_id {
            body.raw(b",\"session_id\":");
            body.value(value)?;
            if self.model.starts_with("mistralai/") {
                body.raw(b",\"prompt_cache_key\":");
                body.value(value)?;
            }
        }
        body.raw(b"}");
        Ok(body.finish())
    }
}

enum RouterMessage<'a> {
    Ordinary(WireMessage<'a>),
    Journal {
        message: &'a ReplayMessage,
        sent: Vec<OpaqueSource>,
        cache: Option<CacheControl>,
    },
    Assistant {
        turn: &'a AssistantTurn,
        sent: Vec<OpaqueSource>,
    },
}

fn assistant(
    body: &mut JsonBody,
    turn: &AssistantTurn,
    sent: &[OpaqueSource],
) -> Result<(), serde_json::Error> {
    body.raw(br#"{"role":"assistant","content":"#);
    body.value(&turn.content)?;
    if !turn.tool_calls.is_empty() {
        body.raw(br#","tool_calls":"#);
        body.value(&turn.tool_calls)?;
    }
    body.reasoning_details(sent);
    body.raw(b"}");
    Ok(())
}

#[derive(Clone, PartialEq)]
pub(crate) struct Replay {
    pub(crate) reasoning: Vec<OpaqueReasoning>,
}

impl Replay {
    pub(crate) fn has_reasoning(&self) -> bool {
        !self.reasoning.is_empty()
    }
}

#[derive(Deserialize)]
struct RouterChunk {
    id: Option<String>,
    model: Option<String>,
    provider: Option<String>,
    error: Option<RouterError>,
    #[serde(default)]
    choices: Vec<RouterChoice>,
    usage: Option<RouterUsage>,
}

#[derive(Deserialize)]
struct RouterError {
    #[serde(flatten)]
    error: WireError,
    #[serde(default)]
    metadata: Value,
}

#[derive(Deserialize)]
struct RouterUsage {
    #[serde(flatten)]
    tokens: crate::wire::ChatUsage<u64>,
    #[serde(default)]
    cost: Value,
    #[serde(default)]
    cost_details: Value,
}

impl RouterUsage {
    fn into_usage(self) -> ModelUsage {
        ModelUsage {
            cost: self.cost.as_f64().and_then(Cost::from_dollars),
            ..self.tokens.into_openrouter()
        }
    }

    fn record(&self) {
        let span = tracing::Span::current();
        let detail = |name| self.cost_details.get(name).and_then(Value::as_f64);
        for (field, value) in [
            ("usage.cost", self.cost.as_f64()),
            (
                "usage.upstream_inference_cost",
                detail("upstream_inference_cost"),
            ),
            (
                "usage.upstream_inference_prompt_cost",
                detail("upstream_inference_prompt_cost"),
            ),
            (
                "usage.upstream_inference_completions_cost",
                detail("upstream_inference_completions_cost"),
            ),
        ] {
            if let Some(value) = value {
                span.record(field, value);
            }
        }
    }
}

#[derive(Deserialize)]
struct RouterChoice {
    delta: Option<Delta>,
    finish_reason: Option<FinishReason>,
}

#[derive(Default, Deserialize)]
struct Delta {
    content: Option<String>,
    reasoning: Option<Value>,
    reasoning_content: Option<Value>,
    refusal: Option<Value>,
    #[serde(default)]
    reasoning_details: Option<Vec<Value>>,
    #[serde(default)]
    tool_calls: Option<Vec<Value>>,
    #[serde(flatten)]
    other: BTreeMap<String, serde::de::IgnoredAny>,
}

struct RouterStream {
    content: String,
    calls: Vec<Value>,
    reasoning: Vec<Value>,
    response_id: Option<String>,
    model: Option<String>,
    provider: Option<String>,
    reasoning_positions: HashMap<u64, usize>,
    call_positions: HashMap<u64, usize>,
    usage: Option<ModelUsage>,
    finish: StreamFinish,
    choices_seen: bool,
    unrecognized: BTreeSet<String>,
}

fn mark_newest_text(
    messages: &[ModelMessage],
    wire: &mut [RouterMessage<'_>],
    range: Range<usize>,
    ttl: Option<settings::Ttl>,
) {
    for (message, wire) in messages
        .iter()
        .zip(wire)
        .take(range.end)
        .skip(range.start)
        .rev()
    {
        match wire {
            RouterMessage::Journal { message, cache, .. } => {
                if message.cacheable() {
                    *cache = Some(CacheControl::new(ttl));
                    return;
                }
            }
            RouterMessage::Ordinary(wire) => {
                if matches!(
                    message,
                    ModelMessage::User { .. } | ModelMessage::ToolResults { .. }
                ) && wire.mark_last_text(ttl)
                {
                    return;
                }
            }
            RouterMessage::Assistant { .. } => {}
        }
    }
}

fn protocol(message: &str, secrets: DiagnosticSecrets<'_>) -> InferenceError {
    ProtocolFailure::OpenRouter(secrets.sanitize(message)).into()
}

fn refused_upstream(body: &[u8], secrets: DiagnosticSecrets<'_>) -> Option<Upstream> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let error = body.get("error")?;
    let metadata = error.get("metadata").unwrap_or(&Value::Null);
    Some(upstream(metadata, None, secrets))
}

// `raw` and `flagged_input` can quote the person, so nothing here may read them.
fn upstream(
    metadata: &Value,
    chunk_provider: Option<&str>,
    secrets: DiagnosticSecrets<'_>,
) -> Upstream {
    let name = |field| {
        let value = ProviderCode::deserialize(metadata.get(field)?).ok()?;
        PlainName::new(&value.sanitized(secrets))
    };
    let moderated = metadata
        .get("reasons")
        .is_some_and(|reasons| !reasons.is_null());
    let refused = |field, values: &[&str]| {
        metadata
            .get(field)
            .and_then(Value::as_str)
            .is_some_and(|value| values.contains(&value))
    };
    Upstream {
        provider: name("provider_name")
            .or_else(|| PlainName::new(&secrets.sanitize(chunk_provider?))),
        code: name("provider_code"),
        error_type: name("error_type"),
        cause: if moderated
            || refused("error_type", &["refusal", "content_policy_violation"])
            || refused("provider_code", &["content_filter"])
        {
            UpstreamCause::Policy
        } else {
            UpstreamCause::Unspecified
        },
    }
}

impl RouterStream {
    fn new() -> Self {
        Self {
            content: String::new(),
            calls: Vec::new(),
            reasoning: Vec::new(),
            response_id: None,
            model: None,
            provider: None,
            reasoning_positions: HashMap::new(),
            call_positions: HashMap::new(),
            usage: None,
            finish: StreamFinish::Pending,
            choices_seen: false,
            unrecognized: BTreeSet::new(),
        }
    }

    fn apply(
        &mut self,
        chunk: RouterChunk,
        observe: &mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<(), InferenceError> {
        if let Some(usage) = chunk.usage {
            usage.record();
            self.usage = Some(usage.into_usage());
        }
        if let Some(error) = chunk.error {
            let provider = chunk
                .provider
                .as_deref()
                .or_else(|| self.provider.as_deref().filter(|_| self.finish.failed()));
            let upstream = upstream(&error.metadata, provider, secrets);
            return Err(stream_failure(error.error, secrets)
                .with_upstream(upstream)
                .into());
        }
        if self.response_id.is_none()
            && let Some(id) = chunk.id
        {
            tracing::Span::current().record("gen_ai.response.id", secrets.sanitize(&id));
            self.response_id = Some(id);
        }
        for (field, slot, value) in [
            ("gen_ai.response.model", &mut self.model, chunk.model),
            ("model.upstream", &mut self.provider, chunk.provider),
        ] {
            if let Some(value) = value
                && slot.as_ref() != Some(&value)
            {
                tracing::Span::current().record(field, secrets.sanitize(&value));
                *slot = Some(value);
            }
        }
        for choice in chunk.choices {
            self.choices_seen = true;
            if !self.finish.accepts_delta(choice.finish_reason, secrets) {
                break;
            }
            let delta = choice.delta.unwrap_or_default();
            for key in delta.other.into_keys() {
                self.unrecognized.insert(key);
                if self.unrecognized.len() > 8 {
                    self.unrecognized.pop_last();
                }
            }
            if let Some(text) = delta.content.filter(|text| !text.is_empty()) {
                self.content.push_str(&text);
                if observe(StreamEvent::Text(ModelText::from_model(text))).is_break() {
                    return Err(InferenceError::Cancelled);
                }
            }
            let details = delta.reasoning_details.unwrap_or_default();
            let calls = delta.tool_calls.unwrap_or_default();
            let content = !calls.is_empty()
                || crate::openai::reasoned(&details)
                || [delta.reasoning, delta.reasoning_content, delta.refusal]
                    .iter()
                    .flatten()
                    .any(crate::openai::has_output);
            if (content || !details.is_empty())
                && observe(StreamEvent::non_text(content)).is_break()
            {
                return Err(InferenceError::Cancelled);
            }
            for item in details {
                merge_reasoning(
                    &mut self.reasoning,
                    &mut self.reasoning_positions,
                    item,
                    secrets,
                )?;
            }
            for item in calls {
                merge_tool(&mut self.calls, &mut self.call_positions, item, secrets)?;
            }
        }
        Ok(())
    }

    fn finish(
        self,
        identity: &ModelKey,
        secrets: DiagnosticSecrets<'_>,
        mut prefix: Prefix,
    ) -> Result<AssistantTurn, InferenceError> {
        let span = tracing::Span::current();
        span.record("reasoning.items", self.reasoning.len());
        if !self.unrecognized.is_empty() {
            span.record(
                "delta.unrecognized",
                secrets.sanitize(&self.unrecognized.into_iter().collect::<Vec<_>>().join(",")),
            );
        }
        let reason = match self.finish {
            StreamFinish::Pending => return Err(ProtocolFailure::MissingTerminal.into()),
            StreamFinish::Failed(failure) => {
                let upstream = upstream(&Value::Null, self.provider.as_deref(), secrets);
                return Err(failure.with_upstream(upstream).into());
            }
            StreamFinish::Complete(reason) => reason,
        };
        if !self.choices_seen {
            return Err(ProtocolFailure::NoChoices.into());
        }
        let mut calls = Vec::with_capacity(self.calls.len());
        let mut skipped = 0_u64;
        for mut value in self.calls {
            let object = value
                .as_object_mut()
                .ok_or_else(|| protocol("tool call must be an object", secrets))?;
            object.remove("index");
            if let Some(call) = WireToolCall::deserialize(&value)
                .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?
                .into_model(secrets)?
            {
                calls.push(call);
            } else {
                skipped += 1;
            }
        }
        span.record("tool_call.skipped", skipped);
        Ok(complete_turn(
            (!self.content.is_empty()).then_some(self.content),
            calls,
            self.usage,
            reason.as_ref(),
        )
        .with_openrouter_continuation(
            identity.clone().with_reported(
                self.model
                    .as_deref()
                    .or_else(|| identity.reported())
                    .map(|model| secrets.sanitize(model)),
            ),
            Replay {
                reasoning: self
                    .reasoning
                    .iter()
                    .map(|value| prefix.bind(value))
                    .collect::<Result<_, _>>()?,
            },
        ))
    }
}

fn item_index(
    item: &Map<String, Value>,
    secrets: DiagnosticSecrets<'_>,
) -> Result<Option<u64>, InferenceError> {
    match item.get("index") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| protocol("native index must be an unsigned integer", secrets)),
    }
}

fn merge_fields(
    target: &mut Map<String, Value>,
    incoming: Map<String, Value>,
    fragments: &[&str],
    secrets: DiagnosticSecrets<'_>,
) -> Result<(), InferenceError> {
    for (key, value) in incoming {
        if fragments.contains(&key.as_str()) && !value.is_null() {
            let text = value
                .as_str()
                .ok_or_else(|| protocol("native fragment must be text", secrets))?;
            match target.get_mut(&key) {
                Some(Value::String(prior)) => prior.push_str(text),
                None | Some(Value::Null) => {
                    target.insert(key, value);
                }
                _ => return Err(protocol("native fragment must be text", secrets)),
            }
        } else if target.get(&key).is_none_or(Value::is_null) {
            target.insert(key, value);
        }
    }
    Ok(())
}

fn merge_reasoning(
    items: &mut Vec<Value>,
    positions: &mut HashMap<u64, usize>,
    incoming: Value,
    secrets: DiagnosticSecrets<'_>,
) -> Result<(), InferenceError> {
    let object = incoming
        .as_object()
        .ok_or_else(|| protocol("reasoning detail must be an object", secrets))?;
    let index = item_index(object, secrets)?;
    if let Some(index) = index
        && let Some(&position) = positions.get(&index)
    {
        let Value::Object(incoming) = incoming else {
            return Err(protocol("reasoning detail must be an object", secrets));
        };
        let target = items
            .get_mut(position)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| protocol("reasoning detail must be an object", secrets))?;
        merge_fields(target, incoming, &["text", "summary", "data"], secrets)?;
    } else {
        if let Some(index) = index {
            positions.insert(index, items.len());
        }
        items.push(incoming);
    }
    Ok(())
}

fn merge_tool(
    items: &mut Vec<Value>,
    positions: &mut HashMap<u64, usize>,
    incoming: Value,
    secrets: DiagnosticSecrets<'_>,
) -> Result<(), InferenceError> {
    let Value::Object(mut object) = incoming else {
        return Err(protocol("tool fragment must be an object", secrets));
    };
    let index = item_index(&object, secrets)?.unwrap_or(0);
    object.insert("index".into(), index.into());
    let Some(&position) = positions.get(&index) else {
        positions.insert(index, items.len());
        items.push(Value::Object(object));
        return Ok(());
    };
    let target = items
        .get_mut(position)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| protocol("tool fragment must be an object", secrets))?;
    let kind = object
        .get("type")
        .filter(|value| !value.is_null())
        .or_else(|| target.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("function");
    if kind != "function" {
        merge_fields(target, object, &[], secrets)?;
        return Ok(());
    }
    if let Some(function) = object.remove("function").filter(|value| !value.is_null()) {
        let Value::Object(function) = function else {
            return Err(protocol("function fragment must be an object", secrets));
        };
        let existing = target
            .entry("function")
            .or_insert_with(|| Value::Object(Map::new()));
        if existing.is_null() {
            *existing = Value::Object(Map::new());
        }
        let existing = existing
            .as_object_mut()
            .ok_or_else(|| protocol("function fragment must be an object", secrets))?;
        merge_fields(existing, function, &["arguments"], secrets)?;
    }
    merge_fields(target, object, &[], secrets)?;
    Ok(())
}

#[cfg(test)]
mod tests;
