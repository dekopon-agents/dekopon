use std::{sync::Arc, time::Duration};

use crate::{
    calls::{Caller, Parent},
    jobs::{JobOwner, Jobs, Landed, MessageRefusal},
    session::When,
};
use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
};
use dekopon_agent::{
    BrokerLeg, BrokerLegError,
    arrival::{AnswerBy, Cause, RunsAs},
    receipt::{ReadReceipt, Sent, message_id},
};
use dekopon_broker_protocol::{
    AskedRequest, ClientError, TraceParent,
    gateway_control::{
        LOGS_CAPABILITY, LOGS_OPERATION, MESSAGE_OPERATION, MESSAGE_PATH, MODELS_OPERATION,
        Refusal, RequestBody, SPAWN_CAPABILITY, SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES,
        SUBAGENTS_PATH, Scope, SubagentListing, SubagentModel,
    },
};
use dekopon_core::strict_json;
use dekopon_process::JobId;
use dekopon_shell::CapabilityInvoker as _;
use sha2::{Digest as _, Sha256};
use tracing::Instrument as _;

use crate::{
    calls::ParentCall,
    children::{
        Assignment, ChildRefusal, Destination, HelperId, LogError, MODEL_NAME_BYTES, ModelChange,
        ModelFailure, Task, Unavailable, Undelivered, named,
    },
    config::ModelConfig,
};

use super::{Control, Refused, clock, question::Question, refuse, text, verify, verify_get};

const REFUSAL_BYTES: usize = 512;

impl Control {
    fn for_helper(&self, mut parent: Arc<ParentCall>) -> Arc<ParentCall> {
        if parent.origin.caller.job().is_some() {
            let current = self.generation.load();
            if !Arc::ptr_eq(&current.routes, &parent.origin.routes) {
                let call = Arc::make_mut(&mut parent);
                let origin = Arc::make_mut(&mut call.origin);
                origin.routes = Arc::clone(&current.routes);
                origin.route.mounted = call
                    .claim
                    .as_ref()
                    .and_then(|claim| current.routes.route_for_claim(claim))
                    .map_or_else(Arc::default, |route| Arc::clone(&route.mounted));
            }
        }
        parent
    }
}

pub(super) async fn models(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let asked_in = trace_parent(request.headers());
    let scope = match verify_get(&state, request, MODELS_OPERATION).await {
        Ok(assertion) => assertion.scope,
        Err(status) => return status.into_response(),
    };
    let Some(parent) = state.calls.parent(&scope) else {
        return text(
            StatusCode::NOT_FOUND,
            "list models from a turn or a job".to_owned(),
        );
    };
    let parent = state.for_helper(parent);
    let startable = match startable(&state, &parent, &scope, asked_in).await {
        Ok(startable) => startable,
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_agent_models_failed", class: "broker", error: &error);
            // The provider reads every 503 as the verifier's and drops its text.
            return text(
                StatusCode::BAD_GATEWAY,
                "the models you can start could not be checked; try again later".to_owned(),
            );
        }
    };
    let mut you = None;
    let models = startable
        .into_iter()
        .map(|model| {
            let name = model.name();
            if name == parent.model.name() {
                you = Some(name);
            }
            SubagentModel {
                name,
                upstream: model.vendor_model(),
                description: model.description(),
            }
        })
        .collect();
    axum::Json(SubagentListing { you, models }).into_response()
}

#[derive(Debug, thiserror::Error)]
enum Unlisted {
    #[error("the assertion names no provider or the call no person")]
    Unnamed,
    #[error("invalid spawn capability")]
    Capability(#[from] dekopon_core::IdentifierError),
    #[error("could not prepare the saved task for the new model: {0}")]
    Task(#[from] serde_json::Error),
    #[error("the broker could not be asked")]
    Broker(#[from] ClientError),
}

fn spawn_request(state: &Control, model: &str, body: String) -> AskedRequest {
    AskedRequest {
        method: "POST".to_owned(),
        url: format!("{}{SUBAGENTS_PATH}/{model}", state.verifier.audience()),
        headers: [("content-type".to_owned(), "application/json".to_owned())].into(),
        body,
    }
}

async fn startable<'a>(
    state: &Control,
    parent: &'a ParentCall,
    scope: &Scope,
    asked_in: Option<TraceParent>,
) -> Result<Vec<&'a ModelConfig>, Unlisted> {
    let (Some(claim), Some(provider)) = (&parent.claim, &scope.provider) else {
        return Err(Unlisted::Unnamed);
    };
    let models: Vec<_> = state.children.available(parent).collect();
    let requests: Vec<_> = models
        .iter()
        .map(|model| spawn_request(state, model.name(), r#"{"task":"","input":""}"#.to_owned()))
        .collect();
    let question = Question {
        client: state.children.client()?,
        claim,
        trace_parent: asked_in.unwrap_or_else(|| parent.origin.identifiers.trace_parent()),
        invocation: scope.invocation.clone(),
        provider: provider.clone(),
    };
    let spawn = SPAWN_CAPABILITY.parse()?;
    let passes = question.passes(&spawn, &requests).await?;
    Ok(models
        .into_iter()
        .zip(passes)
        .filter_map(|(model, passes)| passes.then_some(model))
        .collect())
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    let fields = strict_json::object(bytes).map_err(serde::de::Error::custom)?;
    serde_json::from_value(serde_json::Value::Object(fields))
}

pub(super) async fn signed_body(
    state: &Control,
    request: Request<Body>,
    operation: &str,
    limit: usize,
) -> Result<(Scope, axum::body::Bytes), Response> {
    let assertion = verify(
        state,
        request.uri(),
        request.headers(),
        operation,
        RequestBody::Sha256,
    )
    .await
    .map_err(IntoResponse::into_response)?;
    let Some(expected_body) = assertion.body_sha256 else {
        return Err(refuse(Refused::Assertion(Refusal::DigestMissing)).into_response());
    };
    let Ok(now) = clock() else {
        return Err(StatusCode::SERVICE_UNAVAILABLE.into_response());
    };
    let remaining = Duration::from_secs(assertion.expires_at).saturating_sub(now);
    let bytes = match tokio::time::timeout(
        remaining,
        axum::body::to_bytes(request.into_body(), limit),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error)) => {
            dekopon_core::warn_event!(event: "gateway_control_body_failed", class: "body", error: &error);
            return Err(usage("the request body is too large"));
        }
        Err(_elapsed) => {
            return Err(refuse(Refused::Assertion(Refusal::Expired)).into_response());
        }
    };
    match clock() {
        Ok(now) if now.as_secs() < assertion.expires_at => {}
        Ok(_) => return Err(refuse(Refused::Assertion(Refusal::Expired)).into_response()),
        Err(status) => return Err(status.into_response()),
    }
    if <[u8; 32]>::from(Sha256::digest(&bytes)) != expected_body {
        return Err(refuse(Refused::DigestMismatch).into_response());
    }
    Ok((assertion.scope, bytes))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Message {
    text: String,
    #[serde(default, deserialize_with = "requested_model")]
    #[schemars(with = "String")]
    model: Option<String>,
    #[serde(default)]
    steer: When,
    #[serde(default)]
    assets: Vec<String>,
}

fn requested_model<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<String>, D::Error> {
    use serde::Deserialize as _;
    String::deserialize(value).map(Some)
}

impl Message {
    const MAX_JSON_BYTES: usize = 8 * 1024;
}

#[derive(Clone, Copy)]
enum Target {
    Parent,
    Subagent(HelperId),
    Job(JobId),
    Zero,
}

impl Target {
    fn parse(address: &str) -> Option<Self> {
        let number = |text: &str| -> Option<u64> {
            let plain = text.bytes().all(|b| b.is_ascii_digit()) && !text.starts_with('0');
            plain.then(|| text.parse().ok())?
        };
        match address {
            "parent" => Some(Self::Parent),
            "0" => Some(Self::Zero),
            _ => match address.strip_prefix('s') {
                Some(id) => Some(Self::Subagent(HelperId(number(id)?))),
                None => Some(Self::Job(JobId::new(number(address)?))),
            },
        }
    }

    fn address(self) -> String {
        match self {
            Self::Parent => "parent".to_owned(),
            Self::Subagent(id) => id.to_string(),
            Self::Job(job) => format!("job {job}"),
            Self::Zero => "0".to_owned(),
        }
    }
}

fn sender(caller: Caller) -> Option<String> {
    match caller {
        Caller::Turn => Some("turn".to_owned()),
        Caller::Job(job) | Caller::Subagent(Parent::Blocked(Some(job))) => {
            Some(format!("job {job}"))
        }
        Caller::Subagent(Parent::Free(id)) => Some(id.to_string()),
        Caller::Subagent(Parent::Blocked(None)) => None,
    }
}

pub(super) fn trace_parent(headers: &axum::http::HeaderMap) -> Option<TraceParent> {
    headers.get("traceparent")?.to_str().ok()?.parse().ok()
}

fn join_trace(span: &tracing::Span, trace_parent: Option<TraceParent>) {
    if let Some(trace_parent) = trace_parent
        && let Err(error) = dekopon_telemetry::parent_remote(
            span,
            dekopon_telemetry::TraceContextParts {
                trace_id: trace_parent.trace_id(),
                span_id: trace_parent.parent_id(),
                flags: trace_parent.flags(),
            },
        )
    {
        tracing::debug!(
            name: "gateway.subagent.trace.parent.ignored",
            error = %error,
            "gateway.subagent.trace.parent.ignored"
        );
    }
}

struct Taken {
    receivers: usize,
    report: String,
}

const FINISHING: &str = "the subagent is finishing. Send the message again when it ends";
const ACCESS_CHANGED: &str = "the subagent's access changed. Check its work before starting again";

async fn select_files(
    parent: &ParentCall,
    names: &[String],
) -> Result<crate::asset::Selection, Unsent> {
    use dekopon_agent::attachment::{ChatAssetRefusal, RunRefusal};
    let mut args = Vec::with_capacity(names.len());
    for name in names {
        let number = dekopon_core::AssetNumber::parse(name).ok_or(Unsent::InvalidAsset)?;
        args.push(dekopon_shell::Arg::Asset(number));
    }
    let Some(dekopon_shell::Arg::Asset(first)) = args.first() else {
        return Ok(Default::default());
    };
    let assets = parent
        .origin
        .assets
        .as_ref()
        .ok_or(Unsent::Files(RunRefusal::File {
            id: first.get(),
            reason: ChatAssetRefusal::UnknownAsset,
        }))?;
    tokio::select! {
        biased;
        () = parent.tree.cancelled() => Err(Unsent::Interrupted),
        () = tokio::time::sleep(parent.tree.remaining()) => Err(Unsent::Interrupted),
        result = assets.select(&args) => result.map_err(Unsent::Files),
    }
}

enum Unsent {
    InvalidAsset,
    Files(dekopon_agent::attachment::RunRefusal),
    Interrupted,
    Unavailable(HelperId),
    Lookup(HelperId),
    TurnEnded,
    ModelChanged(ModelChange, String),
    ModelWhileRunning,
    InvalidModel,
    Admitted(StatusCode, String),
    Undelivered(Undelivered),
    SteeredHelper,
    SpawnDenied(&'static str),
    Check(Unlisted),
    Child(StatusCode, String),
    Address,
    Job(String),
    Zero,
    Body,
    TooLong,
    Refused(MessageRefusal),
}

impl From<MessageRefusal> for Unsent {
    fn from(reason: MessageRefusal) -> Self {
        Self::Refused(reason)
    }
}

impl Unsent {
    const fn name(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "unavailable",
            Self::Lookup(_) => "lookup-failed",
            Self::TurnEnded => "turn-ended",
            Self::ModelChanged(ModelChange::Unmounted(_), _) => crate::children::UNMOUNTED_MODEL,
            Self::ModelChanged(ModelChange::Changed(_), _) => "model-changed",
            Self::ModelWhileRunning => "model-while-running",
            Self::InvalidModel => "invalid-model",
            Self::Undelivered(Undelivered::RunningForOther(_)) => "running-for-other",
            Self::Undelivered(Undelivered::AccessChanged) => "access-changed",
            Self::Undelivered(Undelivered::Mailbox(crate::children::Refused::Finished)) => {
                "finishing"
            }
            Self::Undelivered(Undelivered::Mailbox(crate::children::Refused::Full)) => "full",
            Self::SteeredHelper => "steered-helper",
            Self::SpawnDenied(_) => "spawn-denied",
            Self::Check(_) => "check-failed",
            Self::Child(..) | Self::Admitted(..) => "helper-failed",
            Self::Address | Self::Job(_) | Self::Zero => "invalid-address",
            Self::InvalidAsset | Self::Files(_) => "invalid-asset",
            Self::Interrupted => "interrupted",
            Self::Body => "invalid-body",
            Self::TooLong => "too-long",
            Self::Refused(reason) => reason.name(),
        }
    }
}

impl IntoResponse for Unsent {
    fn into_response(self) -> Response {
        match self {
            Self::Unavailable(id) => text(
                StatusCode::NOT_FOUND,
                format!(
                    "no subagent {id} of yours in this chat. Find the ID under the answer or in jobs"
                ),
            ),
            Self::Lookup(id) => text(
                StatusCode::BAD_GATEWAY,
                format!(
                    "could not check access to subagent {id}, so the message was not sent. Try again"
                ),
            ),
            Self::TurnEnded => text(
                StatusCode::REQUEST_TIMEOUT,
                "the turn ended before the message was sent".to_owned(),
            ),
            Self::ModelChanged(change, advice) => text(
                StatusCode::CONFLICT,
                match change {
                    ModelChange::Unmounted(name) => unmounted_model(&name, &advice),
                    ModelChange::Changed(name) => {
                        format!("model {name} changed or is missing. {advice}")
                    }
                },
            ),
            Self::ModelWhileRunning => usage(
                "only a finished subagent can switch models. Omit --model or wait until it ends",
            ),
            Self::InvalidModel => {
                usage("use --model with a short model name such as blue, without the vendor")
            }
            Self::Undelivered(Undelivered::RunningForOther(id)) => text(
                StatusCode::CONFLICT,
                dekopon_shell::JobRefusal::RunningForOther(id).to_string(),
            ),
            Self::Undelivered(Undelivered::AccessChanged) => {
                text(StatusCode::FORBIDDEN, ACCESS_CHANGED.to_owned())
            }
            Self::Undelivered(Undelivered::Mailbox(crate::children::Refused::Finished)) => {
                text(StatusCode::CONFLICT, FINISHING.to_owned())
            }
            Self::Undelivered(Undelivered::Mailbox(crate::children::Refused::Full)) => text(
                StatusCode::TOO_MANY_REQUESTS,
                "the subagent has no room for another message. Try again after its next step"
                    .to_owned(),
            ),
            Self::SteeredHelper => {
                usage("the subagent has stopped. Send the message without --steer")
            }
            Self::SpawnDenied(advice) => text(
                StatusCode::FORBIDDEN,
                format!("you can't start this subagent's model. {advice}"),
            ),
            Self::Check(error) => {
                dekopon_core::warn_event!(event: "gateway_pickup_check_failed", class: "broker", error: &error);
                text(
                    StatusCode::BAD_GATEWAY,
                    "could not check access to the subagent's model. Try again this turn"
                        .to_owned(),
                )
            }
            Self::Child(status, line) | Self::Admitted(status, line) => text(status, line),
            Self::Address => usage(
                "use `dekopon agent message s7 \"...\"` with the ID from `jobs` or the question, or use `parent`",
            ),
            Self::Zero => usage(
                "to ask the agent that started you, use `dekopon agent message parent \"...\"`",
            ),
            Self::Job(hint) => text(StatusCode::BAD_REQUEST, hint),
            Self::InvalidAsset => usage(
                "use --asset chat-asset:1001 with a number from `asset ls` and a subagent target",
            ),
            Self::Files(error) => text(
                StatusCode::BAD_REQUEST,
                format!("{error}. Check `asset ls` or omit --asset"),
            ),
            Self::Interrupted => text(
                StatusCode::REQUEST_TIMEOUT,
                "file selection interrupted. Try again next turn".to_owned(),
            ),
            Self::Body => usage(
                r#"send {"text": string} with an optional boolean "steer" or a "model" name for a finished subagent"#,
            ),
            Self::TooLong => usage("the message is over 8192 bytes as JSON; shorten it"),
            Self::Refused(reason) => refused(&reason),
        }
    }
}

async fn current_leg(
    state: &Control,
    scope: &Scope,
    parent: &Arc<ParentCall>,
) -> Result<Option<BrokerLeg>, BrokerLegError> {
    let client = state.children.client()?;
    let leg = tokio::select! {
        biased;
        () = parent.tree.cancelled() => return Ok(None),
        () = tokio::time::sleep(parent.tree.remaining()) => return Ok(None),
        result = BrokerLeg::connect(client, parent.claim.clone()) => result?,
    };
    Ok(state
        .calls
        .parent(scope)
        .filter(|live| Arc::ptr_eq(live, parent))
        .map(|_| leg))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "view", rename_all = "lowercase", deny_unknown_fields)]
enum Read {
    List {},
    Logs {
        id: String,
        before: Option<std::num::NonZeroU64>,
    },
}

pub(super) async fn logs(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let asked_in = trace_parent(request.headers());
    let (scope, bytes) = match signed_body(&state, request, LOGS_OPERATION, 1024).await {
        Ok(body) => body,
        Err(response) => return response,
    };
    let read = match decode::<Read>(&bytes) {
        Ok(read) => read,
        Err(error) => {
            return text(
                StatusCode::BAD_REQUEST,
                format!("invalid log request: {error}. Run `dekopon agent logs --help`"),
            );
        }
    };
    let outside = || {
        text(
            StatusCode::NOT_FOUND,
            "read subagent logs from a turn or a job".to_owned(),
        )
    };
    let Some(parent) = state.calls.parent(&scope) else {
        return outside();
    };
    let span = tracing::info_span!("gateway.subagent.logs", subagent.parent_invocation = %scope.invocation);
    join_trace(
        &span,
        Some(asked_in.unwrap_or_else(|| parent.origin.identifiers.trace_parent())),
    );
    let lookup = current_leg(&state, &scope, &parent)
        .instrument(span.clone())
        .await;
    let _entered = span.enter();
    let current = match lookup {
        Ok(Some(leg)) => leg,
        Ok(None) => return outside(),
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_helper_lookup_failed", class: "broker", error: &error);
            return text(
                StatusCode::BAD_GATEWAY,
                "could not check access to subagent logs. Try again this turn".to_owned(),
            );
        }
    };
    if !current.is_granted(LOGS_CAPABILITY) {
        return text(
            StatusCode::FORBIDDEN,
            "check jobs for background answers or ask for gateway-control.agent.logs".to_owned(),
        );
    }
    let histories = &state.calls.histories;
    match read {
        Read::List {} => text(StatusCode::OK, histories.list(&parent, &current)),
        Read::Logs { id, before } => {
            let Some(Target::Subagent(id)) = Target::parse(&id) else {
                return usage("copy a subagent ID such as s7 from dekopon agent list");
            };
            match histories.logs(&parent, &current, id, before) {
                Ok(page) => text(StatusCode::OK, page),
                Err(error @ LogError::Missing(_)) => text(StatusCode::NOT_FOUND, error.to_string()),
                Err(error @ LogError::Lost(_)) => text(StatusCode::CONFLICT, error.to_string()),
            }
        }
    }
}

pub(super) fn logs_openapi() -> serde_json::Value {
    serde_json::json!({
        "post": {
            "operationId": "readSubagentLogs",
            "summary": "List subagents here or read your runs' completed steps before an optional step number",
            "description": format!("Sign as {LOGS_OPERATION}. Each reply fits in 64 KiB."),
            "security": [{"brokerAssertion": []}],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": super::inline_schema::<Read>()}}
            },
            "responses": {
                "200": plain("Newest subagents first or the newest page of steps in order"),
                "400": plain("Invalid view, ID or step number"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "403": plain("Access refused"),
                "404": plain("No live parent call or no such subagent in this chat"),
                "409": plain("History unavailable"),
                "502": plain("Authorization check failed"),
                "503": {"description": "The verifier clock is unavailable"}
            }
        }
    })
}

struct Sending {
    scope: Scope,
    caller: Option<Caller>,
    target: Option<Target>,
    asked_in: Option<TraceParent>,
    span: tracing::Span,
}

impl Sending {
    fn delivery_failed(error: dekopon_concurrency::OffloadError) -> Unsent {
        dekopon_core::warn_event!(event: "gateway_helper_delivery_failed", class: "worker", error: &error);
        Unsent::Child(
            StatusCode::INTERNAL_SERVER_ERROR,
            "message delivery was interrupted. Check the subagent's work before sending again"
                .to_owned(),
        )
    }

    fn open(
        state: &Control,
        scope: Scope,
        target: Option<Target>,
        asked_in: Option<TraceParent>,
    ) -> Self {
        let parent = state.calls.parent(&scope);
        let trace = asked_in.or_else(|| {
            parent
                .as_ref()
                .map(|call| call.origin.identifiers.trace_parent())
        });
        let caller = parent.map(|call| call.origin.caller);
        let span = tracing::info_span!(
            "agent.message.send",
            agent.message.id = tracing::field::Empty,
            agent.message.route = "live",
            agent.message.from = caller.and_then(sender),
            agent.message.to = target.map(Target::address),
            agent.message.bytes = tracing::field::Empty,
            agent.message.steer = tracing::field::Empty,
            agent.message.receivers = tracing::field::Empty,
            agent.message.outcome = tracing::field::Empty,
        );
        join_trace(&span, trace);
        if let Some(context) = dekopon_telemetry::span_trace_context(&span) {
            span.record("agent.message.id", message_id(context));
        }
        Self {
            scope,
            caller,
            target,
            asked_in,
            span,
        }
    }

    async fn run(&self, state: &Control, bytes: &[u8]) -> Result<Taken, Unsent> {
        let jobs = &state.children.jobs;
        let target = self.target.ok_or(Unsent::Address)?;
        let message = decode::<Message>(bytes).map_err(|error| {
            tracing::debug!(name: "gateway.message.invalid", %error, "gateway.message.invalid");
            Unsent::Body
        })?;
        self.span.record("agent.message.bytes", message.text.len());
        self.span.record(
            "agent.message.steer",
            match message.steer {
                When::Interrupt => true,
                When::NextStep => false,
            },
        );
        if serde_json::json!(&message.text).to_string().len() > Message::MAX_JSON_BYTES {
            return Err(Unsent::TooLong);
        }
        let sent = dekopon_telemetry::span_trace_context(&self.span)
            .map(|context| Sent::new(context, target.address()));
        match target {
            Target::Subagent(id) => {
                self.pickup(state, id, message, sent)
                    .instrument(self.span.clone())
                    .await
            }
            Target::Parent if message.model.is_some() => Err(Unsent::ModelWhileRunning),
            Target::Parent if !message.assets.is_empty() => Err(Unsent::InvalidAsset),
            Target::Parent => {
                let landed = self.ask(jobs, message, sent).await?;
                Ok(Taken {
                    receivers: 1,
                    report: landed.report().to_owned(),
                })
            }
            Target::Zero => Err(Unsent::Zero),
            Target::Job(job) => {
                let call = state.calls.parent(&self.scope).ok_or(Unsent::Address)?;
                let owner = call
                    .claim
                    .as_ref()
                    .and_then(JobOwner::from_claim)
                    .ok_or(Unsent::Address)?;
                Err(Unsent::Job(jobs.job_hint(owner, call.origin.parent, job)))
            }
        }
    }

    async fn pickup(
        &self,
        state: &Control,
        id: HelperId,
        mut message: Message,
        sent: Option<Sent>,
    ) -> Result<Taken, Unsent> {
        if message.text.trim().is_empty() {
            return Err(MessageRefusal::MissingText.into());
        }
        let parent = state
            .calls
            .parent(&self.scope)
            .ok_or(Unsent::Unavailable(id))?;
        let current = current_leg(state, &self.scope, &parent)
            .await
            .map_err(|error| {
                dekopon_core::warn_event!(event: "gateway_helper_lookup_failed", class: "broker", error: &error);
                Unsent::Lookup(id)
            })?
            .ok_or(Unsent::TurnEnded)?;
        let selection = select_files(&parent, &message.assets).await?;
        if !selection.files.is_empty() {
            message.text.push_str(&format!(
                "\n\n[gateway: files shared with you: {}]",
                selection.note()
            ));
        }
        let registered = parent;
        let parent = state.for_helper(Arc::clone(&registered));
        let advice =
            || dekopon_broker_protocol::gateway_control::model_advice(|id| current.is_granted(id));
        let histories = &state.calls.histories;
        let spawn = match histories
            .lookup(
                id,
                &parent,
                crate::children::required_grant(&current).as_ref(),
            )
            .ok_or(Unsent::Unavailable(id))?
        {
            Destination::AccessChanged => {
                return Err(Unsent::Undelivered(Undelivered::AccessChanged));
            }
            Destination::Live(spawn, owner) => {
                if message.model.is_some() {
                    return Err(Unsent::ModelWhileRunning);
                }
                spawn
                    .check_model(&parent)
                    .map_err(|change| Unsent::ModelChanged(change, advice().to_owned()))?;
                let arrival = crate::session::FromParent {
                    owner,
                    selection,
                    who: RunsAs {
                        person: self.scope.subject.clone(),
                        agent: self.scope.agent.clone(),
                        cause: Cause::Asked,
                    },
                    text: message.text,
                    when: message.steer,
                    answers: AnswerBy::FinalAnswer,
                };
                let calls = Arc::clone(&state.calls);
                let jobs = Arc::clone(&state.children.jobs);
                let scope = self.scope.clone();
                dekopon_concurrency::offload(move || {
                    if !calls
                        .parent(&scope)
                        .is_some_and(|call| Arc::ptr_eq(&call, &registered))
                    {
                        return Err(Unsent::TurnEnded);
                    }
                    calls
                        .histories
                        .deliver(&spawn, &current, &jobs, arrival, sent.as_ref())
                        .map_err(Unsent::Undelivered)
                })
                .await
                .map_err(Self::delivery_failed)??;
                return Ok(Taken {
                    receivers: 1,
                    report: format!("{id} accepted the message for its next step"),
                });
            }
            Destination::Ended(spawn) => spawn,
        };
        let model = message.model.as_deref().unwrap_or(&spawn.model);
        if model == spawn.model {
            spawn
                .check_model(&parent)
                .map_err(|change| Unsent::ModelChanged(change, format!(
                    "Use `dekopon agent message {id} --model NAME 'Finish.'` to continue on another model. {}", advice()
                )))?;
        } else if !named(model) {
            return Err(Unsent::InvalidModel);
        }
        if let When::Interrupt = message.steer {
            return Err(Unsent::SteeredHelper);
        }
        let pickup = spawn
            .pickup(model)
            .map_err(|error| Unsent::Check(Unlisted::Task(error)))?;
        let check = async {
            let question = Question {
                client: state.children.client()?,
                claim: parent.claim.as_ref().ok_or(Unlisted::Unnamed)?,
                trace_parent: self
                    .asked_in
                    .unwrap_or_else(|| parent.origin.identifiers.trace_parent()),
                invocation: self.scope.invocation.clone(),
                provider: "gateway-control".parse()?,
            };
            let request = spawn_request(state, model, pickup.body().to_owned());
            question
                .passes(&SPAWN_CAPABILITY.parse()?, &[request])
                .await
                .map_err(Unlisted::Broker)
        };
        let passes = tokio::select! {
            biased;
            () = parent.tree.cancelled() => return Err(Unsent::TurnEnded),
            () = tokio::time::sleep(parent.tree.remaining()) => return Err(Unsent::TurnEnded),
            result = check => result.map_err(Unsent::Check)?,
        };
        if passes != [true] {
            return Err(Unsent::SpawnDenied(model_advice(state, &self.scope).await));
        }
        if !state
            .calls
            .parent(&self.scope)
            .is_some_and(|live| Arc::ptr_eq(&live, &registered))
        {
            return Err(Unsent::TurnEnded);
        }
        let receipt = sent.map(|sent| ReadReceipt::offered(sent, &self.span));
        let task = Assignment::Continue(pickup, message.text, receipt.clone(), selection);
        let report = run_child(state, parent, &self.scope, model, task, self.asked_in)
            .await
            .map_err(|(status, line)| {
                if receipt.as_ref().is_some_and(ReadReceipt::was_accepted) {
                    Unsent::Admitted(status, line)
                } else {
                    Unsent::Child(status, line)
                }
            })?;
        Ok(Taken {
            receivers: 1,
            report,
        })
    }

    async fn ask(
        &self,
        jobs: &Jobs,
        message: Message,
        sent: Option<Sent>,
    ) -> Result<Landed, MessageRefusal> {
        let answer = match (self.caller, message.steer) {
            (Some(Caller::Subagent(Parent::Blocked(_))), When::NextStep | When::Interrupt) => {
                return Err(MessageRefusal::ParentWaiting);
            }
            (Some(Caller::Subagent(Parent::Free(_))), When::Interrupt) => {
                return Err(MessageRefusal::SteeredParent);
            }
            (Some(Caller::Subagent(Parent::Free(id))), When::NextStep) => {
                jobs.ask(id, message.text, self.asked_in, sent)?
            }
            (Some(Caller::Turn | Caller::Job(_)) | None, When::NextStep | When::Interrupt) => {
                return Err(MessageRefusal::NoParent);
            }
        };
        dekopon_concurrency::wait("jobs.question", answer)
            .await
            .map_err(|_untaken| MessageRefusal::ParentBusy)
    }
}

pub(super) async fn message(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let asked_in = trace_parent(request.headers());
    let target = request
        .uri()
        .path()
        .strip_prefix(MESSAGE_PATH)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(Target::parse);
    let (scope, bytes) = match signed_body(&state, request, MESSAGE_OPERATION, 16 * 1024).await {
        Ok(body) => body,
        Err(response) => return response,
    };
    let sending = Sending::open(&state, scope, target, asked_in);
    // Entering the span here would put a question's new turn in the asker's trace, where call ids repeat.
    let sent = sending.run(&state, &bytes).await;
    let (receivers, outcome) = match &sent {
        Ok(taken) => (taken.receivers, "accepted"),
        Err(unsent @ Unsent::Admitted(..)) => (1, unsent.name()),
        Err(unsent) => (0, unsent.name()),
    };
    sending.span.record("agent.message.receivers", receivers);
    sending.span.record("agent.message.outcome", outcome);
    match sent {
        Ok(taken) => text(StatusCode::OK, taken.report),
        Err(unsent) => unsent.into_response(),
    }
}

fn refused(reason: &MessageRefusal) -> Response {
    let status = match reason {
        MessageRefusal::NoParent => StatusCode::NOT_FOUND,
        MessageRefusal::InvitationEnded => StatusCode::FORBIDDEN,
        MessageRefusal::ParentWaiting => StatusCode::CONFLICT,
        MessageRefusal::ParentBusy => StatusCode::TOO_MANY_REQUESTS,
        MessageRefusal::MissingText | MessageRefusal::SteeredParent => StatusCode::BAD_REQUEST,
    };
    text(status, reason.to_string())
}

pub(super) async fn spawn(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let model = request
        .uri()
        .path()
        .strip_prefix(SUBAGENTS_PATH)
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|segment| named(segment))
        .map(str::to_owned);
    let trace_parent = trace_parent(request.headers());
    let (scope, bytes) =
        match signed_body(&state, request, SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES).await {
            Ok(body) => body,
            Err(response) => return response,
        };
    let Some(model) = model else {
        return text(
            StatusCode::NOT_FOUND,
            format!("unknown model. {}", model_advice(&state, &scope).await),
        );
    };
    let Ok(task) = decode::<Task>(&bytes) else {
        return usage(
            "send task and input as strings and optionally effort (see dekopon agent spawn --help)",
        );
    };
    let Some(parent) = state.calls.parent(&scope) else {
        return text(
            StatusCode::NOT_FOUND,
            "spawn a subagent from a turn or a job".to_owned(),
        );
    };
    let selection = match select_files(&parent, &task.assets).await {
        Ok(files) => files,
        Err(error) => return error.into_response(),
    };
    let body = match String::from_utf8(bytes.to_vec()) {
        Ok(body) => body,
        Err(error) => {
            tracing::debug!(name: "gateway.spawn.encoding", %error, "gateway.spawn.encoding");
            return usage("send the task and input as UTF-8");
        }
    };
    match run_child(
        &state,
        state.for_helper(parent),
        &scope,
        &model,
        Assignment::Start(task, body, selection),
        trace_parent,
    )
    .await
    {
        Ok(answer) => text(StatusCode::OK, answer),
        Err((status, line)) => text(status, line),
    }
}

async fn run_child(
    state: &Control,
    parent: Arc<ParentCall>,
    scope: &Scope,
    model: &str,
    task: Assignment,
    trace_parent: Option<TraceParent>,
) -> Result<String, (StatusCode, String)> {
    let span = crate::children::subagent_span(
        &parent.origin.route.agent,
        parent.conversation_id(),
        task.original_task(),
        model,
        &scope.invocation,
    );
    join_trace(&span, trace_parent);
    let continuing = match &task {
        Assignment::Start(..) => false,
        Assignment::Continue(..) => true,
    };
    let outcome = state
        .children
        .run(parent, model, task)
        .instrument(span.clone())
        .await;
    let (status, line) = match outcome {
        Ok(answer) => return Ok(answer),
        Err(ChildRefusal::Unavailable) => (
            StatusCode::NOT_FOUND,
            "subagent unavailable. Find the ID under the answer or in jobs".to_owned(),
        ),
        Err(ChildRefusal::RunningForOther(id)) => (
            StatusCode::CONFLICT,
            dekopon_shell::JobRefusal::RunningForOther(id).to_string(),
        ),
        Err(ChildRefusal::Finishing) => (StatusCode::CONFLICT, FINISHING.to_owned()),
        Err(ChildRefusal::AccessChanged) => (StatusCode::FORBIDDEN, ACCESS_CHANGED.to_owned()),
        Err(ChildRefusal::UnknownModel) => (
            StatusCode::NOT_FOUND,
            format!(
                "unknown model {model}. {}",
                model_advice(state, scope).await
            ),
        ),
        Err(ChildRefusal::UnmountedModel) => (
            StatusCode::CONFLICT,
            unmounted_model(model, model_advice(state, scope).await),
        ),
        Err(ChildRefusal::UnbudgetedModel) => (
            StatusCode::CONFLICT,
            format!(
                "unbudgeted model {model}. {}",
                model_advice(state, scope).await
            ),
        ),
        Err(ChildRefusal::Busy) => (
            StatusCode::TOO_MANY_REQUESTS,
            "the gateway has no room for another subagent right now, so this one didn't start. `jobs` shows your background work".to_owned(),
        ),
        Err(ChildRefusal::OverBudget(refusal, Ok(_))) if continuing => (
            StatusCode::BAD_GATEWAY,
            format!("message kept; the model request was refused: {refusal}"),
        ),
        Err(ChildRefusal::OverBudget(refusal, _)) => (StatusCode::BAD_GATEWAY, refusal.to_string()),
        Err(ChildRefusal::Model { pickup, failure }) => (
            StatusCode::BAD_GATEWAY,
            model_refusal(model, continuing, pickup, failure),
        ),
        Err(ChildRefusal::Failed(reason)) => (StatusCode::BAD_GATEWAY, reason),
        Err(ChildRefusal::Steps(maximum)) => (
            StatusCode::BAD_GATEWAY,
            dekopon_agent::prompt::PromptError::MaxSteps { maximum }.to_string(),
        ),
        Err(ChildRefusal::Stopped(pickup)) => (
            StatusCode::BAD_GATEWAY,
            match pickup {
                Ok(id) => format!("subagent {id} stopped. Check its work before starting again."),
                Err(reason) => format!(
                    "subagent stopped. Cannot continue: {reason}. Check its work before starting again."
                ),
            },
        ),
        Err(ChildRefusal::Cancelled) => (StatusCode::BAD_GATEWAY, "cancelled".to_owned()),
        Err(ChildRefusal::Deadline(after)) => (
            StatusCode::GATEWAY_TIMEOUT,
            format!("deadline after {} s", after.as_secs()),
        ),
    };
    Err((status, refusal_line(line)))
}

fn model_refusal(
    model: &str,
    continuing: bool,
    pickup: Result<HelperId, Unavailable>,
    failure: ModelFailure,
) -> String {
    let prefix = match &pickup {
        Ok(id) => format!("{id}: "),
        Err(reason) => {
            format!("Cannot continue: {reason}. Check its work before starting again. ")
        }
    };
    match failure {
        ModelFailure::Other(reason) => format!("{prefix}{reason}"),
        ModelFailure::AtEffort { effort, words } => {
            let effort = effort.label();
            let advice = match (continuing, pickup) {
                (true, Ok(id)) => format!(
                    " — the same model keeps {effort}. If the level is the problem and another model is allowed, try `dekopon agent message {id} --model NAME 'Finish'`."
                ),
                (false, _) | (true, Err(_)) => {
                    "; if that is about the level, try another or leave out --effort".to_owned()
                }
            };
            let room = REFUSAL_BYTES - advice.len();
            let mut line = format!("{prefix}{model} failed at effort {effort}: HTTP 400:");
            for word in words.split_whitespace() {
                line.push(' ');
                line.push_str(word);
                if line.len() > room {
                    line.truncate(line.floor_char_boundary(room - '…'.len_utf8()));
                    line.push('…');
                    break;
                }
            }
            line.push_str(&advice);
            line
        }
    }
}

fn unmounted_model(model: &str, advice: &str) -> String {
    format!("model {model} is unavailable in this chat. {advice}")
}

async fn model_advice(state: &Control, scope: &Scope) -> &'static str {
    let leg = match state.calls.parent(scope) {
        Some(parent) => match current_leg(state, scope, &parent).await {
            Ok(leg) => leg,
            Err(error) => {
                dekopon_core::warn_event!(event: "gateway_helper_lookup_failed", class: "broker", error: &error);
                None
            }
        },
        None => None,
    };
    dekopon_broker_protocol::gateway_control::model_advice(|id| {
        leg.is_some_and(|leg| leg.is_granted(id))
    })
}

fn refusal_line(mut line: String) -> String {
    if line.len() > REFUSAL_BYTES {
        line.truncate(line.floor_char_boundary(REFUSAL_BYTES - '…'.len_utf8()));
        line.push('…');
    }
    line.replace(crate::config::LINE_BREAKS, " ")
}

pub(super) fn usage(reason: &'static str) -> Response {
    text(StatusCode::BAD_REQUEST, reason.to_owned())
}

pub(super) fn plain(description: &str) -> serde_json::Value {
    serde_json::json!({
        "description": description,
        "content": {"text/plain": {"schema": {"type": "string"}}}
    })
}

pub(super) fn message_openapi() -> serde_json::Value {
    serde_json::json!({
        "post": {
            "operationId": "messageSubagents",
            "summary": "Message a running or ended subagent or your parent",
            "description": format!("Sign as {MESSAGE_OPERATION}. Text must be nonblank and at most {} bytes as a JSON string. Set steer to interrupt a subagent's model reply. Scripts finish first. A message to parent starts a turn when none is running.", Message::MAX_JSON_BYTES),
            "security": [{"brokerAssertion": []}],
            "parameters": [{
                "name": "job", "in": "path", "required": true,
                "description": "Use the subagent ID shown in jobs, its answer or its question, or parent for the agent that started you.",
                "schema": {"type": "string", "pattern": r"^(parent|s[1-9][0-9]*)$"}
            }],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": super::inline_schema::<Message>()}}
            },
            "responses": {
                "200": plain("Subagent answer, acceptance for its next step, or when the parent agent reads it"),
                "400": plain("Invalid address or message"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "403": plain("Subagent access refused or invitation ended"),
                "404": plain("No such subagent or parent agent for this person and conversation"),
                "409": plain("The subagent is finishing, its model changed or the parent agent is waiting for it"),
                "429": plain("No free subagent thread, the queue is full or the parent agent takes no messages"),
                "502": plain("Subagent or authorization check failed"),
                "504": plain("Subagent deadline"),
                "503": {"description": "The verifier clock is unavailable"}
            }
        }
    })
}

pub(super) fn openapi() -> serde_json::Value {
    serde_json::json!({
        "post": {
            "operationId": "spawnSubagent",
            "summary": "Run a child model loop under the calling turn's live broker call",
            "security": [{"brokerAssertion": []}],
            "parameters": [{
                "name": "model",
                "in": "path",
                "required": true,
                "schema": {"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]*$", "maxLength": MODEL_NAME_BYTES}
            }],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": super::inline_schema::<Task>()}}
            },
            "responses": {
                "200": plain("The child's final answer"),
                "400": plain("The request body exceeds the size limit or has an invalid task, input or effort"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "404": plain("Unknown model or spawn requested outside a turn or job"),
                "409": plain("The model is unavailable in this chat or outside the root agent's budgets"),
                "429": plain("No thread is free for the child"),
                "502": plain("The child ended without an answer"),
                "504": plain("The child reached its deadline"),
                "503": {"description": "The verifier clock is unavailable"}
            }
        }
    })
}

#[cfg(test)]
#[tokio::test]
async fn the_spawn_command_accepts_the_same_model_segments_as_the_listener() {
    use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry, CommandRunOutcome};

    dekopon_broker_host::enable_test_component_memoization();
    let provider = BrokerProviderRegistry::load(
        [dekopon_test_support::provider_fixture(
            "gateway-control-provider.wasm",
        )],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    for model in [
        "1.a_b-2",
        ".hidden",
        "a/b",
        "a%2fb",
        "a?b",
        "a#b",
        "Mixed",
        &"a".repeat(MODEL_NAME_BYTES),
        &"a".repeat(MODEL_NAME_BYTES + 1),
    ] {
        let args = ["agent", "spawn", "--model", model, "review"].map(str::to_owned);
        let proposed = match provider.run_command("dekopon", &args, true).await.unwrap() {
            CommandRunOutcome::Proposed {
                capability,
                input,
                memory,
                secret_use,
            } => {
                assert_eq!(memory, None);
                assert_eq!(
                    capability.as_str(),
                    format!("gateway-control.{SPAWN_OPERATION}")
                );
                assert_eq!(input["model"], model);
                assert!(secret_use.is_none());
                true
            }
            CommandRunOutcome::Rendered { status: 2, .. } => false,
            other @ (CommandRunOutcome::Rendered { .. } | CommandRunOutcome::Failed { .. }) => {
                panic!("unexpected command result for {model}: {other:?}")
            }
        };
        assert_eq!(proposed, named(model), "{model}");
    }
}

#[test]
fn an_effort_refusal_without_history_offers_no_pickup() {
    let line = model_refusal(
        "red",
        true,
        Err(Unavailable::Incomplete),
        ModelFailure::AtEffort {
            effort: dekopon_core::Effort::Max,
            words: "unsupported level".into(),
        },
    );
    assert!(line.starts_with("Cannot continue: the subagent's history is incomplete."));
    assert!(line.contains("red failed at effort max: HTTP 400: unsupported level"));
    assert!(!line.contains("agent message"));
}

#[test]
fn refusals_fit_in_one_provider_line() {
    let line = refusal_line("issue\r\n€ ".repeat(512));
    assert!(line.len() <= 512);
    assert_eq!(line.lines().count(), 1);
    assert!(line.ends_with('…'));
}
