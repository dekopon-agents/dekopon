use std::{sync::Arc, time::Duration};

use crate::{
    calls::{Caller, Parent},
    jobs::{Jobs, Landed, MessageRefusal, Reached, To},
    session::When,
};
use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use dekopon_broker_protocol::{
    TraceParent,
    gateway_control::{
        MESSAGE_OPERATION, MESSAGE_PATH, MODELS_OPERATION, Refusal, RequestBody, SPAWN_OPERATION,
        SUBAGENT_MAX_REQUEST_BYTES, SUBAGENTS_PATH, Scope, SubagentListing, SubagentModel,
    },
};
use dekopon_core::strict_json;
use dekopon_process::{JobId, SubagentId};
use sha2::{Digest as _, Sha256};
use tracing::Instrument as _;

use crate::children::{ChildRefusal, MODEL_NAME_BYTES, Task, named};

use super::{Control, Refused, clock, refuse, verify, verify_get};

const REFUSAL_BYTES: usize = 512;

pub(super) async fn models(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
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
    let mut you = None;
    let models = state
        .children
        .available(&parent)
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
    #[serde(default)]
    steer: When,
}

impl Message {
    const MAX_JSON_BYTES: usize = 8 * 1024;
}

enum Target {
    Parent,
    Subagents(To),
}

impl Target {
    fn parse(address: &str) -> Option<Self> {
        let number = |text: &str| -> Option<u64> {
            let plain = text.bytes().all(|b| b.is_ascii_digit()) && !text.starts_with('0');
            plain.then(|| text.parse().ok())?
        };
        if address == "0" {
            return Some(Self::Parent);
        }
        Some(Self::Subagents(match address.split_once('.') {
            None => To::All(JobId::new(number(address)?)),
            Some((job, one)) => To::One(SubagentId::new(JobId::new(number(job)?), number(one)?)),
        }))
    }
}

fn trace_parent(headers: &axum::http::HeaderMap) -> Option<TraceParent> {
    headers.get("traceparent")?.to_str().ok()?.parse().ok()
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
    let Some(target) = target else {
        return usage(
            "use a job number from jobs, the number a subagent's question shows, or 0 for the agent that started you",
        );
    };
    let message = match decode::<Message>(&bytes) {
        Ok(message) => message,
        Err(error) => {
            tracing::debug!(%error, "gateway.message.invalid");
            return usage(r#"send {"text": string} with an optional boolean "steer""#);
        }
    };
    if serde_json::json!(&message.text).to_string().len() > Message::MAX_JSON_BYTES {
        return usage("the message is over 8192 bytes as JSON; shorten it");
    }
    let jobs = &state.children.jobs;
    let caller = state
        .calls
        .parent(&scope)
        .map(|call| (call.origin.caller, call.tree.calls().clone()));
    let sent = match (target, caller) {
        (Target::Parent, caller) => {
            let caller = caller.map(|(caller, _)| caller);
            return match ask(jobs, &scope, caller, message, asked_in).await {
                Ok(landed) => text(StatusCode::OK, landed.report().to_owned()),
                Err(reason) => refused(&reason),
            };
        }
        (Target::Subagents(_), Some((Caller::Subagent(Parent::Free(id)), calls))) => {
            Err(jobs.only_the_parent(id.job(), &calls))
        }
        (Target::Subagents(_), Some((Caller::Subagent(Parent::Blocked(_)), _))) => {
            Err(MessageRefusal::NoJobs)
        }
        (Target::Subagents(to), Some((Caller::Turn | Caller::Job(_), _)) | None) => jobs
            .message(&scope, to, &message.text, message.steer)
            .map(|reached| (to, reached)),
    };
    match sent {
        Ok((To::One(id), _)) => text(
            StatusCode::OK,
            format!("subagent {id} accepted the message"),
        ),
        Ok((To::All(job), Reached { accepted, full })) => {
            let report = if full > 0 {
                format!(
                    "job {job}: {accepted} of {} running subagents accepted the message; {full} had no room",
                    accepted + full
                )
            } else if accepted == 1 {
                format!("job {job}: 1 subagent accepted the message")
            } else {
                format!("job {job}: {accepted} subagents accepted the message")
            };
            text(StatusCode::OK, report)
        }
        Err(reason) => refused(&reason),
    }
}

async fn ask(
    jobs: &Jobs,
    scope: &Scope,
    caller: Option<Caller>,
    message: Message,
    asked_in: Option<TraceParent>,
) -> Result<Landed, MessageRefusal> {
    let sent = match (caller, message.steer) {
        (Some(Caller::Subagent(Parent::Blocked(_))), When::NextStep | When::Interrupt) => {
            Err(MessageRefusal::ParentWaiting)
        }
        (Some(Caller::Subagent(Parent::Free(_))), When::Interrupt) => {
            Err(MessageRefusal::SteeredParent)
        }
        (Some(Caller::Subagent(Parent::Free(id))), When::NextStep) => {
            jobs.ask(id, message.text, asked_in)
        }
        (Some(Caller::Turn | Caller::Job(_)) | None, When::NextStep | When::Interrupt) => {
            Err(MessageRefusal::NoParent)
        }
    };
    let landed = match sent {
        // The gateway drops the reply when no turn takes the question.
        Ok(answer) => dekopon_concurrency::wait("jobs.question", answer)
            .await
            .map_err(|_untaken| MessageRefusal::ParentBusy),
        Err(reason) => Err(reason),
    };
    tracing::info!(name: "job.question", target: "job", {
        job.id = caller.and_then(Caller::job).map(tracing::field::display),
        job.question.delivery = landed.as_ref().map_or("refused", |landed| landed.delivery()),
        job.question.refusal = landed.as_ref().err().map(tracing::field::display),
        agent = %scope.agent,
        conversation.id = %scope.conversation.key(),
        subject = %scope.subject.canonical(),
    }, "job.question");
    landed
}

fn refused(reason: &MessageRefusal) -> Response {
    let status = match reason {
        MessageRefusal::NotYours(..) | MessageRefusal::NoSubagent(_) | MessageRefusal::NoParent => {
            StatusCode::NOT_FOUND
        }
        MessageRefusal::NoJobs | MessageRefusal::ParentOnly | MessageRefusal::InvitationEnded => {
            StatusCode::FORBIDDEN
        }
        MessageRefusal::JobEnded(_)
        | MessageRefusal::NotStarted(_)
        | MessageRefusal::SubagentEnded(_)
        | MessageRefusal::ParentWaiting => StatusCode::CONFLICT,
        MessageRefusal::Full(_) | MessageRefusal::ParentBusy => StatusCode::TOO_MANY_REQUESTS,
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
            "unknown model; run `dekopon agent models`".to_owned(),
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
    let span = tracing::info_span!(
        "gateway.subagent",
        subagent.model = %model,
        subagent.parent_invocation = %scope.invocation,
        subagent.outcome = tracing::field::Empty,
    );
    if let Some(trace_parent) = trace_parent
        && let Err(error) = dekopon_telemetry::parent_remote(
            &span,
            dekopon_telemetry::TraceContextParts {
                trace_id: trace_parent.trace_id(),
                span_id: trace_parent.parent_id(),
                flags: trace_parent.flags(),
            },
        )
    {
        tracing::debug!(
            event = "gateway_subagent_trace_parent_ignored",
            error = %error,
            "gateway.subagent.trace.parent.ignored"
        );
    }
    let outcome = state
        .children
        .run(Arc::clone(&parent), &model, task)
        .instrument(span.clone())
        .await;
    span.record("subagent.outcome", outcome_name(&outcome));
    let choices = |reason| {
        with_choices(
            reason,
            state.children.available(&parent).map(|model| model.name()),
        )
    };
    let (status, line) = match outcome {
        Ok(answer) => return text(StatusCode::OK, answer),
        Err(ChildRefusal::UnknownModel) => (
            StatusCode::NOT_FOUND,
            choices(format!("unknown model {model}")),
        ),
        Err(ChildRefusal::UnbudgetedModel) => (
            StatusCode::CONFLICT,
            choices(format!("unbudgeted model {model}")),
        ),
        Err(ChildRefusal::Busy) => (StatusCode::TOO_MANY_REQUESTS, "busy".to_owned()),
        Err(ChildRefusal::OverBudget(refusal)) => (StatusCode::BAD_GATEWAY, refusal.to_string()),
        Err(ChildRefusal::FailedAtEffort { effort, words }) => {
            const ADVICE: &str = "; if that is about the level, try another or leave out --effort";
            const ROOM: usize = REFUSAL_BYTES - ADVICE.len();
            let mut line = format!("{model} failed at effort {}: HTTP 400:", effort.label());
            for word in words.split_whitespace() {
                line.push(' ');
                line.push_str(word);
                if line.len() > ROOM {
                    line.truncate(line.floor_char_boundary(ROOM - '…'.len_utf8()));
                    line.push('…');
                    break;
                }
            }
            line.push_str(ADVICE);
            (StatusCode::BAD_GATEWAY, line)
        }
        Err(ChildRefusal::Failed(reason)) => (StatusCode::BAD_GATEWAY, reason),
        Err(ChildRefusal::Cancelled) => (StatusCode::BAD_GATEWAY, "cancelled".to_owned()),
        Err(ChildRefusal::Deadline(after)) => (
            StatusCode::GATEWAY_TIMEOUT,
            format!("deadline after {} s", after.as_secs()),
        ),
    };
    text(status, refusal_line(line))
}

fn with_choices<'a>(mut line: String, names: impl Iterator<Item = &'a str>) -> String {
    let mut names = names.peekable();
    if names.peek().is_none() {
        line.push_str("; no models available, so do the work yourself");
        return line;
    }
    line.push_str("; you can use ");
    let mut separator = "";
    while let Some(name) = names.next() {
        if line.len() + separator.len() + name.len() > REFUSAL_BYTES {
            let mut omitted = 1 + names.count();
            loop {
                let suffix = format!(" and {omitted} more in `dekopon agent models`");
                if line.len() + suffix.len() <= REFUSAL_BYTES {
                    line.push_str(&suffix);
                    return line;
                }
                let Some(last) = line.rfind(", ") else {
                    return line;
                };
                line.truncate(last);
                omitted += 1;
            }
        }
        line.push_str(separator);
        line.push_str(name);
        separator = ", ";
    }
    line
}

fn refusal_line(mut line: String) -> String {
    if line.len() > REFUSAL_BYTES {
        line.truncate(line.floor_char_boundary(REFUSAL_BYTES - '…'.len_utf8()));
        line.push('…');
    }
    line.replace(crate::config::LINE_BREAKS, " ")
}

const fn outcome_name(outcome: &Result<String, ChildRefusal>) -> &'static str {
    match outcome {
        Ok(_) => "answer",
        Err(ChildRefusal::UnknownModel) => "unknown-model",
        Err(ChildRefusal::UnbudgetedModel) => "unbudgeted-model",
        Err(ChildRefusal::Busy) => "busy",
        Err(ChildRefusal::OverBudget(_)) => "over-budget",
        Err(ChildRefusal::Deadline(_)) => "deadline",
        Err(ChildRefusal::Cancelled) => "cancelled",
        Err(ChildRefusal::FailedAtEffort { .. } | ChildRefusal::Failed(_)) => "failed",
    }
}

pub(super) fn usage(reason: &'static str) -> Response {
    text(StatusCode::BAD_REQUEST, reason.to_owned())
}

pub(super) fn text(status: StatusCode, body: String) -> Response {
    (status, [(CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response()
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
            "summary": "Message every running subagent of your job, one of them, or the agent that started you as job 0",
            "description": format!("Sign as {MESSAGE_OPERATION}. Text must be nonblank and at most {} bytes as a JSON string. Set steer to interrupt a subagent's model reply. Scripts finish first. A message to 0 starts a turn when none is running.", Message::MAX_JSON_BYTES),
            "security": [{"brokerAssertion": []}],
            "parameters": [{
                "name": "job", "in": "path", "required": true,
                "description": "3 is every running subagent of job 3, 3.482913 is one of them",
                "schema": {"type": "string", "pattern": r"^(0|[1-9][0-9]*(\.[1-9][0-9]*)?)$"}
            }],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": super::inline_schema::<Message>()}}
            },
            "responses": {
                "200": plain("Count accepted and any partial refusal, or when the parent agent reads it"),
                "400": plain("Invalid address or message"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "403": plain("Subagents cannot message jobs, or the invitation has ended"),
                "404": plain("No such job for this person and conversation, no such subagent, or no parent agent"),
                "409": plain("The job or its subagent is not running, or the parent agent is waiting for it"),
                "429": plain("All running subagents have full queues, or the parent agent takes no messages"),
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
                "409": plain("The model is outside the root agent's budgets"),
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
                secret_use,
            } => {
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
fn refusals_keep_whole_choices_and_the_next_step_in_one_provider_line() {
    let models: Vec<_> = (0..40).map(|i| format!("{i:064}")).collect();
    for reason in [
        format!("unknown model {}", "x".repeat(64)),
        format!("unbudgeted model {}", "x".repeat(64)),
    ] {
        let line = with_choices(reason, models.iter().map(String::as_str));
        assert!(line.len() <= 512);
        assert_eq!(line.lines().count(), 1);
        let (visible, suffix) = line.split_once(" and ").unwrap();
        let names = visible
            .split_once("; you can use ")
            .unwrap()
            .1
            .split(", ")
            .collect::<Vec<_>>();
        assert_eq!(names, models[..names.len()]);
        assert_eq!(
            suffix,
            format!("{} more in `dekopon agent models`", 40 - names.len())
        );
    }
    let line = refusal_line("issue\r\n€ ".repeat(512));
    assert!(line.len() <= 512);
    assert_eq!(line.lines().count(), 1);
    assert!(line.ends_with('…'));
    assert_eq!(
        with_choices("unknown".into(), std::iter::empty()),
        "unknown; no models available, so do the work yourself"
    );
}
