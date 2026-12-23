use std::{sync::Arc, time::Duration};

use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse as _, Response},
};
use dekopon_broker_protocol::{
    TraceParent,
    gateway_control::{
        MODELS_OPERATION, Refusal, RequestBody, SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES,
        SUBAGENTS_PATH, SubagentListing, SubagentModel,
    },
};
use dekopon_core::strict_json;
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

pub(super) async fn spawn(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let assertion = match verify(
        &state,
        request.uri(),
        request.headers(),
        SPAWN_OPERATION,
        RequestBody::Sha256,
    )
    .await
    {
        Ok(assertion) => assertion,
        Err(status) => return status.into_response(),
    };
    let Some(expected_body) = assertion.body_sha256 else {
        return refuse(Refused::Assertion(Refusal::DigestMissing)).into_response();
    };
    let model = request
        .uri()
        .path()
        .strip_prefix(SUBAGENTS_PATH)
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|segment| named(segment))
        .map(str::to_owned);
    let trace_parent = request
        .headers()
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<TraceParent>().ok());
    let Ok(now) = clock() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let remaining = Duration::from_secs(assertion.expires_at).saturating_sub(now);
    let bytes = match tokio::time::timeout(
        remaining,
        axum::body::to_bytes(request.into_body(), SUBAGENT_MAX_REQUEST_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_error)) => return usage("the request body is too large"),
        Err(_elapsed) => return refuse(Refused::Assertion(Refusal::Expired)).into_response(),
    };
    match clock() {
        Ok(now) if now.as_secs() < assertion.expires_at => {}
        Ok(_) => return refuse(Refused::Assertion(Refusal::Expired)).into_response(),
        Err(status) => return status.into_response(),
    }
    if <[u8; 32]>::from(Sha256::digest(&bytes)) != expected_body {
        return refuse(Refused::DigestMismatch).into_response();
    }
    let Some(model) = model else {
        return text(
            StatusCode::NOT_FOUND,
            "unknown model; run `dekopon agent models`".to_owned(),
        );
    };
    let Some(task) = strict_json::object(&bytes)
        .ok()
        .and_then(|fields| serde_json::from_value(serde_json::Value::Object(fields)).ok())
    else {
        return usage(
            "send task and input as strings and optionally effort (see dekopon agent spawn --help)",
        );
    };
    let scope = assertion.scope;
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

fn usage(reason: &'static str) -> Response {
    text(StatusCode::BAD_REQUEST, reason.to_owned())
}

fn text(status: StatusCode, body: String) -> Response {
    (status, [(CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response()
}

pub(super) fn openapi() -> serde_json::Value {
    let plain = |description: &str| {
        serde_json::json!({
            "description": description,
            "content": {"text/plain": {"schema": {"type": "string"}}}
        })
    };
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
