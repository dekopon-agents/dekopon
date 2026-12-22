use std::{sync::Arc, time::Duration};

use axum::{
    body::{Body, HttpBody as _},
    extract::State,
    http::{Method, Request, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse as _, Response},
};
use dekopon_broker_protocol::{
    TraceParent,
    gateway_control::{
        MODELS_OPERATION, Refusal, RequestBody, SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES,
        SUBAGENTS_PATH, Standing,
    },
};
use dekopon_core::strict_json;
use sha2::{Digest as _, Sha256};
use tracing::Instrument as _;

use crate::children::{ChildRefusal, MODEL_NAME_BYTES, Task, named};

use super::{Control, Refused, clock, refuse, verify};

const REFUSAL_BYTES: usize = 512;

pub(super) async fn models(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    if request.method() != Method::GET || !request.body().is_end_stream() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let scope = match verify(
        &state,
        request.uri(),
        request.headers(),
        MODELS_OPERATION,
        RequestBody::Empty,
    )
    .await
    {
        Ok(assertion) => assertion.scope,
        Err(status) => return status.into_response(),
    };
    let Some(parent) = state.calls.parent(&scope) else {
        return text(
            StatusCode::NOT_FOUND,
            "list models from a turn or a job".to_owned(),
        );
    };
    axum::Json(state.children.listing(&parent)).into_response()
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Spawn {
    task: String,
    input: String,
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
            "invalid model name; run `dekopon agent models`".to_owned(),
        );
    };
    let Some(Spawn { task, input }) = strict_json::object(&bytes)
        .ok()
        .and_then(|fields| serde_json::from_value(serde_json::Value::Object(fields)).ok())
    else {
        return usage("the body must be {\"task\": string, \"input\": string}");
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
        .run(Arc::clone(&parent), &model, Task { task, input })
        .instrument(span.clone())
        .await;
    span.record("subagent.outcome", outcome_name(&outcome));
    let choices = |reason| {
        let usable = state
            .children
            .registered(&parent)
            .filter_map(|row| match row.standing {
                Standing::Usable => Some(row.name),
                Standing::OutsideBudget => None,
            });
        with_choices(reason, usable)
    };
    let (status, line) = match outcome {
        Ok(answer) => return text(StatusCode::OK, answer),
        Err(ChildRefusal::UnknownModel) => (
            StatusCode::NOT_FOUND,
            choices(format!("no model is named {model}")),
        ),
        Err(ChildRefusal::UnbudgetedModel) => (
            StatusCode::CONFLICT,
            choices(format!("{model} is outside your token budget")),
        ),
        Err(ChildRefusal::Busy) => (
            StatusCode::TOO_MANY_REQUESTS,
            "no room for another subagent now; try again when one finishes".to_owned(),
        ),
        Err(ChildRefusal::OverBudget(refusal)) => (
            StatusCode::BAD_GATEWAY,
            format!("{refusal} Subagents share this budget, so another model won't help."),
        ),
        Err(ChildRefusal::Failed(reason)) => (StatusCode::BAD_GATEWAY, failure(&model, &reason)),
        Err(ChildRefusal::Cancelled) => (StatusCode::BAD_GATEWAY, "cancelled".to_owned()),
        Err(ChildRefusal::Deadline(after)) => (
            StatusCode::GATEWAY_TIMEOUT,
            format!(
                "deadline after {} s; try a smaller task in a fresh script",
                after.as_secs()
            ),
        ),
    };
    text(status, line)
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

fn failure(model: &str, reason: &str) -> String {
    const HINT: &str = "; try again, or use another model";
    let mut line = format!("{model} failed:");
    let limit = REFUSAL_BYTES - HINT.len();
    for word in reason.split_whitespace() {
        line.push(' ');
        if line.len() + word.len() > limit {
            line.push_str(&word[..word.floor_char_boundary(limit.saturating_sub(line.len()))]);
            line.truncate(line.floor_char_boundary(limit - '…'.len_utf8()));
            line.push('…');
            break;
        }
        line.push_str(word);
    }
    line.push_str(HINT);
    line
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
        Err(ChildRefusal::Failed(_)) => "failed",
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
                "content": {"application/json": {"schema": super::inline_schema::<Spawn>()}}
            },
            "responses": {
                "200": plain("The child's final answer"),
                "400": plain("The request body is too large or not a task and input"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "404": plain("unknown model, or no parent call for the assertion's invocation"),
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
        format!("no model is named {}", "x".repeat(64)),
        format!("{} is outside your token budget", "x".repeat(64)),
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
    let line = failure(&"x".repeat(64), &"issue\r\n€ ".repeat(512));
    assert!(line.len() <= 512);
    assert_eq!(line.lines().count(), 1);
    assert!(line.ends_with("…; try again, or use another model"));
    assert_eq!(
        with_choices("unknown".into(), std::iter::empty()),
        "unknown; no models available, so do the work yourself"
    );
}
