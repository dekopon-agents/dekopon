use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::{Body, HttpBody as _},
    extract::State,
    http::{Method, Request, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse as _, Response},
};
use dekopon_broker_protocol::{
    ChatTransportKind, ConversationKind,
    gateway_control::{
        MAX_SETTINGS_BODY_BYTES, Refusal, RequestBody, SETTINGS_PATCH_OPERATION,
        SETTINGS_READ_OPERATION, Scope,
    },
};
use dekopon_concurrency::offload;
use dekopon_core::{PrincipalId, strict_json};
use sha2::{Digest as _, Sha256};

use crate::{
    settings::{Defaults, Patch, PatchError},
    store::{DurableStore, SettingsWriteError, StoreFailed},
};

use super::{Control, Refused, clock, refuse, verify};

struct Target {
    store: Arc<DurableStore>,
    principal: PrincipalId,
    agent: dekopon_core::AgentId,
    defaults: Defaults,
}

fn target(state: &Control, scope: Scope) -> Result<Target, StatusCode> {
    if scope.transport_kind != ChatTransportKind::Slack
        || scope.conversation.kind != ConversationKind::DirectMessage
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let generation = state.generation.load();
    let (_, route) = generation
        .routes
        .find(
            scope.transport.as_str(),
            &scope.conversation,
            &scope.subject,
        )
        .filter(|(_, route)| route.agent == scope.agent)
        .ok_or(StatusCode::NOT_FOUND)?;
    let store = state
        .durable
        .clone()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let allowed_thread_models: Vec<_> = if scope.conversation.thread.is_some() {
        route.thread_models.keys().cloned().collect()
    } else {
        Vec::new()
    };
    Ok(Target {
        store,
        principal: scope.principal,
        agent: scope.agent,
        defaults: Defaults {
            thread_model: (!allowed_thread_models.is_empty())
                .then(|| route.model.name().to_owned()),
            allowed_thread_models,
            progress_detail: route.progress_detail,
            has_authored_prompt: route
                .instructions
                .as_ref()
                .is_some_and(|text| !text.is_empty()),
            private_prompt_overrides: route.private_prompt_overrides,
        },
    })
}

pub(super) async fn read(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    if request.method() != Method::GET || !request.body().is_end_stream() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let result = verify(
        &state,
        request.uri(),
        request.headers(),
        SETTINGS_READ_OPERATION,
        RequestBody::Empty,
    )
    .await
    .and_then(|assertion| target(&state, assertion.scope));
    let target = match result {
        Ok(target) => target,
        Err(status) => return status.into_response(),
    };
    match offload(move || target.store.settings(&target.principal, &target.agent)).await {
        Ok(Ok(overrides)) => Json(overrides.view(target.defaults)).into_response(),
        Ok(Err(StoreFailed)) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Err(error) => {
            dekopon_core::warn_event!(
                event: "control_settings_read_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

pub(super) async fn patch(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let assertion = match verify(
        &state,
        request.uri(),
        request.headers(),
        SETTINGS_PATCH_OPERATION,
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
    let target = match target(&state, assertion.scope) {
        Ok(target) => target,
        Err(status) => return status.into_response(),
    };
    let mut media = request.headers().get_all(CONTENT_TYPE).iter();
    if !media
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(strict_json::is_json)
        || media.next().is_some()
    {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    let Ok(now) = clock() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let remaining = Duration::from_secs(assertion.expires_at).saturating_sub(now);
    let bytes = match tokio::time::timeout(
        remaining,
        axum::body::to_bytes(request.into_body(), MAX_SETTINGS_BODY_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_error)) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(_elapsed) => {
            return refuse(Refused::Assertion(Refusal::Expired)).into_response();
        }
    };
    match clock() {
        Ok(now) if now.as_secs() < assertion.expires_at => {}
        Ok(_) => return refuse(Refused::Assertion(Refusal::Expired)).into_response(),
        Err(status) => return status.into_response(),
    }
    if <[u8; 32]>::from(Sha256::digest(&bytes)) != expected_body {
        return refuse(Refused::DigestMismatch).into_response();
    }
    let Ok(fields) = strict_json::object(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(patch) = serde_json::from_value::<Patch>(serde_json::Value::Object(fields)) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if (!target.defaults.private_prompt_overrides && patch.touches_prompt())
        || !patch.thread_model_allowed(&target.defaults.allowed_thread_models)
    {
        return StatusCode::CONFLICT.into_response();
    }
    match offload(move || {
        target
            .store
            .patch_settings(&target.principal, &target.agent, patch)
    })
    .await
    {
        Ok(Ok(overrides)) => Json(overrides.view(target.defaults)).into_response(),
        Ok(Err(SettingsWriteError::Patch(PatchError::SetAndReset(_)))) => {
            StatusCode::BAD_REQUEST.into_response()
        }
        Ok(Err(SettingsWriteError::Store | SettingsWriteError::Patch(PatchError::Encode(_)))) => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(error) => {
            dekopon_core::warn_event!(
                event: "control_settings_patch_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod mounted;
