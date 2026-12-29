use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::{Body, Bytes, HttpBody as _},
    extract::{
        DefaultBodyLimit, FromRequest as _, State,
        rejection::{BytesRejection, FailedToBufferBody},
    },
    http::{Method, Request, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use dekopon_agent::meta::ReactionsView;
use dekopon_broker_protocol::{
    ChatTransportKind, Conversation, ConversationKind,
    gateway_control::{
        MAX_SETTINGS_BODY_BYTES, Refusal, RequestBody, SETTINGS_PATCH_OPERATION,
        SETTINGS_READ_OPERATION, Scope,
    },
};
use dekopon_concurrency::offload;
use dekopon_core::strict_json;
use sha2::{Digest as _, Sha256};

use crate::{
    progress::{ProgressDetail, TemplateView, takes_template},
    routes::BoundRoute,
    settings::{
        Defaults, Overrides, Owner, Patch, PatchError, Reply, RoomProgress, TemplateChange,
    },
    store::{DurableStore, SettingsWriteError, StoreFailed},
};

use super::{Control, Refused, clock, refuse, text, verify};

struct Target {
    conversation: String,
    reactions: Option<ReactionsView>,
    progress: crate::config::ProgressSurface,
    saved: Saved,
}

enum Saved {
    Owned(Owned),
    NoStore,
    OutsideSlack,
}

struct Owned {
    store: Arc<DurableStore>,
    owner: Owner,
    agent: dekopon_core::AgentId,
    terms: Terms,
}

enum Terms {
    Person(Defaults),
    Room {
        default: ProgressDetail,
        applies_to: &'static str,
    },
}

impl Terms {
    fn reply(self, overrides: Overrides) -> Reply {
        match self {
            Self::Person(defaults) => Reply {
                saved: Some(overrides.view(defaults)),
                ..Reply::default()
            },
            Self::Room {
                default,
                applies_to,
            } => Reply {
                progress_detail: Some(RoomProgress::new(
                    overrides.progress_detail(),
                    default,
                    applies_to,
                )),
                ..Reply::default()
            },
        }
    }
}

fn target(state: &Control, scope: Scope) -> Result<Target, Response> {
    if !takes_template(scope.transport_kind) {
        return Err(text(
            StatusCode::FORBIDDEN,
            "settings work in Slack and Discord conversations".to_owned(),
        ));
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
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    let conversation = route.session_key(&scope.conversation);
    let reactions = route.reactions(
        scope.transport_kind,
        &scope.conversation,
        state.generation.follow_table(),
    );
    let progress = route
        .indicators
        .get(&scope.conversation.kind)
        .map_or(crate::config::ProgressSurface::Off, |liveness| {
            liveness.settings.progress
        });
    let unsaved = |saved| Target {
        conversation: conversation.clone(),
        reactions,
        progress,
        saved,
    };
    if scope.transport_kind != ChatTransportKind::Slack {
        return Ok(unsaved(Saved::OutsideSlack));
    }
    let (Some(store), Some(owner)) = (
        state.stores.durable.clone(),
        Owner::of(
            scope.transport.as_str(),
            &scope.conversation,
            Some(&scope.principal),
        ),
    ) else {
        return Ok(unsaved(Saved::NoStore));
    };
    let terms = match scope.conversation.kind {
        ConversationKind::DirectMessage => Terms::Person(defaults(route, &scope.conversation)),
        ConversationKind::GroupDirectMessage => Terms::Room {
            default: route.progress_detail,
            applies_to: "for everyone in this group",
        },
        ConversationKind::Channel | ConversationKind::Thread => Terms::Room {
            default: route.progress_detail,
            applies_to: "for everyone in this channel",
        },
    };
    Ok(Target {
        conversation,
        reactions,
        progress,
        saved: Saved::Owned(Owned {
            store,
            owner,
            agent: scope.agent,
            terms,
        }),
    })
}

fn defaults(route: &BoundRoute, conversation: &Conversation) -> Defaults {
    let allowed_thread_models: Vec<_> = if conversation.thread.is_some() {
        route.thread_models.keys().cloned().collect()
    } else {
        Vec::new()
    };
    Defaults {
        thread_model: (!allowed_thread_models.is_empty()).then(|| route.model.name().to_owned()),
        allowed_thread_models,
        progress_detail: route.progress_detail,
        has_authored_prompt: route
            .instructions
            .as_ref()
            .is_some_and(|text| !text.is_empty()),
        private_prompt_overrides: route.private_prompt_overrides,
    }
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
    .map_err(IntoResponse::into_response)
    .and_then(|assertion| target(&state, assertion.scope));
    let target = match result {
        Ok(target) => target,
        Err(refusal) => return refusal,
    };
    let template = TemplateView::new(state.stores.templates.get(&target.conversation)).explained();
    let reply = match target.saved {
        Saved::Owned(Owned {
            store,
            owner,
            agent,
            terms,
        }) => match offload(move || store.settings(owner, &agent)).await {
            Ok(Ok(overrides)) => terms.reply(overrides),
            Ok(Err(StoreFailed)) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "control_settings_read_task_failed",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        },
        Saved::NoStore | Saved::OutsideSlack => Reply::default(),
    };
    Json(Reply {
        footer_template: Some(template),
        reactions_on_my_answers_here: target.reactions,
        ..reply
    })
    .into_response()
}

fn invalid(error: &dyn std::error::Error) -> Response {
    let reason = dekopon_core::error_chain(error).to_string();
    let line = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    text(StatusCode::BAD_REQUEST, line)
}

pub(super) async fn patch(
    State(state): State<Arc<Control>>,
    mut request: Request<Body>,
) -> Response {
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
        Err(refusal) => return refusal,
    };
    let mut media = request.headers().get_all(CONTENT_TYPE).iter();
    if !media
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(strict_json::is_json)
        || media.next().is_some()
    {
        return text(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "the patch must be application/json".to_owned(),
        );
    }
    let Ok(now) = clock() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let remaining = Duration::from_secs(assertion.expires_at).saturating_sub(now);
    DefaultBodyLimit::max(MAX_SETTINGS_BODY_BYTES).apply(&mut request);
    let bytes = match tokio::time::timeout(remaining, Bytes::from_request(request, &())).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(BytesRejection::FailedToBufferBody(FailedToBufferBody::LengthLimitError(_)))) => {
            return text(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("the patch is over {MAX_SETTINGS_BODY_BYTES} bytes"),
            );
        }
        Ok(Err(error)) => {
            dekopon_core::warn_event!(
                event: "control_settings_body_failed",
                class: "body-read",
                error: &error
            );
            return text(
                StatusCode::BAD_REQUEST,
                "the patch could not be read; send it again".to_owned(),
            );
        }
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
    let patch = match strict_json::object(&bytes) {
        Ok(fields) => serde_json::from_value::<Patch>(serde_json::Value::Object(fields)),
        Err(error) => return invalid(&error),
    };
    let mut patch = match patch {
        Ok(patch) => patch,
        Err(error) => return invalid(&error),
    };
    let preview = patch.preview;
    let note = patch.note(target.progress);
    let change = match patch.take_template() {
        Ok(change) => change,
        Err(error) => return invalid(&error),
    };
    let reply = if change.is_some() && !patch.touches_saved() {
        Reply::default()
    } else {
        match save(target.saved, patch).await {
            Ok(reply) => reply,
            Err(refusal) => return refusal,
        }
    };
    let footer_template = change.map(|change| match change {
        TemplateChange::Set(template) => {
            if !preview {
                state
                    .stores
                    .templates
                    .set(target.conversation, template.clone());
            }
            TemplateView::new(Some(template))
        }
        TemplateChange::Clear => {
            if !preview {
                state.stores.templates.clear(&target.conversation);
            }
            TemplateView::new(None)
        }
    });
    Json(Reply {
        note,
        footer_template,
        ..reply
    })
    .into_response()
}

async fn save(saved: Saved, patch: Patch) -> Result<Reply, Response> {
    let Owned {
        store,
        owner,
        agent,
        terms,
    } = match saved {
        Saved::Owned(owned) => owned,
        Saved::NoStore => {
            return Err(text(
                StatusCode::CONFLICT,
                "this gateway saves no settings, so nothing changed".to_owned(),
            ));
        }
        Saved::OutsideSlack => {
            return Err(text(
                StatusCode::FORBIDDEN,
                "outside Slack you can only set or reset footerTemplate".to_owned(),
            ));
        }
    };
    match &terms {
        Terms::Person(defaults) => {
            if !defaults.private_prompt_overrides && patch.touches_prompt() {
                return Err(text(
                    StatusCode::CONFLICT,
                    "the operator has not enabled promptInstructions here".to_owned(),
                ));
            }
            if !patch.thread_model_allowed(&defaults.allowed_thread_models) {
                return Err(text(
                    StatusCode::CONFLICT,
                    "threadModel must be one of defaults.allowedThreadModels".to_owned(),
                ));
            }
        }
        Terms::Room { .. } => {
            let personal = patch.personal();
            if !personal.is_empty() {
                return Err(text(
                    StatusCode::FORBIDDEN,
                    format!(
                        "personal, so set only in a Slack direct message with the agent: {}. Nothing was saved. Here you can set or reset progressDetail and footerTemplate",
                        personal.join(", ")
                    ),
                ));
            }
        }
    }
    let failed = || {
        text(
            StatusCode::BAD_GATEWAY,
            "the settings could not be saved; look with `dekopon settings show`".to_owned(),
        )
    };
    match offload(move || store.patch_settings(owner, &agent, patch)).await {
        Ok(Ok(overrides)) => Ok(terms.reply(overrides)),
        Ok(Err(SettingsWriteError::Patch(error @ PatchError::SetAndReset(_)))) => {
            Err(invalid(&error))
        }
        Ok(Err(SettingsWriteError::Store)) => Err(failed()),
        Ok(Err(SettingsWriteError::Patch(PatchError::Encode(error)))) => {
            dekopon_core::warn_event!(event: "control_settings_encode_failed", class: "encode", error: &error);
            Err(failed())
        }
        Err(error) => {
            dekopon_core::warn_event!(
                event: "control_settings_patch_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            Err(failed())
        }
    }
}

#[cfg(test)]
mod footer_template;

#[cfg(test)]
mod progress_detail;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod mounted;

#[cfg(test)]
mod reactions;
