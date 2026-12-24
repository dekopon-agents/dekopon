use std::sync::Arc;

use axum::{
    Json,
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse as _, Response},
};
use dekopon_agent::arrival::MailId;
use dekopon_broker_protocol::gateway_control::{
    MAIL_LIST_OPERATION, MAIL_READ_OPERATION, MAIL_READ_PATH, MAIL_SEND_ACROSS_OPERATION,
    MAIL_SEND_ACROSS_PATH, MAIL_SEND_OPERATION, MAIL_SEND_PATH, Scope,
};
use dekopon_concurrency::offload;
use serde_json::json;

use crate::store::{Delivery, Listed, MailAddress, MailText, Message, StoreFailed};

use super::{
    Control, inline_schema,
    subagents::{decode, plain, signed_body, text, usage},
    verify_get,
};

pub(super) mod who;

const REQUEST_BYTES: usize = 16 * 1024;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct NewMail {
    text: String,
}

impl From<Scope> for MailAddress {
    fn from(scope: Scope) -> Self {
        Self {
            agent: scope.agent,
            principal: scope.principal,
        }
    }
}

// Read from the raw path: a percent-encoded name then fails the identifier grammar, so the name
// stored is the one a policy compared.
fn named<'a>(request: &'a Request<Body>, prefix: &str) -> Option<&'a str> {
    request.uri().path().strip_prefix(prefix)?.strip_prefix('/')
}

async fn stored<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, StoreFailed> + Send + 'static,
) -> Result<T, Response> {
    match offload(work).await {
        Ok(Ok(value)) => return Ok(value),
        Ok(Err(StoreFailed)) => {}
        Err(error) => {
            dekopon_core::warn_event!(
                event: "control_mail_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
        }
    }
    Err(text(
        StatusCode::SERVICE_UNAVAILABLE,
        "the mailbox could not be used; try again later".to_owned(),
    ))
}

pub(super) async fn list(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let reader = match verify_get(&state, request, MAIL_LIST_OPERATION).await {
        Ok(assertion) => MailAddress::from(assertion.scope),
        Err(status) => return status.into_response(),
    };
    match stored(move || state.mail.store.list(&reader)).await {
        Ok(unread) => Json(unread).into_response(),
        Err(response) => response,
    }
}

pub(super) async fn read(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let id = named(&request, MAIL_READ_PATH)
        .filter(|id| !id.starts_with('0') && id.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|id| id.parse().ok())
        .map(MailId::new);
    let reader = match signed_body(&state, request, MAIL_READ_OPERATION, REQUEST_BYTES).await {
        Ok((scope, _)) => MailAddress::from(scope),
        Err(response) => return response,
    };
    let message = match id {
        Some(id) => stored(move || state.mail.store.read(&reader, id)).await,
        None => Ok(None),
    };
    match message {
        Ok(Some(message)) => Json(message).into_response(),
        Ok(None) => text(
            StatusCode::NOT_FOUND,
            "there is no mail by that number in this mailbox; list the unread mail for its numbers"
                .to_owned(),
        ),
        Err(response) => response,
    }
}

pub(super) async fn send(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let agent = named(&request, MAIL_SEND_PATH).and_then(|name| name.parse().ok());
    let (from, bytes) = match signed_body(&state, request, MAIL_SEND_OPERATION, REQUEST_BYTES).await
    {
        Ok((scope, bytes)) => (MailAddress::from(scope), bytes),
        Err(response) => return response,
    };
    let Some(agent) = agent else {
        return text(
            StatusCode::NOT_FOUND,
            format!(
                "name one of this person's agents; {MAIL_SEND_ACROSS_PATH}/agent@person reaches another person's"
            ),
        );
    };
    let to = MailAddress {
        agent,
        principal: from.principal.clone(),
    };
    deliver(state, from, to, &bytes).await
}

pub(super) async fn send_across(
    State(state): State<Arc<Control>>,
    request: Request<Body>,
) -> Response {
    let to = named(&request, MAIL_SEND_ACROSS_PATH)
        .and_then(|name| name.split_once('@'))
        .and_then(|(agent, person)| {
            Some(MailAddress {
                agent: agent.parse().ok()?,
                principal: person.parse().ok()?,
            })
        });
    let (from, bytes) =
        match signed_body(&state, request, MAIL_SEND_ACROSS_OPERATION, REQUEST_BYTES).await {
            Ok((scope, bytes)) => (MailAddress::from(scope), bytes),
            Err(response) => return response,
        };
    let Some(to) = to else {
        return text(
            StatusCode::NOT_FOUND,
            format!(
                "name an agent and its person, as agent@person; {MAIL_SEND_PATH}/agent reaches this person's own"
            ),
        );
    };
    deliver(state, from, to, &bytes).await
}

async fn deliver(
    state: Arc<Control>,
    from: MailAddress,
    to: MailAddress,
    bytes: &[u8],
) -> Response {
    let body = match decode::<NewMail>(bytes) {
        Ok(NewMail { text }) => MailText::try_from(text),
        Err(error) => {
            tracing::debug!(%error, "gateway.mail.invalid");
            return usage(r#"send {"text": string}"#);
        }
    };
    let body = match body {
        Ok(body) => body,
        Err(invalid) => return text(StatusCode::BAD_REQUEST, invalid.to_string()),
    };
    let name = to.as_seen_by(&from.principal);
    let sender = from.to_string();
    let recipient = to.to_string();
    let configured = state
        .generation
        .load()
        .routes
        .description(&to.agent)
        .is_some();
    let delivery = if configured {
        // Storing and announcing share one closure, so a caller that hangs up can't separate them.
        match stored(move || state.mail.send(&from, &to, &body)).await {
            Ok(delivery) => delivery,
            Err(response) => return response,
        }
    } else {
        Delivery::NoReader
    };
    let (status, line, outcome, id) = match delivery {
        Delivery::Stored(id) => (
            StatusCode::OK,
            format!("stored for {name}"),
            "stored",
            Some(id.row()),
        ),
        Delivery::NoReader => (
            StatusCode::NOT_FOUND,
            format!(
                "nobody reads mail at {name}, so nothing was stored; check the name, or have that agent run once where it may read mail"
            ),
            "no-reader",
            None,
        ),
        Delivery::Full => (
            StatusCode::CONFLICT,
            format!(
                "the mailbox of {name} is full of unread mail, so nothing was stored; send this again after some is read"
            ),
            "full",
            None,
        ),
    };
    tracing::info!(
        event = "gateway_mail_sent",
        mail.from = sender,
        mail.to = recipient,
        mail.id = id,
        outcome,
        "gateway.mail.sent"
    );
    text(status, line)
}

const UNSIGNED: &str = "Missing, invalid, or mismatched broker assertion";
const UNAVAILABLE: &str = "The mailbox or the verifier clock is unavailable";

pub(super) fn list_openapi() -> serde_json::Value {
    json!({
        "get": {
            "operationId": "listMail",
            "summary": "List the unread mail of the authenticated agent and person, oldest first",
            "description": format!("Sign as {MAIL_LIST_OPERATION}."),
            "security": [{"brokerAssertion": []}],
            "responses": {
                "200": {
                    "description": "Unread mail, without its text",
                    "content": {"application/json": {"schema": inline_schema::<Vec<Listed>>()}}
                },
                "400": {"description": "Unexpected request input"},
                "401": {"description": UNSIGNED},
                "503": plain(UNAVAILABLE)
            }
        }
    })
}

pub(super) fn read_openapi() -> serde_json::Value {
    json!({
        "post": {
            "operationId": "readMail",
            "summary": "Read one mail of the authenticated agent and person, and mark it read",
            "description": format!("Sign as {MAIL_READ_OPERATION}. Reading it again is safe."),
            "security": [{"brokerAssertion": []}],
            "parameters": [{
                "name": "id", "in": "path", "required": true,
                "schema": {"type": "string", "pattern": "^[1-9][0-9]*$"}
            }],
            "responses": {
                "200": {
                    "description": "The mail, with its sender named the way an answer is addressed",
                    "content": {"application/json": {"schema": inline_schema::<Message>()}}
                },
                "400": plain("The request body is too large"),
                "401": {"description": UNSIGNED},
                "404": plain("No such mail in this mailbox"),
                "503": plain(UNAVAILABLE)
            }
        }
    })
}

pub(super) fn send_openapi() -> serde_json::Value {
    sending(
        "sendMail",
        "Send mail to another agent of the authenticated person",
        MAIL_SEND_OPERATION,
        json!([{
            "name": "agent", "in": "path", "required": true, "schema": {"type": "string"}
        }]),
    )
}

pub(super) fn send_across_openapi() -> serde_json::Value {
    sending(
        "sendMailAcross",
        "Send mail to another person's agent",
        MAIL_SEND_ACROSS_OPERATION,
        json!([
            {"name": "agent", "in": "path", "required": true, "schema": {"type": "string"}},
            {"name": "person", "in": "path", "required": true, "schema": {"type": "string"}}
        ]),
    )
}

fn sending(
    id: &str,
    summary: &str,
    operation: &str,
    parameters: serde_json::Value,
) -> serde_json::Value {
    json!({
        "post": {
            "operationId": id,
            "summary": summary,
            "description": format!("Sign as {operation}. Text must be nonblank and at most {} bytes as a JSON string. It starts no turn: the recipient is told in a running turn or at its next.", MailText::MAX_JSON_BYTES),
            "security": [{"brokerAssertion": []}],
            "parameters": parameters,
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": inline_schema::<NewMail>()}}
            },
            "responses": {
                "200": plain("The mail is stored"),
                "400": plain("Invalid mail"),
                "401": {"description": UNSIGNED},
                "404": plain("Nobody reads mail at that name"),
                "409": plain("The mailbox is full of unread mail"),
                "503": plain(UNAVAILABLE)
            }
        }
    })
}

#[cfg(test)]
mod tests;
