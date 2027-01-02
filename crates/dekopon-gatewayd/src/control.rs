mod mail;
mod question;
mod settings;
mod subagents;

use std::{
    future::pending,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Router,
    body::{Body, HttpBody as _},
    extract::State,
    http::{
        Method, Request, StatusCode,
        header::{AUTHORIZATION, CONTENT_TYPE},
    },
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use dekopon_broker_protocol::ConversationKind;
use dekopon_broker_protocol::gateway_control::{
    AgentInspection, INSPECT_OPERATION, INSPECT_PATH, LOGS_PATH, MAIL_PATH, MAIL_READ_PATH,
    MAIL_SEND_ACROSS_PATH, MAIL_SEND_PATH, MAIL_WHO_PATH, MESSAGE_PATH, Refusal, RequestBody,
    SETTINGS_PATH, SUBAGENTS_PATH, Scope, VerifiedAssertion, Verifier,
    jwks::{Location, PublishedKeys, valid_issuer},
};
use dekopon_model_proxy::tls::{ListenError, Listener, TlsError, server_only_config};
use dekopon_telemetry::egress::{Timeout, client_builder};
use serde::Deserialize;
use thiserror::Error;
use tokio::task::JoinSet;

use crate::{
    calls::LiveCalls,
    children::Children,
    gateway::CurrentGeneration,
    progress::FooterTemplates,
    routes::{BoundRoute, RoutingTable},
    session::MailRoom,
    store::DurableStore,
};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ControlConfig {
    pub(crate) bind: SocketAddr,
    cert_file: PathBuf,
    key_file: PathBuf,
    issuer: String,
    audience: String,
    verifier_key: Option<serde::de::IgnoredAny>,
    jwks_uri: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ResolvedControl {
    bind: SocketAddr,
    cert_file: PathBuf,
    key_file: PathBuf,
    issuer: String,
    audience: String,
    location: Location,
    client: reqwest::Client,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("controlApi.issuer must be an absolute HTTPS URL")]
    Issuer,
    #[error("controlApi.audience must be an exact HTTPS origin")]
    Audience,
    #[error("replace controlApi.verifierKey with controlApi.jwksUri")]
    KeyRemoved,
    #[error("controlApi.jwksUri must be HTTPS, loopback HTTP or an absolute local file")]
    Location,
    #[error("could not build the controlApi.jwksUri client")]
    Client(#[source] reqwest::Error),
    #[error("controlApi TLS configuration is invalid")]
    Tls(#[source] TlsError),
}

impl ControlConfig {
    pub(crate) fn resolve(
        self,
        resolve_path: impl Fn(PathBuf) -> PathBuf,
    ) -> Result<ResolvedControl, Vec<ConfigError>> {
        let mut problems = Vec::new();
        if self.verifier_key.is_some() {
            problems.push(ConfigError::KeyRemoved);
        }
        if !valid_issuer(&self.issuer) {
            problems.push(ConfigError::Issuer);
        }
        if !reqwest::Url::parse(&self.audience).is_ok_and(|url| {
            url.scheme() == "https" && url.origin().ascii_serialization() == self.audience
        }) {
            problems.push(ConfigError::Audience);
        }
        let cert_file = resolve_path(self.cert_file);
        let key_file = resolve_path(self.key_file);
        if let Err(error) = server_only_config(&cert_file, &key_file) {
            problems.push(ConfigError::Tls(error));
        }
        let Some(location) = self.jwks_uri.as_deref().and_then(Location::parse) else {
            if self.verifier_key.is_none() || self.jwks_uri.is_some() {
                problems.push(ConfigError::Location);
            }
            return Err(problems);
        };
        if !problems.is_empty() {
            return Err(problems);
        }
        let client = client_builder(
            reqwest::Client::builder(),
            Timeout::Request(Duration::from_secs(5)),
            crate::EGRESS_USER_AGENT,
            [],
        )
        .build()
        .map_err(|error| vec![ConfigError::Client(error)])?;
        Ok(ResolvedControl {
            bind: self.bind,
            cert_file,
            key_file,
            issuer: self.issuer,
            audience: self.audience,
            location,
            client,
        })
    }
}

impl ResolvedControl {
    pub(crate) async fn listen(
        self,
        generation: CurrentGeneration,
        stores: Stores,
        mail: MailRoom,
        (calls, children): (Arc<LiveCalls>, Arc<Children>),
        tasks: &mut JoinSet<()>,
    ) -> Result<(), ListenError> {
        let listener =
            Listener::bind_server_files(self.bind, self.cert_file, self.key_file).await?;
        let app = router(
            generation,
            Verifier::new(
                self.issuer,
                self.audience,
                PublishedKeys::new(self.location, self.client),
            ),
            stores,
            mail,
            (calls, children),
        );
        tasks.spawn(listener.serve(app, 16, pending()));
        Ok(())
    }
}

#[must_use]
pub fn openapi() -> serde_json::Value {
    serde_json::json!({
        "openapi": "3.1.0",
        "info": {"title": "Dekopon gateway control", "version": "1"},
        "components": {
            "securitySchemes": {
                "brokerAssertion": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
            }
        },
        "paths": {
            (SETTINGS_PATH): settings_openapi(),
            (MAIL_PATH): mail::list_openapi(),
            (MAIL_WHO_PATH): mail::who::describe(),
            (format!("{MAIL_READ_PATH}/{{id}}")): mail::read_openapi(),
            (format!("{MAIL_SEND_PATH}/{{agent}}")): mail::send_openapi(),
            (format!("{MAIL_SEND_ACROSS_PATH}/{{agent}}@{{person}}")): mail::send_across_openapi(),
            (LOGS_PATH): subagents::logs_openapi(),
            (format!("{MESSAGE_PATH}/{{job}}")): subagents::message_openapi(),
            (SUBAGENTS_PATH): {
                "get": {
                    "operationId": "listSubagentModels",
                    "summary": "List the models a live turn or job could start a subagent on now",
                    "description": "Each model the caller's budget covers is decided as a start of it would be; none is started.",
                    "security": [{"brokerAssertion": []}],
                    "responses": {
                        "200": {
                            "description": "Spawn names, upstream models, optional descriptions and the current model if listed",
                            "content": {"application/json": {"schema": inline_schema::<dekopon_broker_protocol::gateway_control::SubagentListing<'_>>()}}
                        },
                        "400": {"description": "Unexpected request input"},
                        "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                        "404": {"description": "No live call for the assertion's invocation"},
                        "502": {"description": "The broker could not be asked"},
                        "503": {"description": "The verifier clock is unavailable"}
                    }
                }
            },
            (format!("{SUBAGENTS_PATH}/{{model}}")): subagents::openapi(),
            (INSPECT_PATH): {
                "get": {
                    "operationId": "inspectAgent",
                    "summary": "Inspect the route for the authenticated agent and conversation",
                    "security": [{"brokerAssertion": []}],
                    "responses": {
                        "200": {
                            "description": "Currently configured route",
                            "content": {"application/json": {"schema": inline_schema::<AgentInspection>()}}
                        },
                        "400": {"description": "Unexpected request input"},
                        "401": {"description": "Missing or invalid broker assertion"},
                        "404": {"description": "No route for the authorized agent and conversation"},
                        "503": {"description": "The verifier clock is unavailable"}
                    }
                }
            }
        }
    })
}

pub(crate) fn inline_schema<T: schemars::JsonSchema>() -> schemars::Schema {
    schemars::generate::SchemaSettings::draft2020_12()
        .with(|settings| settings.inline_subschemas = true)
        .into_generator()
        .into_root_schema_for::<T>()
}

fn settings_openapi() -> serde_json::Value {
    let response = serde_json::json!({
        "description": "The conversation's line template and, in a Slack direct message, the owned settings table and its schema. In a Slack channel or group direct message, the room's progressDetail. A read also says what a reaction on an answer does there",
        "content": {"application/json": {"schema": inline_schema::<crate::settings::Reply>()}}
    });
    serde_json::json!({
        "get": {
            "operationId": "readPersonalSettings",
            "summary": "Read the line template and what a reaction on an answer does for the authenticated conversation and, in Slack, the room's progressDetail or the person's described settings table",
            "security": [{"brokerAssertion": []}],
            "responses": {
                "200": response,
                "400": {"description": "Unexpected request input"},
                "401": {"description": "Missing or invalid broker assertion"},
                "403": subagents::plain("The chat service or conversation does not take this setting"),
                "404": {"description": "No route for the authorized agent and conversation"},
                "503": {"description": "Personal settings are unavailable"}
            }
        },
        "patch": {
            "operationId": "patchPersonalSettings",
            "summary": "Set or reset the conversation's line template or, in Slack, the room's progressDetail or properties on the authenticated user's settings table",
            "security": [{"brokerAssertion": []}],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": inline_schema::<crate::settings::Patch>()}}
            },
            "responses": {
                "200": response,
                "400": subagents::plain("The settings patch is invalid"),
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "403": subagents::plain("The chat service or conversation does not take this setting"),
                "404": {"description": "No route for the authorized agent and conversation"},
                "409": subagents::plain("The setting or model is not enabled for this conversation"),
                "413": subagents::plain("The settings patch is too large"),
                "415": subagents::plain("The settings patch must be JSON"),
                "503": {"description": "Personal settings are unavailable"}
            }
        }
    })
}

pub(crate) fn router(
    generation: CurrentGeneration,
    verifier: Verifier,
    stores: Stores,
    mail: MailRoom,
    (calls, children): (Arc<LiveCalls>, Arc<Children>),
) -> Router {
    Router::new()
        .route(INSPECT_PATH, get(inspect))
        .route(&format!("{MESSAGE_PATH}/{{job}}"), post(subagents::message))
        .route(LOGS_PATH, post(subagents::logs))
        .route(SUBAGENTS_PATH, get(subagents::models))
        .route(SETTINGS_PATH, get(settings::read).patch(settings::patch))
        .route(
            &format!("{SUBAGENTS_PATH}/{{model}}"),
            post(subagents::spawn),
        )
        .route(MAIL_PATH, get(mail::list))
        .route(MAIL_WHO_PATH, post(mail::who::who))
        .route(&format!("{MAIL_READ_PATH}/{{id}}"), post(mail::read))
        .route(&format!("{MAIL_SEND_PATH}/{{agent}}"), post(mail::send))
        .route(
            &format!("{MAIL_SEND_ACROSS_PATH}/{{recipient}}"),
            post(mail::send_across),
        )
        .with_state(Arc::new(Control {
            generation,
            verifier,
            stores,
            mail,
            calls,
            children,
        }))
}

pub(crate) struct Stores {
    pub(crate) durable: Option<Arc<DurableStore>>,
    pub(crate) templates: Arc<FooterTemplates>,
}

struct Control {
    generation: CurrentGeneration,
    verifier: Verifier,
    stores: Stores,
    mail: MailRoom,
    calls: Arc<LiveCalls>,
    children: Arc<Children>,
}

impl Control {
    fn route<'a>(&self, routes: &'a RoutingTable, scope: &Scope) -> Option<&'a BoundRoute> {
        if scope.conversation.kind == ConversationKind::DirectMessage
            && !scope
                .conversation
                .is_canonical_for(scope.transport_kind, &scope.subject)
        {
            let call = self.calls.parent(scope)?;
            return routes.route_for_claim(call.claim.as_ref()?);
        }
        routes
            .find(
                scope.transport.as_str(),
                &scope.conversation,
                &scope.subject,
            )
            .filter(|route| route.agent == scope.agent)
    }
}

fn text(status: StatusCode, body: String) -> Response {
    (status, [(CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response()
}

fn clock() -> Result<Duration, StatusCode> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_error| StatusCode::SERVICE_UNAVAILABLE)
}

#[derive(Clone, Copy)]
enum Refused {
    Missing,
    Duplicate,
    Assertion(Refusal),
    DigestMismatch,
}

impl Refused {
    const fn reason(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Duplicate => "duplicate",
            Self::Assertion(refusal) => refusal.reason(),
            Self::DigestMismatch => "digest mismatch",
        }
    }
}

fn refuse(refused: Refused) -> StatusCode {
    dekopon_core::warn_event!(event: "gateway_control_assertion_refused", class: refused.reason());
    StatusCode::UNAUTHORIZED
}

async fn verify(
    state: &Control,
    uri: &axum::http::Uri,
    headers: &axum::http::HeaderMap,
    operation: &str,
    body: RequestBody,
) -> Result<VerifiedAssertion, StatusCode> {
    if uri.query().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut headers = headers.get_all(AUTHORIZATION).iter();
    let header = match (headers.next(), headers.next()) {
        (Some(header), None) => header,
        (None, _) => return Err(refuse(Refused::Missing)),
        (Some(_), Some(_)) => return Err(refuse(Refused::Duplicate)),
    };
    let Some(bearer) = header
        .to_str()
        .ok()
        .and_then(|value| value.strip_prefix("Bearer "))
    else {
        return Err(refuse(Refused::Assertion(Refusal::Malformed)));
    };
    state
        .verifier
        .verify_http(bearer, operation, body)
        .await
        .map_err(|refusal| {
            if refusal == Refusal::Clock {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                refuse(Refused::Assertion(refusal))
            }
        })
}

async fn verify_get(
    state: &Control,
    request: Request<Body>,
    operation: &str,
) -> Result<VerifiedAssertion, StatusCode> {
    if request.method() != Method::GET || !request.body().is_end_stream() {
        return Err(StatusCode::BAD_REQUEST);
    }
    verify(
        state,
        request.uri(),
        request.headers(),
        operation,
        RequestBody::Empty,
    )
    .await
}

async fn inspect(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    let scope = match verify_get(&state, request, INSPECT_OPERATION).await {
        Ok(assertion) => assertion.scope,
        Err(status) => return status.into_response(),
    };
    let generation = state.generation.load();
    let Some(route) = state.route(&generation.routes, &scope) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    axum::Json(AgentInspection {
        agent: route.agent.clone(),
        configured_model: route.model.name().to_owned(),
        max_steps: route.limits.max_steps,
        max_capability_calls: route.limits.max_capability_calls,
        config: generation.config.clone(),
    })
    .into_response()
}

#[cfg(test)]
pub(crate) mod tests;
