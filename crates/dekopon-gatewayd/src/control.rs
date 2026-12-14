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
    http::{Method, Request, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker_protocol::gateway_control::{
    AgentInspection, INSPECT_OPERATION, INSPECT_PATH, Refusal, RequestBody, SETTINGS_PATH,
    SUBAGENTS_PATH, VerifiedAssertion, Verifier,
};
use dekopon_model_proxy::tls::{ListenError, Listener, TlsError, server_only_config};
use serde::Deserialize;
use thiserror::Error;
use tokio::task::JoinSet;

use crate::{
    calls::LiveCalls, children::Children, gateway::CurrentGeneration, store::DurableStore,
};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ControlConfig {
    bind: SocketAddr,
    cert_file: PathBuf,
    key_file: PathBuf,
    issuer: String,
    audience: String,
    verifier_key: String,
}

#[derive(Clone, Debug)]
pub struct ResolvedControl {
    bind: SocketAddr,
    cert_file: PathBuf,
    key_file: PathBuf,
    issuer: String,
    audience: String,
    key: [u8; 32],
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("controlApi.issuer and controlApi.audience must be exact HTTPS origins")]
    Origin,
    #[error("controlApi.verifierKey must be a base64url Ed25519 public key")]
    Key,
    #[error("controlApi TLS configuration is invalid")]
    Tls(#[source] TlsError),
}

impl ControlConfig {
    pub(crate) fn resolve(
        self,
        resolve_path: impl Fn(PathBuf) -> PathBuf,
    ) -> Result<ResolvedControl, ConfigError> {
        let origin = |value: &str| {
            reqwest::Url::parse(value).is_ok_and(|url| {
                url.scheme() == "https" && url.origin().ascii_serialization() == value
            })
        };
        if !origin(&self.issuer) || !origin(&self.audience) {
            return Err(ConfigError::Origin);
        }
        let key = URL_SAFE_NO_PAD
            .decode(self.verifier_key)
            .map_err(|_error| ConfigError::Key)?
            .try_into()
            .map_err(|_bytes| ConfigError::Key)?;
        let cert_file = resolve_path(self.cert_file);
        let key_file = resolve_path(self.key_file);
        server_only_config(&cert_file, &key_file).map_err(ConfigError::Tls)?;
        Ok(ResolvedControl {
            bind: self.bind,
            cert_file,
            key_file,
            issuer: self.issuer,
            audience: self.audience,
            key,
        })
    }
}

impl ResolvedControl {
    pub(crate) async fn listen(
        self,
        generation: CurrentGeneration,
        durable: Option<Arc<DurableStore>>,
        (calls, children): (Arc<LiveCalls>, Arc<Children>),
        tasks: &mut JoinSet<()>,
    ) -> Result<(), ListenError> {
        let listener =
            Listener::bind_server_files(self.bind, self.cert_file, self.key_file).await?;
        let app = router(
            generation,
            Verifier::new(self.issuer, self.audience, self.key),
            durable,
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
            (format!("{SUBAGENTS_PATH}/{{model}}")): subagents::openapi(),
            (INSPECT_PATH): {
                "get": {
                    "operationId": "inspectAgent",
                    "summary": "Inspect the route for the authenticated agent and conversation",
                    "security": [{"brokerAssertion": []}],
                    "responses": {
                        "200": {
                            "description": "Currently configured route",
                            "content": {"application/json": {"schema": schemars::schema_for!(AgentInspection)}}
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

fn inline_schema<T: schemars::JsonSchema>() -> schemars::Schema {
    schemars::generate::SchemaSettings::draft2020_12()
        .with(|settings| settings.inline_subschemas = true)
        .into_generator()
        .into_root_schema_for::<T>()
}

fn settings_openapi() -> serde_json::Value {
    let response = serde_json::json!({
        "description": "The owned settings table and its schema",
        "content": {"application/json": {"schema": inline_schema::<crate::settings::View>()}}
    });
    serde_json::json!({
        "get": {
            "operationId": "readPersonalSettings",
            "summary": "Read the described settings table for the authenticated Slack direct message",
            "security": [{"brokerAssertion": []}],
            "responses": {
                "200": response,
                "400": {"description": "Unexpected request input"},
                "401": {"description": "Missing or invalid broker assertion"},
                "403": {"description": "The conversation is outside the settings scope"},
                "404": {"description": "No route for the authorized agent and conversation"},
                "503": {"description": "Personal settings are unavailable"}
            }
        },
        "patch": {
            "operationId": "patchPersonalSettings",
            "summary": "Set or reset properties on the authenticated user's settings table",
            "security": [{"brokerAssertion": []}],
            "requestBody": {
                "required": true,
                "content": {"application/json": {"schema": inline_schema::<crate::settings::Patch>()}}
            },
            "responses": {
                "200": response,
                "400": {"description": "The settings patch is invalid"},
                "401": {"description": "Missing, invalid, or mismatched broker assertion"},
                "403": {"description": "The conversation is outside the settings scope"},
                "404": {"description": "No route for the authorized agent and conversation"},
                "409": {"description": "The setting or model is not enabled for this conversation"},
                "413": {"description": "The settings patch is too large"},
                "415": {"description": "The settings patch must be JSON"},
                "503": {"description": "Personal settings are unavailable"}
            }
        }
    })
}

pub(crate) fn router(
    generation: CurrentGeneration,
    verifier: Verifier,
    durable: Option<Arc<DurableStore>>,
    (calls, children): (Arc<LiveCalls>, Arc<Children>),
) -> Router {
    Router::new()
        .route(INSPECT_PATH, get(inspect))
        .route(SETTINGS_PATH, get(settings::read).patch(settings::patch))
        .route(
            &format!("{SUBAGENTS_PATH}/{{model}}"),
            post(subagents::spawn),
        )
        .with_state(Arc::new(Control {
            generation,
            verifier,
            durable,
            calls,
            children,
        }))
}

struct Control {
    generation: CurrentGeneration,
    verifier: Verifier,
    durable: Option<Arc<DurableStore>>,
    calls: Arc<LiveCalls>,
    children: Arc<Children>,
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
    tracing::warn!(
        event = "gateway_control_assertion_refused",
        reason = refused.reason(),
        "gateway.control.assertion.refused"
    );
    StatusCode::UNAUTHORIZED
}

fn verify(
    state: &Control,
    request: &Request<Body>,
    operation: &str,
    body: RequestBody,
) -> Result<VerifiedAssertion, StatusCode> {
    if request.uri().query().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut headers = request.headers().get_all(AUTHORIZATION).iter();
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
        .verify_http(bearer, operation, clock()?.as_secs(), body)
        .map_err(|refusal| refuse(Refused::Assertion(refusal)))
}

async fn inspect(State(state): State<Arc<Control>>, request: Request<Body>) -> Response {
    if request.method() != Method::GET || !request.body().is_end_stream() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let scope = match verify(&state, &request, INSPECT_OPERATION, RequestBody::Empty) {
        Ok(assertion) => assertion.scope,
        Err(status) => return status.into_response(),
    };
    let generation = state.generation.load();
    let Some((_, route)) = generation
        .routes
        .find(
            scope.transport.as_str(),
            &scope.conversation,
            &scope.subject,
        )
        .filter(|(_, route)| route.agent == scope.agent)
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    axum::Json(AgentInspection {
        agent: route.agent.clone(),
        configured_model: route.model.name().to_owned(),
        max_steps: route.limits.max_steps,
        max_capability_calls: route.limits.max_capability_calls,
    })
    .into_response()
}

#[cfg(test)]
mod tests;
