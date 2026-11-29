use std::{
    future::pending,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Router,
    body::{Body, HttpBody as _},
    extract::State,
    http::{Method, Request, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse as _, Response},
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker_protocol::gateway_control::{
    AgentInspection, INSPECT_OPERATION, INSPECT_PATH, Verifier,
};
use dekopon_model_proxy::tls::{ListenError, Listener, TlsError, server_only_config};
use rustls::ServerConfig;
use serde::Deserialize;
use thiserror::Error;
use tokio::task::JoinSet;

use crate::gateway::CurrentGeneration;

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
    tls: Arc<ServerConfig>,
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
        let tls = server_only_config(&resolve_path(self.cert_file), &resolve_path(self.key_file))
            .map_err(ConfigError::Tls)?;
        Ok(ResolvedControl {
            bind: self.bind,
            tls,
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
        tasks: &mut JoinSet<()>,
    ) -> Result<(), ListenError> {
        let listener = Listener::bind_server(self.bind, self.tls).await?;
        let app = router(
            generation,
            Verifier::new(self.issuer, self.audience, self.key),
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

fn router(generation: CurrentGeneration, verifier: Verifier) -> Router {
    Router::new()
        .route(INSPECT_PATH, get(inspect))
        .with_state(Arc::new(Inspect {
            generation,
            verifier,
        }))
}

struct Inspect {
    generation: CurrentGeneration,
    verifier: Verifier,
}

async fn inspect(State(state): State<Arc<Inspect>>, request: Request<Body>) -> Response {
    if request.method() != Method::GET
        || request.uri().query().is_some()
        || !request.body().is_end_stream()
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut headers = request.headers().get_all(AUTHORIZATION).iter();
    let bearer = headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let (Some(bearer), None) = (bearer, headers.next()) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(time) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(scope) = state
        .verifier
        .verify(bearer, INSPECT_OPERATION, time.as_secs())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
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
