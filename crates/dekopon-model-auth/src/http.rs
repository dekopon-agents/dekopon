use std::time::{Duration, SystemTime};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{
    credential::{Failure, RequestFailure, TokenRefusal},
    diagnostic::{DiagnosticSecrets, MAX_ERROR_BODY_BYTES, sanitize_diagnostic},
};

pub const MAX_BUFFERED_BYTES: usize = 10 * 1024 * 1024;

// An error body without an OAuth code is not shown: it can carry what a success would have.
pub(crate) const UNRECOGNIZED_ERROR: &str = "the response names no OAuth error";

#[must_use]
pub fn retry_after(response: &reqwest::Response) -> Option<Duration> {
    let value = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?;
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    httpdate::parse_http_date(value)
        .ok()?
        .duration_since(SystemTime::now())
        .ok()
}

pub(crate) async fn token_answer<T: DeserializeOwned>(
    request: reqwest::RequestBuilder,
    secrets: DiagnosticSecrets<'_>,
) -> Result<T, Failure> {
    let response = request
        .send()
        .await
        .map_err(|error| Failure::Request(RequestFailure::new(&error, secrets)))?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        let retry_after = retry_after(&response);
        let body = read_error_body(response, secrets).await;
        let code = oauth_error_code(&body).map(|value| secrets.sanitize(&value));
        let detail = match code.as_deref() {
            Some(code) => secrets.sanitize(&oauth_detail(&body, Some(code))).into(),
            None => UNRECOGNIZED_ERROR.into(),
        };
        return Err(Failure::Refused(TokenRefusal {
            status,
            retry_after,
            detail,
            code,
        }));
    }
    read_json(response, secrets).await
}

pub(crate) async fn read_json<T: DeserializeOwned>(
    mut response: reqwest::Response,
    secrets: DiagnosticSecrets<'_>,
) -> Result<T, Failure> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|source| Failure::Request(RequestFailure::new(&source, secrets)))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_BUFFERED_BYTES {
            return Err(Failure::Protocol(
                "authentication response is too large".to_owned(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    // Serde quotes the value it refused, which can be a token or text the service echoed.
    serde_json::from_slice(&bytes).map_err(|source| {
        let problem = if source.is_data() {
            "has a value of the wrong type or shape"
        } else {
            "is not valid JSON"
        };
        Failure::Protocol(format!(
            "authentication response {problem} at line {}, column {}",
            source.line(),
            source.column()
        ))
    })
}

pub(crate) async fn read_error_body(
    mut response: reqwest::Response,
    secrets: DiagnosticSecrets<'_>,
) -> String {
    let mut bytes = Vec::new();
    let truncated = loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = (MAX_ERROR_BODY_BYTES as usize + 1).saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if bytes.len() > MAX_ERROR_BODY_BYTES as usize {
                    break true;
                }
            }
            Ok(None) => break false,
            Err(_source) => break true,
        }
    };
    let text = if truncated {
        secrets.sanitize_truncated(&bytes)
    } else {
        secrets.sanitize(&String::from_utf8_lossy(&bytes))
    };
    if text.trim().is_empty() {
        return "no response body".to_owned();
    }
    text
}

pub(crate) fn oauth_detail(body: &str, code: Option<&str>) -> String {
    let Some(code) = code else {
        return UNRECOGNIZED_ERROR.to_owned();
    };
    match oauth_error_description(body) {
        Some(description) => format!("{code}: {description}"),
        None => code.to_owned(),
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
pub(crate) fn oauth_error_code(body: &str) -> Option<String> {
    match serde_json::from_str::<Value>(body).ok()?.get("error")? {
        Value::String(code) => Some(code.clone()),
        Value::Object(object) => object
            .get("code")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        _ => None,
    }
}

fn oauth_error_description(body: &str) -> Option<String> {
    serde_json::from_str::<Value>(body)
        .ok()?
        .get("error_description")
        .and_then(Value::as_str)
        .filter(|description| !description.trim().is_empty())
        .map(sanitize_diagnostic)
}
