use std::{collections::BTreeMap, num::NonZeroU64};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use dekopon_broker::LoginFailure;
use dekopon_core::Redacted;
use dekopon_telemetry::egress::{Timeout, client_builder};
use reqwest::{
    StatusCode,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tracing::Instrument as _;

use crate::secrets::{REFRESH_TIMEOUT, RefreshError};

pub(crate) const HARD_MAX_GITHUB_APP_KEY_BYTES: usize = 16 * 1024;
const GITHUB_API_BASE: &str = "https://api.github.com";
const MAX_TOKEN_RESPONSE_BYTES: usize = 1024 * 1024;
// GitHub refuses an App JWT whose `exp` is more than ten minutes out, and backdating `iat` absorbs
// clock drift between the broker and GitHub.
const JWT_BACKDATE: time::Duration = time::Duration::seconds(60);
const JWT_LIFETIME: time::Duration = time::Duration::minutes(9);
const RENEW_BEFORE_EXPIRY: time::Duration = time::Duration::minutes(5);

#[derive(Debug, Error)]
pub(crate) enum GithubAppError {
    #[error("privateKey is not a PEM-encoded RSA private key")]
    NotPem,
    #[error("privateKey is not a usable RSA key ({reason})")]
    KeyRejected { reason: String },
    #[error("the GitHub App downscope could not be encoded")]
    Downscope(#[source] serde_json::Error),
    #[error("the GitHub API client could not be built")]
    Client(#[source] reqwest::Error),
}

pub(crate) struct GithubAppKey(RsaKeyPair);

impl GithubAppKey {
    pub(crate) fn from_pem(pem: &[u8]) -> Result<Self, GithubAppError> {
        let text = std::str::from_utf8(pem).map_err(|_utf8| GithubAppError::NotPem)?;
        let (label, body) = pem_body(text).ok_or(GithubAppError::NotPem)?;
        let der = STANDARD
            .decode(body)
            .map_err(|_decode| GithubAppError::NotPem)?;
        let parsed = match label {
            PemLabel::Pkcs1 => RsaKeyPair::from_der(&der),
            PemLabel::Pkcs8 => RsaKeyPair::from_pkcs8(&der),
        };
        parsed
            .map(Self)
            .map_err(|rejected| GithubAppError::KeyRejected {
                reason: rejected.to_string(),
            })
    }

    pub(crate) fn into_key_pair(self) -> RsaKeyPair {
        self.0
    }

    #[cfg(test)]
    pub(crate) fn public_key(&self) -> &[u8] {
        self.0.public().as_ref()
    }

    pub(crate) fn components(&self) -> ring::rsa::PublicKeyComponents<Vec<u8>> {
        ring::rsa::PublicKeyComponents::from(self.0.public())
    }

    pub(crate) fn sign_rs256(&self, input: &[u8]) -> Result<Vec<u8>, ring::error::Unspecified> {
        let mut signature = vec![0; self.0.public().modulus_len()];
        self.0.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input,
            &mut signature,
        )?;
        Ok(signature)
    }
}

enum PemLabel {
    Pkcs1,
    Pkcs8,
}

fn pem_body(text: &str) -> Option<(PemLabel, String)> {
    let mut lines = text
        .lines()
        .map(str::trim)
        .skip_while(|line| line.is_empty());
    let label = match lines.next()? {
        "-----BEGIN RSA PRIVATE KEY-----" => PemLabel::Pkcs1,
        "-----BEGIN PRIVATE KEY-----" => PemLabel::Pkcs8,
        _ => return None,
    };
    let end = match label {
        PemLabel::Pkcs1 => "-----END RSA PRIVATE KEY-----",
        PemLabel::Pkcs8 => "-----END PRIVATE KEY-----",
    };
    let mut body = String::with_capacity(text.len());
    for line in lines {
        if line == end {
            return Some((label, body));
        }
        body.push_str(line);
    }
    None
}

#[derive(Debug, Serialize)]
pub(crate) struct Downscope {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) repositories: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) permissions: Option<BTreeMap<String, String>>,
}

#[derive(Debug)]
pub(crate) struct Installation {
    pub(crate) app_id: NonZeroU64,
    pub(crate) installation_id: NonZeroU64,
    pub(crate) downscope: Option<Downscope>,
}

pub(crate) struct GithubAppCredential {
    name: String,
    app_id: NonZeroU64,
    key: GithubAppKey,
    endpoint: String,
    body: Option<Vec<u8>>,
    client: reqwest::Client,
    cached: dekopon_concurrency::Mutex<Option<CachedToken>>,
}

struct CachedToken {
    token: Redacted<String>,
    renew_at: OffsetDateTime,
}

#[derive(Deserialize)]
struct AccessTokenResponse {
    token: Redacted<String>,
    expires_at: String,
}

impl std::fmt::Debug for GithubAppCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GithubAppCredential")
            .field("name", &self.name)
            .field("app_id", &self.app_id)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl GithubAppCredential {
    pub(crate) fn new(
        name: String,
        installation: Installation,
        key: GithubAppKey,
    ) -> Result<Self, GithubAppError> {
        Self::with_api_base(name, installation, key, GITHUB_API_BASE)
    }

    pub(crate) fn with_api_base(
        name: String,
        installation: Installation,
        key: GithubAppKey,
        api_base: &str,
    ) -> Result<Self, GithubAppError> {
        let body = installation
            .downscope
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()
            .map_err(GithubAppError::Downscope)?;
        let client = client_builder(
            reqwest::Client::builder(),
            Timeout::Request(REFRESH_TIMEOUT),
            crate::EGRESS_USER_AGENT,
            [],
        )
        .build()
        .map_err(GithubAppError::Client)?;
        Ok(Self {
            name,
            app_id: installation.app_id,
            key,
            endpoint: format!(
                "{}/app/installations/{}/access_tokens",
                api_base.trim_end_matches('/'),
                installation.installation_id
            ),
            body,
            client,
            cached: dekopon_concurrency::Mutex::new("github_app.token", None),
        })
    }

    fn jwt(&self, now: OffsetDateTime) -> Result<Redacted<String>, RefreshError> {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "iat": (now - JWT_BACKDATE).unix_timestamp(),
                "exp": (now + JWT_LIFETIME).unix_timestamp(),
                "iss": self.app_id.get(),
            })
            .to_string(),
        );
        let signing_input = format!("{header}.{claims}");
        let signature = self
            .key
            .sign_rs256(signing_input.as_bytes())
            .map_err(|_unspecified| {
                self.failed("signing", None);
                RefreshError::Unavailable {
                    category: "signing",
                    failure: LoginFailure::Permanent,
                }
            })?;
        Ok(Redacted::new(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        )))
    }

    async fn mint(&self, now: OffsetDateTime) -> Result<CachedToken, RefreshError> {
        let jwt = self.jwt(now)?;
        let mut authorization = HeaderValue::try_from(format!("Bearer {}", jwt.expose()))
            .map_err(|_invalid| self.unavailable("signing", LoginFailure::Permanent))?;
        authorization.set_sensitive(true);
        let mut request = self
            .client
            .post(&self.endpoint)
            .header(AUTHORIZATION, authorization)
            .header(ACCEPT, "application/vnd.github+json")
            .header("x-github-api-version", "2022-11-28");
        if let Some(body) = &self.body {
            request = request
                .header(CONTENT_TYPE, "application/json")
                .body(body.clone());
        }
        let mut response = request
            .send()
            .await
            .map_err(|error| self.transport(&error))?;
        let status = response.status();
        tracing::Span::current().record("http.response.status_code", status.as_u16());
        if status == StatusCode::UNAUTHORIZED {
            dekopon_core::error_event!(
                event: "broker_github_app_credential_reauth_required",
                class: "reauthorization-required",
                credential = %self.name,
                http.response.status_code = status.as_u16(),
                causes = "a revoked or wrong key, a deleted App, or a clock more than a minute ahead"
            );
            return Err(RefreshError::ReauthorizationRequired);
        }
        if status.is_server_error() {
            return Err(self.unavailable("token-endpoint-unavailable", LoginFailure::Unanswered));
        }
        if !status.is_success() {
            return Err(self.unavailable("token-endpoint-rejected", LoginFailure::Refused));
        }
        let mut body = Vec::with_capacity(4096);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| self.transport(&error))?
        {
            if body.len() + chunk.len() > MAX_TOKEN_RESPONSE_BYTES {
                return Err(self.unavailable("token-endpoint-protocol", LoginFailure::Permanent));
            }
            body.extend_from_slice(&chunk);
        }
        let minted = serde_json::from_slice::<AccessTokenResponse>(&body).map_err(|_decode| {
            self.unavailable("token-endpoint-protocol", LoginFailure::Permanent)
        })?;
        let expires_at = OffsetDateTime::parse(&minted.expires_at, &Rfc3339).map_err(|_parse| {
            self.unavailable("token-endpoint-protocol", LoginFailure::Permanent)
        })?;
        Ok(CachedToken {
            token: minted.token,
            renew_at: expires_at - RENEW_BEFORE_EXPIRY,
        })
    }

    fn unavailable(&self, category: &'static str, failure: LoginFailure) -> RefreshError {
        self.failed(category, None);
        RefreshError::Unavailable { category, failure }
    }

    fn transport(&self, error: &reqwest::Error) -> RefreshError {
        self.failed("transport", Some(error));
        RefreshError::Unavailable {
            category: "transport",
            failure: LoginFailure::Unanswered,
        }
    }

    fn failed(&self, category: &'static str, error: Option<&reqwest::Error>) {
        dekopon_core::warn_event!(
            event: "broker_github_app_credential_refresh_failed",
            class: category,
            credential = %self.name,
            error = error.map(|error| dekopon_core::cause_chain(error))
        );
    }
}

impl GithubAppCredential {
    pub(crate) async fn resolve(&self) -> Result<Redacted<String>, RefreshError> {
        let now = OffsetDateTime::now_utc();
        {
            let cached = self.cached.lock();
            if let Some(current) = cached.as_ref()
                && now < current.renew_at
            {
                return Ok(current.token.clone());
            }
        }
        let span = tracing::info_span!(
            "broker.credential.refresh",
            credential = %self.name,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            http.response.status_code = tracing::field::Empty,
        );
        let minted = match self.mint(now).instrument(span.clone()).await {
            Ok(minted) => minted,
            Err(error) => {
                span.record("outcome", "failed");
                span.record("otel.status_code", "error");
                return Err(error);
            }
        };
        span.record("outcome", "renewed");
        let token = minted.token.clone();
        *self.cached.lock() = Some(minted);
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU64, sync::Arc};

    use crate::secrets::RefreshError;
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use dekopon_broker::LoginFailure;
    use dekopon_test_support::{CaptureLayer, LoopbackServer, Record};
    use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
    use time::{OffsetDateTime, format_description::well_known::Rfc3339};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tracing_subscriber::prelude::*;

    use super::{GithubAppCredential, GithubAppKey, Installation};

    const KEY_PEM: &[u8] = include_bytes!("../tests/fixture/github-app-test-only.pem");
    const APP_ID: u64 = 1_000_001;
    const INSTALLATION_ID: u64 = 2_000_002;
    const TOKEN: &str = "ghs_fixtureInstallationTokenValue0001";

    fn token_response(token: &str, expires_in: time::Duration) -> Vec<u8> {
        let expires_at = (OffsetDateTime::now_utc() + expires_in)
            .format(&Rfc3339)
            .expect("format expiry");
        status_response(
            "201 Created",
            &serde_json::json!({
                "token": token,
                "expires_at": expires_at,
                "permissions": {"contents": "read"},
                "repository_selection": "selected",
            })
            .to_string(),
        )
    }

    fn status_response(status: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    fn credential(server: &LoopbackServer) -> GithubAppCredential {
        credential_at(&server.url())
    }

    fn credential_at(api_base: &str) -> GithubAppCredential {
        GithubAppCredential::with_api_base(
            "github-app-fixture".to_owned(),
            Installation {
                app_id: NonZeroU64::new(APP_ID).expect("non-zero"),
                installation_id: NonZeroU64::new(INSTALLATION_ID).expect("non-zero"),
                downscope: None,
            },
            GithubAppKey::from_pem(KEY_PEM).expect("the fixture key parses"),
            api_base,
        )
        .expect("the credential builds")
    }

    fn header<'a>(request: &'a str, name: &str) -> Option<&'a str> {
        request
            .split("\r\n\r\n")
            .next()
            .expect("request head")
            .lines()
            .skip(1)
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name).then(|| value.trim())
            })
    }

    fn body(request: &str) -> &str {
        request.split_once("\r\n\r\n").map_or("", |(_, body)| body)
    }

    fn jwt(request: &str) -> &str {
        header(request, "authorization")
            .and_then(|value| value.strip_prefix("Bearer "))
            .expect("the mint carries a bearer JWT")
    }

    #[tokio::test]
    async fn github_app_mints_once_per_cache_window() {
        let server = LoopbackServer::once(&token_response(TOKEN, time::Duration::hours(1)));
        let cached = credential(&server);
        cached.resolve().await.expect("first resolution");
        cached.resolve().await.expect("cached resolution");

        let request = server.request_text();
        assert!(
            request.starts_with(&format!(
                "POST /app/installations/{INSTALLATION_ID}/access_tokens HTTP/1.1\r\n"
            )),
            "{request}"
        );
        server.join();

        let renewing = LoopbackServer::sequence([
            token_response(TOKEN, time::Duration::minutes(4)),
            token_response(TOKEN, time::Duration::hours(1)),
        ]);
        let credential = credential(&renewing);
        credential.resolve().await.expect("first mint");
        credential
            .resolve()
            .await
            .expect("a token inside its last five minutes is minted again");
        for _ in 0..2 {
            assert!(
                renewing
                    .request_text()
                    .starts_with(&format!("POST /app/installations/{INSTALLATION_ID}/"))
            );
        }
        renewing.join();
    }

    async fn read_head(stream: &mut tokio::net::TcpStream) {
        let mut head = Vec::new();
        let mut buffer = [0_u8; 1024];
        while !head.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = stream.read(&mut buffer).await.expect("read request");
            assert_ne!(read, 0, "the client closed before sending a request");
            head.extend_from_slice(&buffer[..read]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn github_app_resolution_does_not_wait_on_another_resolutions_slow_mint() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the token endpoint");
        let address = listener.local_addr().expect("endpoint address");
        let (slow_arrived, slow_seen) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let endpoint = tokio::spawn(async move {
            let (mut slow, _) = listener.accept().await.expect("slow connection");
            read_head(&mut slow).await;
            slow_arrived
                .send(())
                .expect("the test awaits the slow mint");
            let (mut fast, _) = listener.accept().await.expect("fast connection");
            read_head(&mut fast).await;
            fast.write_all(&token_response(TOKEN, time::Duration::hours(1)))
                .await
                .expect("answer the fast mint");
            released.await.expect("the test releases the slow mint");
            slow.write_all(&token_response(TOKEN, time::Duration::hours(1)))
                .await
                .expect("answer the slow mint");
        });
        let shared = Arc::new(credential_at(&format!("http://{address}")));

        let slow = tokio::spawn({
            let credential = Arc::clone(&shared);
            async move { credential.resolve().await }
        });
        slow_seen.await.expect("the slow mint reached the endpoint");
        tokio::time::timeout(std::time::Duration::from_secs(5), shared.resolve())
            .await
            .expect("the second resolution finished while the first mint was still in flight")
            .expect("second resolution");
        release.send(()).expect("the endpoint awaits the release");
        slow.await.expect("join").expect("slow resolution");
        endpoint.await.expect("endpoint");
    }

    #[tokio::test]
    async fn github_app_sends_a_verifiable_rs256_jwt() {
        let server = LoopbackServer::once(&token_response(TOKEN, time::Duration::hours(1)));
        let before = OffsetDateTime::now_utc().unix_timestamp();
        credential(&server).resolve().await.expect("resolution");
        let after = OffsetDateTime::now_utc().unix_timestamp();
        let request = server.request_text();

        assert_eq!(
            header(&request, "accept"),
            Some("application/vnd.github+json")
        );
        let token = jwt(&request);
        let (signing_input, signature) = token.rsplit_once('.').expect("three JWT segments");
        let key = GithubAppKey::from_pem(KEY_PEM).expect("the fixture key parses");
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.public_key())
            .verify(
                signing_input.as_bytes(),
                &URL_SAFE_NO_PAD
                    .decode(signature)
                    .expect("signature encoding"),
            )
            .expect("the fixture key pair's public key verifies the JWT");
        let (header_segment, claims_segment) =
            signing_input.split_once('.').expect("header and claims");
        let header_json: serde_json::Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(header_segment)
                .expect("header encoding"),
        )
        .expect("header JSON");
        assert_eq!(
            header_json,
            serde_json::json!({"alg": "RS256", "typ": "JWT"})
        );
        let claims: serde_json::Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(claims_segment)
                .expect("claims encoding"),
        )
        .expect("claims JSON");
        assert_eq!(claims["iss"], APP_ID);
        let iat = claims["iat"].as_i64().expect("numeric iat");
        let exp = claims["exp"].as_i64().expect("numeric exp");
        assert!((before - 60..=after - 60).contains(&iat), "iat {iat}");
        assert!((before + 540..=after + 540).contains(&exp), "exp {exp}");
        server.join();
    }

    #[tokio::test]
    async fn github_app_downscope_body_is_sent_only_when_configured() {
        use serde_json::{Value, json};

        let values: Value =
            serde_yaml::from_str(include_str!("../../../examples/github-app/values.yaml"))
                .expect("GitHub App values");
        let map: Value = serde_yaml::from_str(
            values["broker"]["secretMap"]["inline"]
                .as_str()
                .expect("inline secret map"),
        )
        .expect("secret map");
        let widgets = &map["secrets"][0];
        let manual = &map["secrets"][1];
        let without = |fields: &[&str]| {
            let mut entry = widgets.clone();
            let source = entry["source"].as_object_mut().expect("source");
            for field in fields {
                source.remove(*field);
            }
            entry
        };
        let mut permissions = without(&["repositories"]);
        permissions["source"]["permissions"] = json!({"issues": "write"});
        let cases = [
            (without(&["repositories", "permissions"]), 2_000_001, None),
            (
                without(&["permissions"]),
                2_000_001,
                Some(json!({"repositories": ["widgets"]})),
            ),
            (
                permissions,
                2_000_001,
                Some(json!({"permissions": {"issues": "write"}})),
            ),
            (
                widgets.clone(),
                2_000_001,
                Some(json!({"repositories": ["widgets"], "permissions": {"contents": "read"}})),
            ),
            (
                manual.clone(),
                2_000_002,
                Some(json!({"repositories": ["manual"], "permissions": {"contents": "read"}})),
            ),
        ];
        let server = LoopbackServer::serving(
            &token_response(TOKEN, time::Duration::hours(1)),
            cases.len(),
        );
        let mut sent = Vec::new();
        let mut expected = Vec::new();
        for (entry, installation, scope) in cases {
            let mut app = GithubAppCredential::from_test_map(KEY_PEM, entry).await;
            assert_eq!(app.app_id.get(), 1_000_001);
            let path = app
                .endpoint
                .strip_prefix(super::GITHUB_API_BASE)
                .expect("GitHub API path");
            app.endpoint = format!("{}{path}", server.url());
            app.resolve().await.expect("resolution");
            let request = server.request_text();
            assert!(request.starts_with(&format!(
                "POST /app/installations/{installation}/access_tokens HTTP/1.1\r\n"
            )));
            let content_type = header(&request, "content-type").map(str::to_owned);
            let payload = match body(&request) {
                "" => None,
                text => Some(serde_json::from_str::<Value>(text).expect("downscope JSON")),
            };
            sent.push((content_type, payload));
            expected.push((scope.as_ref().map(|_| "application/json".to_owned()), scope));
        }
        server.join();
        assert_eq!(sent, expected);
    }

    #[tokio::test]
    async fn github_app_mints_from_a_response_listing_many_repositories() {
        let expires_at = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&Rfc3339)
            .expect("format expiry");
        let repositories = (0..100)
            .map(|index| {
                serde_json::json!({
                    "id": index,
                    "full_name": format!("fixture-owner/repository-{index}"),
                    "description": "d".repeat(2048),
                })
            })
            .collect::<Vec<_>>();
        let body = serde_json::json!({
            "token": TOKEN,
            "expires_at": expires_at,
            "repositories": repositories,
        })
        .to_string();
        assert!(body.len() > 200 * 1024, "{} bytes", body.len());
        let server = LoopbackServer::once(&status_response("201 Created", &body));
        credential(&server)
            .resolve()
            .await
            .expect("a large repository listing mints");
        server.join();
    }

    #[tokio::test]
    async fn github_app_mint_401_requires_reauthorization() {
        let server = LoopbackServer::once(&status_response(
            "401 Unauthorized",
            r#"{"message":"A JSON web token could not be decoded"}"#,
        ));
        let error = credential(&server)
            .resolve()
            .await
            .expect_err("a refused JWT fails");
        assert_eq!(error, RefreshError::ReauthorizationRequired);
        server.join();
    }

    #[tokio::test]
    async fn github_app_mint_failures_other_than_401_are_transient() {
        for (response, category, failure) in [
            (
                status_response("503 Service Unavailable", "{}"),
                "token-endpoint-unavailable",
                LoginFailure::Unanswered,
            ),
            (
                status_response("201 Created", r#"{"token":"#),
                "token-endpoint-protocol",
                LoginFailure::Permanent,
            ),
            (
                status_response(
                    "201 Created",
                    &serde_json::json!({"token": TOKEN, "expires_at": "soon"}).to_string(),
                ),
                "token-endpoint-protocol",
                LoginFailure::Permanent,
            ),
        ] {
            let server = LoopbackServer::once(&response);
            let error = credential(&server)
                .resolve()
                .await
                .expect_err("the mint fails");
            assert_eq!(error, RefreshError::Unavailable { category, failure });
            server.join();
        }
    }

    #[tokio::test]
    async fn github_app_mint_403_and_404_do_not_diagnose_repository_or_permission() {
        for status in ["403 Forbidden", "404 Not Found"] {
            let capture = CaptureLayer::new();
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(capture.clone()),
            );
            let server = LoopbackServer::once(&status_response(
                status,
                r#"{"message":"ambiguous upstream refusal"}"#,
            ));
            let error = credential(&server)
                .resolve()
                .await
                .expect_err("upstream refusal must not mint");
            assert!(matches!(
                error,
                RefreshError::Unavailable {
                    category: "token-endpoint-rejected",
                    failure: LoginFailure::Refused,
                }
            ));
            let events = capture.events_where("dekopon_brokerd::github_app", &[]);
            assert_eq!(events.len(), 1);
            assert_eq!(
                events[0].field("event"),
                Some("broker_github_app_credential_refresh_failed")
            );
            assert_eq!(
                events[0].field("error.type"),
                Some("token-endpoint-rejected")
            );
            assert_eq!(events[0].field("error"), None);
            assert_eq!(
                events[0].field("message"),
                Some("broker.github.app.credential.refresh.failed")
            );
            let code = status.split(' ').next();
            assert!(capture.records().iter().any(|record| matches!(
                record,
                Record::Span {
                    name: "broker.credential.refresh",
                    ..
                }
            )
                && record.field("http.response.status_code") == code));
            server.join();
        }
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn github_app_secrets_never_reach_debug_or_errors() {
        let logs = Captured::default();
        let writer = logs.clone();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let server = LoopbackServer::sequence([
            token_response(TOKEN, time::Duration::minutes(1)),
            status_response("401 Unauthorized", "{}"),
            status_response(
                "201 Created",
                &serde_json::json!({"token": TOKEN, "expires_at": 7}).to_string(),
            ),
        ]);
        let credential = credential(&server);
        let bound = credential.resolve().await.expect("resolution");
        let reauthorization = credential.resolve().await.expect_err("401");
        let malformed = credential.resolve().await.expect_err("malformed");
        let jwts = (0..3)
            .map(|_| jwt(&server.request_text()).to_owned())
            .collect::<Vec<_>>();
        server.join();

        let key_lines = std::str::from_utf8(KEY_PEM)
            .expect("PEM text")
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let rendered = [
            format!("{credential:?}"),
            format!("{bound:?}"),
            format!("{reauthorization:?} {reauthorization}"),
            format!("{malformed:?} {malformed}"),
            String::from_utf8(logs.0.lock().clone()).expect("UTF-8 logs"),
        ];
        assert!(
            rendered[4].contains("broker_github_app_credential_reauth_required"),
            "the capture saw no events: {}",
            rendered[4]
        );
        for text in &rendered {
            assert!(!text.contains(TOKEN), "the token leaked: {text}");
            for jwt in &jwts {
                assert!(!text.contains(jwt.as_str()), "a JWT leaked: {text}");
            }
            for line in &key_lines {
                assert!(!text.contains(line.as_str()), "key bytes leaked: {text}");
            }
        }
    }
}
