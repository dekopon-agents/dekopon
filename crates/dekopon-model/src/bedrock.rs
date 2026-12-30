mod request;
mod stream;

use std::{
    ops::ControlFlow,
    pin::Pin,
    time::{Duration, SystemTime},
};

use aws_config::{
    Region, default_provider::credentials::DefaultCredentialsChain, provider_config::ProviderConfig,
};
use aws_credential_types::{Credentials, provider::ProvideCredentials};
use aws_sigv4::{
    http_request::{SignableBody, SignableRequest, SigningSettings, sign},
    sign::v4,
};
use aws_smithy_http_client::tls;
use dekopon_core::Redacted;
use http_body::Body;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use tracing::instrument::WithSubscriber;

use crate::{
    body::{Chunk, SliceBody},
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{AuthError, AwsAuthError, InferenceError, RequestError, TransportFailure},
    http::{InferenceHttp, Progress},
    inference::{Attempt, GenerateRequest, Provider},
    model::{AssistantTurn, Backend, ModelKey},
    stream::TurnEvent,
};

enum Authentication {
    Bearer(Redacted<String>),
    Aws(OnceCell<DefaultCredentialsChain>),
}

pub struct BedrockClient {
    http: InferenceHttp,
    name: String,
    model: String,
    region: String,
    origin: String,
    auth: Authentication,
}

pub fn valid_region(region: &str) -> bool {
    !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl BedrockClient {
    pub fn new(
        name: &str,
        model: &str,
        region: &str,
        token: Option<String>,
        timeout: Duration,
        ca_bundles: &[Redacted<String>],
    ) -> Result<Self, InferenceError> {
        if !valid_region(region) {
            return Err(RequestError::InvalidBedrockRegion.into());
        }
        if model.trim().is_empty() {
            return Err(RequestError::EmptyModel.into());
        }
        let region = region.to_ascii_lowercase();
        let suffix = if region.starts_with("cn-") {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        Ok(Self {
            http: InferenceHttp::new(timeout, ca_bundles)?,
            name: name.into(),
            model: model.into(),
            origin: format!("https://bedrock-runtime.{region}.{suffix}"),
            region,
            auth: match token {
                Some(token) => Authentication::Bearer(Redacted::new(token)),
                None => Authentication::Aws(OnceCell::new()),
            },
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_loopback_endpoint(mut self, origin: &str) -> Result<Self, InferenceError> {
        self.origin = crate::loopback::endpoint(origin)?;
        Ok(self)
    }

    pub(crate) fn model_key(&self) -> ModelKey {
        ModelKey::new(Backend::Bedrock, &self.model)
    }

    fn endpoint(&self) -> String {
        const ENCODE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'_')
            .remove(b'.')
            .remove(b'~');
        let id = utf8_percent_encode(&self.model, ENCODE);
        format!(
            "{}/model/{id}/converse-stream",
            self.origin.trim_end_matches('/')
        )
    }

    async fn exchange(
        &self,
        request: GenerateRequest<'_>,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &TurnControl,
        progress: &mut Progress,
    ) -> Result<AssistantTurn, InferenceError> {
        control.check()?;
        tracing::Span::current().record("model.stream", true);
        let chunks = request::encode(&self.model, request).map_err(TransportFailure::Encoding)?;
        let url = self.endpoint();
        let mut post = self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .body(reqwest::Body::wrap(
                SliceBody::new(&chunks)
                    .map_err(TransportFailure::Body)?
                    .marking(&progress.request),
            ));
        let access;
        let session;
        let secrets = match &self.auth {
            Authentication::Bearer(token) => {
                post = post.bearer_auth(token.expose());
                DiagnosticSecrets::new(Some(token))
            }
            Authentication::Aws(chain) => {
                let credentials = control
                    .run(
                        credentials(chain, &self.region).with_subscriber(tracing::Dispatch::none()),
                    )
                    .await??;
                access = Redacted::new(credentials.access_key_id().to_owned());
                session = credentials
                    .session_token()
                    .map(|s| Redacted::new(s.to_owned()));
                let hash = control.run(payload_hash(&chunks)).await??;
                // SigV4 trace logs can contain the canonical request including the session token.
                post = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                    signed(post, &url, &self.region, credentials, hash)
                })?;
                DiagnosticSecrets::new(session.as_ref()).with_previous(&access)
            }
        };
        let response = self
            .http
            .send(post, control, secrets)
            .await?
            .check(control, secrets)
            .await?;
        stream::read(response, control, progress, secrets, observe)
            .await
            .map(|turn| turn.with_model_key(self.model_key()))
    }
}

async fn credentials(
    chain: &OnceCell<DefaultCredentialsChain>,
    region: &str,
) -> Result<Credentials, AuthError> {
    chain
        .get_or_init(|| async {
            let http = aws_smithy_http_client::Builder::new()
                .tls_provider(tls::Provider::Rustls(
                    tls::rustls_provider::CryptoMode::Ring,
                ))
                .build_https();
            DefaultCredentialsChain::builder()
                .configure(ProviderConfig::default().with_http_client(http))
                .region(Region::new(region.to_owned()))
                .build()
                .await
        })
        .await
        .provide_credentials()
        .await
        .map_err(|error| AuthError::Aws(AwsAuthError::Credentials(error.to_string())))
}

async fn payload_hash(chunks: &[Chunk]) -> Result<String, TransportFailure> {
    let mut body = SliceBody::untracked(chunks).map_err(TransportFailure::Body)?;
    let mut hash = Sha256::new();
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        if let Some(data) = frame.map_err(TransportFailure::Body)?.data_ref() {
            hash.update(data);
        }
    }
    Ok(format!(
        "{:x}",
        bytes::Bytes::copy_from_slice(&hash.finalize())
    ))
}

fn signed(
    mut post: reqwest::RequestBuilder,
    url: &str,
    region: &str,
    credentials: Credentials,
    hash: String,
) -> Result<reqwest::RequestBuilder, AuthError> {
    let identity = credentials.into();
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name("bedrock")
        .time(SystemTime::now())
        .settings(SigningSettings::default())
        .build()
        .map_err(AwsAuthError::SigningParameters)?
        .into();
    let request = SignableRequest::new(
        "POST",
        url,
        [("content-type", "application/json")].into_iter(),
        SignableBody::Precomputed(hash),
    )
    .map_err(AwsAuthError::Signing)?;
    let (instructions, _) = sign(request, &params)
        .map_err(AwsAuthError::Signing)?
        .into_parts();
    for header in instructions.into_parts().0 {
        let mut value =
            http::HeaderValue::from_str(header.value()).map_err(AwsAuthError::Header)?;
        value.set_sensitive(true);
        post = post.header(header.name(), value);
    }
    Ok(post)
}

impl Provider for BedrockClient {
    async fn attempt<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Attempt {
        self.http
            .generation(
                (&self.name, &self.model),
                Backend::Bedrock,
                "converse-stream",
                request.options,
                async {
                    let mut progress = Progress::new();
                    let result = self
                        .exchange(request, observe, control, &mut progress)
                        .await;
                    (result, progress)
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests;
