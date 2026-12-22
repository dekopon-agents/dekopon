use std::{path::PathBuf, sync::Arc, time::Duration};

use reqwest::Url;
use thiserror::Error;
use tokio::{io::AsyncReadExt as _, time::Instant};

use super::{KeySet, Refusal, RequestBody, VerifiedAssertion, Verifier};

const MAX_BYTES: usize = 64 * 1024;
const UNKNOWN_KID_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub enum Location {
    File(PathBuf),
    Remote(Url),
}

#[must_use]
pub fn valid_issuer(value: &str) -> bool {
    Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && url.query().is_none()
    })
}

impl Location {
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let path = PathBuf::from(value);
        if path.is_absolute() {
            return Some(Self::File(path));
        }
        let url = Url::parse(value).ok()?;
        if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
            return None;
        }
        match url.scheme() {
            "file" if url.host().is_none() && url.query().is_none() => {
                url.to_file_path().ok().map(Self::File)
            }
            "https" => Some(Self::Remote(url)),
            "http"
                if url
                    .host_str()?
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback()) =>
            {
                Some(Self::Remote(url))
            }
            _ => None,
        }
    }

    pub async fn fetch(&self, client: &reqwest::Client) -> Result<KeySet, FetchError> {
        let mut body = Vec::new();
        match self {
            Self::File(path) => {
                tokio::fs::File::open(path)
                    .await?
                    .take(MAX_BYTES as u64 + 1)
                    .read_to_end(&mut body)
                    .await?;
                if body.len() > MAX_BYTES {
                    return Err(FetchError::Oversized);
                }
            }
            Self::Remote(url) => {
                let mut response = client.get(url.clone()).send().await?;
                if response.status() != reqwest::StatusCode::OK {
                    return Err(FetchError::Status(response.status()));
                }
                while let Some(chunk) = response.chunk().await? {
                    if chunk.len() > MAX_BYTES - body.len() {
                        return Err(FetchError::Oversized);
                    }
                    body.extend_from_slice(&chunk);
                }
            }
        }
        Ok(serde_json::from_slice(&body)?)
    }
}

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("JWKS file read failed")]
    File(#[from] std::io::Error),
    #[error("JWKS request failed")]
    Http(#[from] reqwest::Error),
    #[error("JWKS returned HTTP {0}")]
    Status(reqwest::StatusCode),
    #[error("JWKS exceeds the size limit")]
    Oversized,
    #[error("invalid JWKS")]
    Decode(#[from] serde_json::Error),
}

impl FetchError {
    #[must_use]
    pub const fn refusal(&self) -> Refusal {
        match self {
            Self::File(_) | Self::Http(_) | Self::Status(_) => Refusal::Unreachable,
            Self::Oversized | Self::Decode(_) => Refusal::InvalidSet,
        }
    }
}

#[derive(Default)]
struct Cache {
    keys: Option<Arc<KeySet>>,
    last_attempt: Option<Instant>,
}

pub struct PublishedKeys {
    location: Location,
    client: reqwest::Client,
    cache: dekopon_sync::AsyncMutex<Cache, dekopon_sync::Backpressure>,
}

impl PublishedKeys {
    #[must_use]
    pub fn new(location: Location, client: reqwest::Client) -> Self {
        Self {
            location,
            client,
            cache: dekopon_sync::AsyncMutex::backpressure("jwks.cache", Cache::default()),
        }
    }

    async fn keys(&self, kid: &str) -> Result<Arc<KeySet>, Refusal> {
        let mut cache = self.cache.lock().await;
        if let Some(keys) = &cache.keys
            && keys.fresh()
            && (keys.find(kid).is_some()
                || cache
                    .last_attempt
                    .is_some_and(|at| at.elapsed() < UNKNOWN_KID_INTERVAL))
        {
            return Ok(Arc::clone(keys));
        }
        cache.last_attempt = Some(Instant::now());
        let keys = Arc::new(
            self.location
                .fetch(&self.client)
                .await
                .map_err(|error| error.refusal())?,
        );
        cache.keys = Some(Arc::clone(&keys));
        Ok(keys)
    }
}

impl Verifier {
    pub async fn verify_http(
        &self,
        token: &str,
        operation: &str,
        request_body: RequestBody,
    ) -> Result<VerifiedAssertion, Refusal> {
        let signed = super::Signed::parse(token)?;
        let keys = self.keys.keys(&signed.kid).await?;
        let assertion = signed.authenticate(&keys)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_before_epoch| Refusal::Clock)?;
        self.check(assertion, operation, now.as_secs(), request_body)
    }
}
