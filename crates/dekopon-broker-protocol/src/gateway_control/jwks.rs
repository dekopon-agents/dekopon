use std::{path::PathBuf, sync::Arc, time::Duration};

use reqwest::Url;
use thiserror::Error;
use tokio::{io::AsyncReadExt as _, sync::watch, time::Instant};

use super::{ConfirmedKey, ControlKey, KeySet, Refusal, RequestBody, VerifiedAssertion, Verifier};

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
    #[error("JWKS file read failed ({:?})", .0.kind())]
    File(#[from] std::io::Error),
    #[error("JWKS request failed (timeout={}, connect={})", .0.is_timeout(), .0.is_connect())]
    Http(#[from] reqwest::Error),
    #[error("JWKS returned HTTP {0}")]
    Status(reqwest::StatusCode),
    #[error("JWKS exceeds the size limit")]
    Oversized,
    #[error("invalid JWKS ({:?})", .0.classify())]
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

struct Outage {
    attempted: Instant,
    refusal: Refusal,
}

pub struct PublishedKeys {
    location: Location,
    client: reqwest::Client,
    current: watch::Sender<Option<Arc<KeySet>>>,
    refresh: dekopon_concurrency::AsyncMutex<Option<Outage>, dekopon_concurrency::Backpressure>,
}

impl PublishedKeys {
    #[must_use]
    pub fn new(location: Location, client: reqwest::Client) -> Self {
        Self {
            location,
            client,
            current: watch::Sender::new(None),
            refresh: dekopon_concurrency::AsyncMutex::backpressure("jwks.refresh", None),
        }
    }

    async fn keys(&self, kid: &str) -> Result<Arc<KeySet>, Refusal> {
        let mut outage = match self.refresh.try_lock() {
            Ok(guard) => guard,
            Err(_busy) => {
                if let Some(keys) = self.current.borrow().as_ref() {
                    return Ok(Arc::clone(keys));
                }
                self.refresh.lock().await
            }
        };
        let cached = self.current.borrow().clone();
        if let Some(failure) = &mut *outage {
            if failure.attempted.elapsed() < UNKNOWN_KID_INTERVAL {
                return cached.ok_or(failure.refusal);
            }
            failure.attempted = Instant::now();
        } else if let Some(keys) = &cached
            && keys.fresh()
            && (keys.fetched.elapsed() < UNKNOWN_KID_INTERVAL || keys.find(kid).is_some())
        {
            return Ok(Arc::clone(keys));
        }

        match self.location.fetch(&self.client).await {
            Ok(keys) => {
                let keys = Arc::new(keys);
                self.current.send_replace(Some(Arc::clone(&keys)));
                if outage.take().is_some() {
                    tracing::info!(
                        event = "gateway_control_jwks_recovered",
                        "gateway.control.jwks.recovered"
                    );
                }
                Ok(keys)
            }
            Err(error) => {
                let refusal = error.refusal();
                if outage.is_none() {
                    dekopon_core::warn_event!(
                        event: "gateway_control_jwks_outage",
                        class: refusal.reason(),
                        cause = %error,
                        jwks.age_seconds = cached.as_ref().map(|keys| keys.fetched.elapsed().as_secs())
                    );
                }
                *outage = Some(Outage {
                    attempted: Instant::now(),
                    refusal,
                });
                cached.ok_or(refusal)
            }
        }
    }
}

impl ControlKey {
    pub async fn confirmed(
        self: &Arc<Self>,
        publication: &PublishedKeys,
    ) -> Result<ConfirmedKey, Refusal> {
        let keys = publication.keys(&self.kid).await?;
        keys.find(&self.kid).ok_or(Refusal::UnknownKey)?;
        Ok(ConfirmedKey {
            key: Arc::clone(self),
            publication: publication.current.subscribe(),
        })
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

#[tokio::test]
async fn http_errors_and_slow_retries_leave_the_last_list_immediately_available() {
    use tokio::{
        io::AsyncWriteExt as _,
        net::TcpListener,
        time::{advance, pause, resume, timeout},
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location =
        Location::parse(&format!("http://{}/keys", listener.local_addr().unwrap())).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let publication = PublishedKeys::new(location, client);
    let fetch = || publication.keys("missing");
    let respond = async |status: &str| {
        let (mut stream, _) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut request = [0; 1024];
        assert_ne!(stream.read(&mut request).await.unwrap(), 0);
        let keys = ["a", "b", "c", "d", "e"].map(|value| {
            let n = value.repeat(342);
            let kid = super::thumbprint(&n, "AQAB");
            serde_json::json!({"kty": "RSA", "kid": kid, "n": n, "e": "AQAB"})
        });
        let body = serde_json::json!({"keys": keys});
        let response = format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n{body}");
        stream.write_all(response.as_bytes()).await.unwrap();
    };
    let (first, ()) = tokio::join!(fetch(), respond("200 OK"));
    let first = first.unwrap();
    pause();
    advance(UNKNOWN_KID_INTERVAL).await;
    resume();
    let (failed, ()) = tokio::join!(fetch(), respond("503 Unavailable"));
    assert!(Arc::ptr_eq(&first, &failed.unwrap()));

    let cached = || async {
        let keys = timeout(Duration::ZERO, fetch()).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&first, &keys));
    };
    cached().await;
    pause();
    advance(UNKNOWN_KID_INTERVAL).await;
    resume();
    let mut retry = std::pin::pin!(fetch());
    let (_held, _) = tokio::select! {
        accepted = listener.accept() => accepted.unwrap(),
        _ = &mut retry => panic!("retry must reach the listener"),
    };
    pause();
    cached().await;
    advance(Duration::from_secs(5)).await;
    assert!(Arc::ptr_eq(&first, &retry.await.unwrap()));
    cached().await;
    advance(UNKNOWN_KID_INTERVAL).await;
    assert!(timeout(Duration::ZERO, fetch()).await.is_err());
    cached().await;
}
