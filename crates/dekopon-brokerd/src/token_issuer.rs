use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker::SecretMaterial;
pub(crate) use dekopon_broker_protocol::gateway_control::thumbprint;
use dekopon_broker_protocol::gateway_control::{
    ConfirmedKey, ControlKey, KeySet,
    jwks::{FetchError, Location, valid_issuer},
};
use dekopon_core::{FileHygieneError, FileTier, SecretBytes, SecretDrn, read_trusted_file};
use dekopon_telemetry::egress::{Timeout, client_builder};
use reqwest::Url;
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};
use thiserror::Error;

use crate::{
    github_app::{GithubAppKey, HARD_MAX_GITHUB_APP_KEY_BYTES},
    secrets::{REFRESH_TIMEOUT, trace_source_cause},
};

const MAX_TTL_SECONDS: u32 = 300;

#[derive(Clone, Debug)]
pub(crate) enum JwtSource {
    Persona(SignedJwtConfig),
    Control(ControlConfig),
}

impl<'de> Deserialize<'de> for JwtSource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let fields = serde_yaml::Value::deserialize(deserializer)?;
        if fields.get("runnerSecret").is_some() {
            SignedJwtConfig::deserialize(fields).map(Self::Persona)
        } else {
            ControlConfig::deserialize(fields).map(Self::Control)
        }
        .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ControlConfig {
    private_key: PathBuf,
    jwks_uri: String,
    iss: String,
    #[serde(skip)]
    pub(crate) operations: BTreeMap<String, Arc<str>>,
}

impl JwtSource {
    pub(crate) fn private_key(&self) -> &Path {
        match self {
            Self::Control(config) => &config.private_key,
            Self::Persona(config) => &config.private_key,
        }
    }

    pub(crate) fn open(
        self,
        uid: u32,
        digest: &mut Sha256,
    ) -> Result<Issuer, Vec<SignedJwtConfigError>> {
        match self {
            Self::Persona(config) => SelfSignedIssuer::open(config, uid, digest)
                .map(Box::new)
                .map(Issuer::Persona),
            Self::Control(config) => {
                let mut errors = Vec::new();
                if !valid_issuer(&config.iss) {
                    errors.push(SignedJwtConfigError::Issuer);
                }
                let signing = Signing::open(
                    &config.private_key,
                    Location::parse(&config.jwks_uri),
                    uid,
                    digest,
                    errors,
                )?;
                Ok(Issuer::Control(Box::new(ControlIssuer {
                    key: Arc::new(ControlKey::new(signing.key.into_key_pair(), config.iss)),
                    publication: signing.publication,
                    cached: dekopon_sync::Mutex::new("issuer.key", None),
                    operations: Arc::new(config.operations),
                })))
            }
        }
    }
}

pub(crate) enum Issuer {
    Persona(Box<SelfSignedIssuer>),
    Control(Box<ControlIssuer>),
}

pub(crate) struct ControlIssuer {
    key: Arc<ControlKey>,
    publication: Publication,
    cached: dekopon_sync::Mutex<Option<ConfirmedKey>>,
    pub(crate) operations: Arc<BTreeMap<String, Arc<str>>>,
}

impl ControlIssuer {
    pub(crate) async fn confirmed(&self) -> Result<ConfirmedKey, IssueError> {
        if let Some(key) = self.cached.lock().as_ref().filter(|key| key.fresh()) {
            return Ok(key.clone());
        }
        let keys = self.publication.fetch().await?;
        let key = self
            .key
            .confirmed(&keys)
            .ok_or(IssueError::JwksKidNotServed)?;
        *self.cached.lock() = Some(key.clone());
        Ok(key)
    }
}

impl Issuer {
    pub(crate) async fn resolve(&self) -> Result<SecretMaterial, IssueError> {
        match self {
            Self::Control(source) => Ok(SecretMaterial::control(
                source.confirmed().await?,
                Arc::clone(&source.operations),
            )),
            Self::Persona(source) => {
                let issued = source.issue().await?;
                Ok(SecretMaterial::issued_jwt(
                    issued.token,
                    issued.jti,
                    issued.exp,
                    issued.helper_path,
                ))
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SignedJwtConfig {
    pub(crate) private_key: PathBuf,
    pub(crate) runner_secret: SecretDrn,
    jwks_uri: String,
    helper: HelperPin,
    iss: String,
    aud: String,
    ttl: u32,
    claims: PersonaClaims,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct HelperPin {
    path: PathBuf,
    sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersonaClaims {
    sub: String,
    org: String,
    role: String,
    email: String,
}

#[derive(Debug, Error)]
pub enum SignedJwtConfigError {
    #[error(
        "replace httpAssertion with signedJwt (iss, privateKey, jwksUri) and put operation on each httpBearer binding"
    )]
    AssertionRemoved,
    #[error("signedJwt ttl must be in 1..=300 seconds")]
    Ttl,
    #[error("signedJwt iss must be an absolute HTTPS URL")]
    Issuer,
    #[error("signedJwt aud must be one exact HTTPS origin")]
    Audience,
    #[error("signedJwt kid is derived from privateKey; remove the kid field")]
    KidRemoved,
    #[error("signedJwt jwksUri must be HTTPS, loopback HTTP or an absolute local file")]
    JwksUri,
    #[error("signedJwt JWKS HTTP client could not be built")]
    JwksClient,
    #[error("signedJwt helper needs an absolute path and a lowercase hex sha256 digest")]
    Helper,
    #[error("signedJwt claims must be nonempty")]
    Claims,
    #[error("signedJwt privateKey must be absolute")]
    KeyPath,
    #[error("signedJwt privateKey is not trusted input")]
    KeyRead(#[source] FileHygieneError),
    #[error("signedJwt privateKey could not be loaded: {reason}")]
    KeyFormat { reason: String },
    #[error(
        "signedJwt requires a dedicated runnerSecret with httpBearer bindings for the persona capabilities"
    )]
    RunnerBinding,
    #[error("signedJwt and vmExecStdin must be bound together for one POST without a query")]
    SinkBinding,
}

pub(crate) struct IssuedToken {
    pub(crate) token: SecretBytes,
    pub(crate) jti: String,
    pub(crate) exp: u64,
    pub(crate) helper_path: String,
}

#[derive(Debug, Error)]
pub(crate) enum IssueError {
    #[error("the system clock is before the Unix epoch")]
    Clock(#[from] std::time::SystemTimeError),
    #[error("signedJwt expiry is outside the timestamp range")]
    Expiry,
    #[error("signedJwt could not generate a token identifier")]
    Random,
    #[error("signedJwt could not sign the token")]
    Signing,
    #[error("signedJwt requires a runner-attested helper digest")]
    RunnerHelperUnattested,
    #[error("the JWKS could not be fetched")]
    JwksUnreachable,
    #[error("the JWKS response is not a key set")]
    JwksMalformed,
    #[error("the published JWKS does not serve the signing key's kid")]
    JwksKidNotServed,
}

impl IssueError {
    pub(crate) const fn category(&self) -> &'static str {
        match self {
            Self::Clock(_) | Self::Expiry => "clock",
            Self::Random => "random",
            Self::Signing => "signing",
            Self::RunnerHelperUnattested => "runner-helper-unattested",
            Self::JwksUnreachable => "jwks-unreachable",
            Self::JwksMalformed => "jwks-malformed",
            Self::JwksKidNotServed => "jwks-kid-not-served",
        }
    }

    fn with_cause(self, cause: &(impl std::fmt::Debug + 'static)) -> Self {
        trace_source_cause(self.category(), cause);
        self
    }
}

pub(crate) struct SelfSignedIssuer {
    key: GithubAppKey,
    kid: String,
    publication: Publication,
    config: SignedJwtConfig,
}

struct Signing {
    key: GithubAppKey,
    publication: Publication,
}

struct Publication {
    client: reqwest::Client,
    location: Location,
}

impl Publication {
    async fn fetch(&self) -> Result<KeySet, IssueError> {
        self.location
            .fetch(&self.client)
            .await
            .map_err(|error| match error {
                FetchError::Http(cause) => IssueError::JwksUnreachable.with_cause(&cause),
                FetchError::File(cause) => IssueError::JwksUnreachable.with_cause(&cause),
                FetchError::Status(status) => {
                    let error = IssueError::JwksUnreachable;
                    tracing::debug!(
                        category = error.category(),
                        http.response.status_code = status.as_u16(),
                        "signedJwt JWKS request refused"
                    );
                    error
                }
                FetchError::Oversized => IssueError::JwksMalformed,
                FetchError::Decode(cause) => IssueError::JwksMalformed.with_cause(&cause),
            })
    }
}

impl SelfSignedIssuer {
    pub(crate) fn open(
        config: SignedJwtConfig,
        uid: u32,
        digest: &mut Sha256,
    ) -> Result<Self, Vec<SignedJwtConfigError>> {
        let mut errors = Vec::new();
        if !(1..=MAX_TTL_SECONDS).contains(&config.ttl) {
            errors.push(SignedJwtConfigError::Ttl);
        }
        if !Url::parse(&config.iss).is_ok_and(|url| url.scheme() == "https" && url.has_host()) {
            errors.push(SignedJwtConfigError::Issuer);
        }
        if !Url::parse(&config.aud).is_ok_and(|url| {
            url.scheme() == "https" && url.origin().ascii_serialization() == config.aud
        }) {
            errors.push(SignedJwtConfigError::Audience);
        }
        if !config.helper.path.is_absolute()
            || config.helper.sha256.len() != 64
            || !config
                .helper
                .sha256
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            errors.push(SignedJwtConfigError::Helper);
        }
        if [
            &config.claims.sub,
            &config.claims.org,
            &config.claims.role,
            &config.claims.email,
        ]
        .iter()
        .any(|value| value.trim().is_empty())
        {
            errors.push(SignedJwtConfigError::Claims);
        }
        let Signing { key, publication } = Signing::open(
            &config.private_key,
            Location::parse(&config.jwks_uri)
                .filter(|location| matches!(location, Location::Remote(_))),
            uid,
            digest,
            errors,
        )?;
        let components = key.components();
        let n = URL_SAFE_NO_PAD.encode(&components.n);
        let e = URL_SAFE_NO_PAD.encode(&components.e);
        Ok(Self {
            key,
            kid: thumbprint(&n, &e),
            publication,
            config,
        })
    }

    pub(crate) async fn issue(&self) -> Result<IssuedToken, IssueError> {
        self.issue_after_runner_attestation(Err(IssueError::RunnerHelperUnattested))
            .await
    }

    #[cfg(test)]
    pub(crate) async fn issue_with_verified_helper_for_test(
        &self,
    ) -> Result<IssuedToken, IssueError> {
        self.issue_after_runner_attestation(Ok(())).await
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "ring errors have no diagnostic detail"
    )]
    async fn issue_after_runner_attestation(
        &self,
        runner_attestation: Result<(), IssueError>,
    ) -> Result<IssuedToken, IssueError> {
        runner_attestation?;
        if !self.publication.fetch().await?.serves(&self.kid) {
            return Err(IssueError::JwksKidNotServed);
        }
        let iat = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let exp = iat
            .checked_add(u64::from(self.config.ttl))
            .ok_or(IssueError::Expiry)?;
        let mut id = [0; 16];
        SystemRandom::new()
            .fill(&mut id)
            .map_err(|_| IssueError::Random)?;
        let jti = URL_SAFE_NO_PAD.encode(id);
        let header = URL_SAFE_NO_PAD
            .encode(serde_json::json!({"alg": "RS256", "typ": "JWT", "kid": self.kid}).to_string());
        let claims = URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "iss": self.config.iss,
                "iat": iat,
                "exp": exp,
                "jti": jti,
                "aud": self.config.aud,
                "sub": self.config.claims.sub,
                "org": self.config.claims.org,
                "role": self.config.claims.role,
                "email": self.config.claims.email,
            })
            .to_string(),
        );
        let input = format!("{header}.{claims}");
        let signature = self
            .key
            .sign_rs256(input.as_bytes())
            .map_err(|_| IssueError::Signing)?;
        let token =
            SecretBytes::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature)).into_bytes());
        Ok(IssuedToken {
            token,
            jti,
            exp,
            helper_path: self.config.helper.path.to_string_lossy().into_owned(),
        })
    }
}

impl Signing {
    fn open(
        private_key: &Path,
        location: Option<Location>,
        uid: u32,
        digest: &mut Sha256,
        mut errors: Vec<SignedJwtConfigError>,
    ) -> Result<Self, Vec<SignedJwtConfigError>> {
        if location.is_none() {
            errors.push(SignedJwtConfigError::JwksUri);
        }
        if !private_key.is_absolute() {
            errors.push(SignedJwtConfigError::KeyPath);
            return Err(errors);
        }
        let pem = match read_trusted_file(
            private_key,
            uid,
            FileTier::Private,
            HARD_MAX_GITHUB_APP_KEY_BYTES,
        ) {
            Ok(pem) => pem,
            Err(error) => {
                errors.push(SignedJwtConfigError::KeyRead(error));
                return Err(errors);
            }
        };
        let key = match GithubAppKey::from_pem(&pem) {
            Ok(key) => key,
            Err(error) => {
                errors.push(SignedJwtConfigError::KeyFormat {
                    reason: error.to_string(),
                });
                return Err(errors);
            }
        };
        let Some(location) = location.filter(|_| errors.is_empty()) else {
            return Err(errors);
        };
        let client = match client_builder(
            reqwest::Client::builder(),
            Timeout::Request(REFRESH_TIMEOUT),
            crate::EGRESS_USER_AGENT,
            [],
        )
        .build()
        {
            Ok(client) => client,
            Err(cause) => {
                trace_source_cause("configuration", &cause);
                return Err(vec![SignedJwtConfigError::JwksClient]);
            }
        };
        digest.update([2]);
        digest.update(pem.len().to_le_bytes());
        digest.update(&pem);
        Ok(Self {
            key,
            publication: Publication { client, location },
        })
    }
}
