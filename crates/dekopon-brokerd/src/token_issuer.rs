use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker::{IssuedToken, SignedLogin, VmLoginError, is_exact_https_origin};
pub(crate) use dekopon_broker_protocol::gateway_control::thumbprint;
use dekopon_broker_protocol::gateway_control::{
    ConfirmedKey, ControlKey, KeySet, Refusal,
    jwks::{FetchError, Location, PublishedKeys, valid_issuer},
};
use dekopon_core::{
    AgentId, FileHygieneError, FileTier, PrincipalId, SecretBytes, SecretDrn, SecretSinkKind,
    read_trusted_file,
};
use dekopon_http_host::TokenExchange;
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
        if Self::is_persona(&fields) {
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
    pub(crate) jwks_uri: String,
    iss: String,
    #[serde(default, deserialize_with = "present")]
    exchange: Option<ExchangeConfig>,
    #[serde(skip)]
    pub(crate) operations: BTreeMap<String, Arc<str>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct BearerExchange {
    token_endpoint: String,
    #[serde(default)]
    client_id: String,
    #[serde(default)]
    scope: String,
    #[serde(default)]
    parameters: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RoleExchange {
    token_endpoint: String,
    role_arn: String,
}

#[derive(Clone, Debug)]
enum ExchangeConfig {
    Bearer(BearerExchange),
    Role(RoleExchange),
}

impl<'de> Deserialize<'de> for ExchangeConfig {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        let fields = serde_yaml::Value::deserialize(input)?;
        if fields.get("roleArn").is_some() {
            RoleExchange::deserialize(fields).map(Self::Role)
        } else {
            BearerExchange::deserialize(fields).map(Self::Bearer)
        }
        .map_err(serde::de::Error::custom)
    }
}

impl ControlConfig {
    pub(crate) fn sink(&self) -> SecretSinkKind {
        match self.exchange {
            Some(ExchangeConfig::Role(_)) => SecretSinkKind::AwsSigV4,
            Some(ExchangeConfig::Bearer(_)) | None => SecretSinkKind::HttpBearer,
        }
    }
}

impl ExchangeConfig {
    fn validate(&self, errors: &mut Vec<SignedJwtConfigError>) -> Option<Url> {
        let endpoint = match self {
            Self::Bearer(config) => {
                match (
                    config.client_id.trim().is_empty(),
                    config.scope.trim().is_empty(),
                ) {
                    (true, true) => errors.push(SignedJwtConfigError::ExchangeKind),
                    (true, false) => errors.push(SignedJwtConfigError::ExchangeField("clientId")),
                    (false, true) => errors.push(SignedJwtConfigError::ExchangeField("scope")),
                    (false, false) => {}
                }
                for field in TokenExchange::reserved_parameters(&config.parameters) {
                    errors.push(SignedJwtConfigError::ExchangeParameter(field));
                }
                &config.token_endpoint
            }
            Self::Role(config) => {
                if config.role_arn.trim().is_empty() {
                    errors.push(SignedJwtConfigError::ExchangeField("roleArn"));
                }
                &config.token_endpoint
            }
        };
        match Self::endpoint(endpoint) {
            Ok(url) => Some(url),
            Err(error) => {
                errors.push(error);
                None
            }
        }
    }

    fn endpoint(endpoint: &str) -> Result<Url, SignedJwtConfigError> {
        use SignedJwtConfigError::ExchangeEndpoint;
        let url = crate::secrets::validate_endpoint(endpoint, false).map_err(|reason| {
            trace_source_cause("exchange.tokenEndpoint", &reason);
            ExchangeEndpoint("expected HTTPS without credentials, query or fragment")
        })?;
        if endpoint.contains(['*', '\\'])
            || endpoint
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(ExchangeEndpoint(
                "wildcards, backslashes and whitespace are not allowed",
            ));
        }
        let (_, rest) = endpoint
            .split_once("://")
            .ok_or(ExchangeEndpoint("expected https://"))?;
        let authority = rest.split_once('/').map_or(rest, |(host, _)| host);
        dekopon_http_host::https_authority(authority)
            .map_err(SignedJwtConfigError::ExchangeAuthority)?;
        Ok(url)
    }
}

impl JwtSource {
    pub(crate) fn is_persona(fields: &serde_yaml::Value) -> bool {
        ["aud", "ttl", "claims", "menu"]
            .iter()
            .any(|field| fields.get(*field).is_some())
    }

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
                .map(Arc::new)
                .map(Issuer::Persona),
            Self::Control(config) => HttpIssuer::open(config, uid, digest)
                .map(Box::new)
                .map(Issuer::Http),
        }
    }
}

pub(crate) enum Issuer {
    Persona(Arc<SelfSignedIssuer>),
    Http(Box<HttpIssuer>),
}

pub(crate) struct HttpIssuer {
    key: Arc<ControlKey>,
    publication: PublishedKeys,
    pub(crate) login: SignedLogin,
}

impl HttpIssuer {
    fn open(
        config: ControlConfig,
        uid: u32,
        digest: &mut Sha256,
    ) -> Result<Self, Vec<SignedJwtConfigError>> {
        let mut errors = Vec::new();
        if !valid_issuer(&config.iss) {
            errors.push(SignedJwtConfigError::Issuer);
        }
        let exchange = config.exchange.and_then(|exchange| {
            let url = exchange.validate(&mut errors)?;
            Some(Arc::new(match exchange {
                ExchangeConfig::Bearer(config) => {
                    TokenExchange::new(url, config.client_id, config.scope, config.parameters)
                }
                ExchangeConfig::Role(config) => TokenExchange::assume_role(url, config.role_arn),
            }))
        });
        let Signing { key, publication } = Signing::open(
            &config.private_key,
            Location::parse(&config.jwks_uri).ok_or(SignedJwtConfigError::JwksUri),
            uid,
            digest,
            errors,
        )?;
        Ok(Self {
            key: Arc::new(ControlKey::new(key.into_key_pair(), config.iss)),
            publication: PublishedKeys::new(publication.location, publication.client),
            login: SignedLogin {
                operations: Arc::new(config.operations),
                exchange,
            },
        })
    }

    pub(crate) async fn confirmed(&self) -> Result<ConfirmedKey, IssueError> {
        self.key
            .confirmed(&self.publication)
            .await
            .map_err(IssueError::Control)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SignedJwtConfig {
    pub(crate) private_key: PathBuf,
    jwks_uri: String,
    iss: String,
    aud: String,
    ttl: u32,
    #[serde(default, deserialize_with = "present")]
    claims: Option<PersonaClaims>,
    #[serde(default, deserialize_with = "present")]
    menu: Option<String>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    input: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(input).map(Some)
}

impl SignedJwtConfig {
    pub(crate) fn outside_audience<'a>(
        &self,
        hosts: &'a [String],
    ) -> impl Iterator<Item = &'a String> {
        let audience = Audience::parse(&self.aud);
        hosts
            .iter()
            .filter(move |host| audience.as_ref().is_ok_and(|aud| !aud.covers(host)))
    }

    pub(crate) fn entry_problems(&self, drn: &SecretDrn) -> Vec<SignedJwtConfigError> {
        let mut problems = Vec::new();
        let family = drn.family_prefix().is_some();
        if family == self.claims.is_some() {
            problems.push(SignedJwtConfigError::RoleClaims);
        }
        if let Some(path) = &self.menu {
            let rule = dekopon_capability::HttpPathRule::Exact { path: path.clone() };
            if !family || rule.validate().is_err() {
                problems.push(SignedJwtConfigError::Menu);
            }
        }
        problems
    }
}

enum Audience {
    Exact(String),
    Family { domain: String },
}

impl Audience {
    fn covers(&self, host: &str) -> bool {
        let host = host
            .strip_suffix(":443")
            .unwrap_or(host)
            .to_ascii_lowercase();
        let origin = format!("https://{host}");
        match self {
            Self::Exact(aud) => *aud == origin,
            Self::Family { domain } => {
                if let Some(suffix) = host.strip_prefix("*.") {
                    suffix == domain || is_site_of(&format!("https://{suffix}"), domain)
                } else {
                    is_site_of(&origin, domain)
                }
            }
        }
    }

    fn parse(aud: &str) -> Result<Self, SignedJwtConfigError> {
        if let Some(domain) = aud.strip_prefix("https://*.") {
            if is_whole_labels(domain) && is_exact_https_origin(&format!("https://site.{domain}")) {
                return Ok(Self::Family {
                    domain: domain.to_owned(),
                });
            }
        // `*` is an ordinary host character to the URL parser.
        } else if is_exact_https_origin(aud) && !aud.contains('*') {
            return Ok(Self::Exact(aud.to_owned()));
        }
        Err(SignedJwtConfigError::Audience)
    }
}

fn is_whole_labels(text: &str) -> bool {
    text.split('.').all(|label| {
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    })
}

fn is_site_of(site: &str, domain: &str) -> bool {
    is_exact_https_origin(site)
        && site
            .strip_prefix("https://")
            .and_then(|host| host.strip_suffix(domain))
            .and_then(|host| host.strip_suffix('.'))
            .is_some_and(is_whole_labels)
}

pub(crate) struct SignedSite<'a>(&'a str);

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
    #[error("signedJwt exchange.tokenEndpoint must be an exact HTTPS URL: {0}")]
    ExchangeEndpoint(&'static str),
    #[error("signedJwt exchange.tokenEndpoint has an invalid authority")]
    ExchangeAuthority(#[source] dekopon_http_host::ConfigurationError),
    #[error("set signedJwt exchange.roleArn for AWS or clientId and scope for a bearer exchange")]
    ExchangeKind,
    #[error("signedJwt exchange.{0} must be nonempty")]
    ExchangeField(&'static str),
    #[error("remove reserved signedJwt exchange parameter {0}")]
    ExchangeParameter(&'static str),
    #[error("signedJwt ttl must be in 1..=300 seconds")]
    Ttl,
    #[error("signedJwt iss must be an absolute HTTPS URL")]
    Issuer,
    #[error(
        "signedJwt aud must be one exact HTTPS origin, or a family of them such as https://*.site.example"
    )]
    Audience,
    #[error("signedJwt kid is derived from privateKey; remove the kid field")]
    KidRemoved,
    #[error("signedJwt jwksUri must be HTTPS, loopback HTTP or an absolute local file")]
    JwksUri,
    #[error("signedJwt jwksUri for a site login must be HTTPS or loopback HTTP")]
    VmJwksUri,
    #[error("signedJwt JWKS HTTP client could not be built")]
    JwksClient,
    #[error("remove signedJwt helper and use vmPrecondition")]
    HelperRemoved,
    #[error("remove signedJwt runnerSecret and propose the runner bearer with vmPreconditions")]
    RunnerRemoved,
    #[error("replace the vmExecStdin sink with vmPrecondition")]
    StdinRemoved,
    #[error("only a signedJwt site login can use a DRN ending in /*")]
    RoleSource,
    #[error("signedJwt requires claims on an exact DRN and forbids claims on a DRN ending in /*")]
    RoleClaims,
    #[error("signedJwt menu must be an absolute path on a DRN ending in /*")]
    Menu,
    #[error("overlapping role families, also covered by {0}")]
    Overlap(SecretDrn),
    #[error("signedJwt claims must be nonempty")]
    Claims,
    #[error("signedJwt privateKey must be absolute")]
    KeyPath,
    #[error("signedJwt privateKey is not trusted input")]
    KeyRead(#[source] FileHygieneError),
    #[error("signedJwt privateKey could not be loaded: {reason}")]
    KeyFormat { reason: String },
    #[error(
        "bind a signedJwt site login to httpBearer or to vmPrecondition for one POST without a query"
    )]
    SinkBinding,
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
    #[error("control signing key confirmation failed: {}", .0.reason())]
    Control(Refusal),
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
            Self::Control(refusal) => refusal.reason(),
            Self::JwksUnreachable => "jwks-unreachable",
            Self::JwksMalformed => "jwks-malformed",
            Self::JwksKidNotServed => "jwks-kid-not-served",
        }
    }

    pub(crate) fn vm_failure(&self) -> VmLoginError {
        match self {
            Self::Random | Self::JwksUnreachable => VmLoginError::Retry(self.category()),
            Self::Clock(_)
            | Self::Expiry
            | Self::Signing
            | Self::Control(_)
            | Self::JwksMalformed
            | Self::JwksKidNotServed => VmLoginError::Permanent(self.category()),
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
    audience: Audience,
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
                        name: "signed.jwt.jwks.request.refused",
                        category = error.category(),
                        http.response.status_code = status.as_u16(),
                        detail = "signedJwt JWKS request refused",
                        "signed.jwt.jwks.request.refused"
                    );
                    error
                }
                FetchError::Oversized => IssueError::JwksMalformed,
                FetchError::Decode(cause) => IssueError::JwksMalformed.with_cause(&cause),
            })
    }
}

impl JwtSource {
    pub(crate) fn shape_problems(&self) -> Vec<SignedJwtConfigError> {
        match self {
            Self::Persona(config) if !config.aud.contains("{{") => {
                Audience::parse(&config.aud).err().into_iter().collect()
            }
            Self::Control(config) => {
                let mut errors = Vec::new();
                if let Some(exchange) = &config.exchange {
                    exchange.validate(&mut errors);
                }
                errors
            }
            Self::Persona(_) => Vec::new(),
        }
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
        let audience = Audience::parse(&config.aud)
            .map_err(|error| errors.push(error))
            .ok();
        if let Some(claims) = &config.claims
            && [&claims.sub, &claims.org, &claims.role, &claims.email]
                .iter()
                .any(|value| value.trim().is_empty())
        {
            errors.push(SignedJwtConfigError::Claims);
        }
        let Signing { key, publication } = Signing::open(
            &config.private_key,
            Location::parse(&config.jwks_uri)
                .filter(|location| matches!(location, Location::Remote(_)))
                .ok_or(SignedJwtConfigError::VmJwksUri),
            uid,
            digest,
            errors,
        )?;
        let Some(audience) = audience else {
            return Err(vec![SignedJwtConfigError::Audience]);
        };
        let components = key.components();
        let n = URL_SAFE_NO_PAD.encode(&components.n);
        let e = URL_SAFE_NO_PAD.encode(&components.e);
        Ok(Self {
            key,
            kid: thumbprint(&n, &e),
            publication,
            audience,
            config,
        })
    }

    pub(crate) fn sites(&self) -> String {
        let (mut sites, origin) = match &self.audience {
            Audience::Exact(aud) => (aud.clone(), aud.as_str()),
            Audience::Family { domain } => {
                (format!("one site of https://*.{domain}"), "https://SITE")
            }
        };
        if let Some(path) = &self.config.menu {
            sites.push_str(&format!("  roles: {origin}{path}"));
        }
        sites
    }

    pub(crate) fn site<'a>(
        &'a self,
        secret: &SecretDrn,
        site: Option<&'a str>,
    ) -> Result<SignedSite<'a>, VmLoginError> {
        match (&self.audience, site) {
            (Audience::Exact(aud), None) => Ok(SignedSite(aud)),
            (Audience::Exact(aud), Some(site)) if site == aud => Ok(SignedSite(aud)),
            (Audience::Exact(aud), Some(_)) => Err(VmLoginError::OtherSite {
                secret: secret.clone(),
                aud: aud.clone(),
            }),
            (Audience::Family { domain }, None) => Err(VmLoginError::NoSite {
                secret: secret.clone(),
                domain: domain.clone(),
            }),
            (Audience::Family { domain }, Some(site)) if is_site_of(site, domain) => {
                Ok(SignedSite(site))
            }
            (Audience::Family { domain }, Some(_)) => Err(VmLoginError::OutsideFamily {
                secret: secret.clone(),
                domain: domain.clone(),
            }),
        }
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "ring errors have no diagnostic detail"
    )]
    pub(crate) async fn issue(
        &self,
        SignedSite(aud): SignedSite<'_>,
        principal: &PrincipalId,
        agent: &AgentId,
        role: Option<&str>,
    ) -> Result<IssuedToken, IssueError> {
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
        let mut claims = match (&self.config.claims, role) {
            (Some(fixed), None) => serde_json::json!({
                "sub": fixed.sub, "org": fixed.org, "role": fixed.role, "email": fixed.email,
            }),
            (None, Some(role)) => serde_json::json!({
                "sub": format!("drn:principal:{principal}"),
                "act": { "sub": format!("drn:agent:{agent}") },
                "role": role,
            }),
            (None, None) | (Some(_), Some(_)) => return Err(IssueError::Signing),
        };
        claims["iss"] = serde_json::json!(self.config.iss);
        claims["iat"] = iat.into();
        claims["exp"] = exp.into();
        claims["aud"] = aud.into();
        claims["jti"] = jti.as_str().into();
        let claims = URL_SAFE_NO_PAD.encode(claims.to_string());
        let input = format!("{header}.{claims}");
        let signature = self
            .key
            .sign_rs256(input.as_bytes())
            .map_err(|_| IssueError::Signing)?;
        let token =
            SecretBytes::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature)).into_bytes());
        Ok(IssuedToken { token, jti, exp })
    }
}

impl Signing {
    fn open(
        private_key: &Path,
        location: Result<Location, SignedJwtConfigError>,
        uid: u32,
        digest: &mut Sha256,
        mut errors: Vec<SignedJwtConfigError>,
    ) -> Result<Self, Vec<SignedJwtConfigError>> {
        let location = match location {
            Ok(location) => Some(location),
            Err(error) => {
                errors.push(error);
                None
            }
        };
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
