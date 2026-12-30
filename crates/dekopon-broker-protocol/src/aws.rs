use dekopon_core::{Redacted, SecretDrn};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AwsTarget {
    pub login: SecretDrn,
    pub service: String,
    pub region: String,
    pub host: String,
    pub path: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AwsHeaders {
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    pub authorization: Redacted<String>,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    pub session: Redacted<String>,
    pub date: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Error, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[error("{}", self.advice())]
pub enum AwsRefusal {
    Caller,
    Missing,
    Role,
    Policy,
    Host,
    Service,
    Region,
    Path,
    Identity,
    Refused,
    Timeout,
    Unavailable,
    Invalid,
    Signing,
}

impl AwsRefusal {
    pub const fn advice(self) -> &'static str {
        match self {
            Self::Caller => "check the gateway attestor and agent.prompt policy",
            Self::Missing => "check login in the model and the secret map",
            Self::Role => "check signedJwt exchange.roleArn and gatewayAws in the secret map",
            Self::Policy => {
                "Policy refused this model login. Ask the operator to check secret.use for model selection in this chat."
            }
            Self::Host => "check destinations in the secret map",
            Self::Service => "check gatewayAws.service in the secret map",
            Self::Region => "check gatewayAws.region in the secret map",
            Self::Path => "check gatewayAws.paths in the secret map",
            Self::Identity => "check the signedJwt key and jwksUri",
            Self::Refused => "STS refused the login, check the role trust policy",
            Self::Timeout => "STS timed out, try again",
            Self::Unavailable => "STS is unavailable, try again",
            Self::Invalid => "STS returned invalid credentials, check exchange.tokenEndpoint",
            Self::Signing => "AWS signing failed, check the broker trace",
        }
    }
}
