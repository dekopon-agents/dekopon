use std::time::Duration;

use dekopon_capability::{ChatSlotValues, HttpConstraints, SecretUseGrant};
use dekopon_http_host::{
    BufferedHttpClient, ConfigurationError, ErrorCode as NativeErrorCode, Header as NativeHeader,
    HostLogins, HttpError as NativeHttpError, HttpHostCeilings, Request as NativeRequest,
    RequestAuthorizer,
};

use crate::bindings::dekopon::http1_1_0::client::{
    ErrorCode, Header, HttpError, Request, Response,
};

use crate::stop::WorkByHost;

pub use dekopon_http_host::{
    BoundCredential, ConfigurationError as HttpConfigurationError, EgressPushHeaders,
    HttpCallEvidence, NonPublicHttpsAuthority, PlaintextHostError, PlaintextHosts,
    destinations_cover,
};

pub(crate) type HttpCeilings = HttpHostCeilings;

#[derive(Default)]
pub struct HttpInvocation {
    pub slots: ChatSlotValues,
    pub authorizer: Option<RequestAuthorizer>,
    pub logins: Option<LoginsByHost>,
}

pub struct LoginsByHost {
    pub logins: HostLogins,
    pub work: WorkByHost,
}

#[derive(Debug)]
pub(crate) struct HttpState {
    pub(crate) client: BufferedHttpClient,
}

impl HttpState {
    pub(crate) fn describe(
        ceilings: HttpCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        BufferedHttpClient::disabled(ceilings, timeout).map(|client| Self { client })
    }

    pub(crate) fn invoke(
        grant: Option<HttpConstraints>,
        secret_grant: Option<SecretUseGrant>,
        credential: Option<BoundCredential>,
        invocation: HttpInvocation,
        ceilings: HttpCeilings,
        timeout: Duration,
    ) -> Result<Self, ConfigurationError> {
        let client = match (grant, secret_grant, credential) {
            (Some(grant), Some(secret), Some(credential)) => {
                BufferedHttpClient::authorized_with_secret_credential(
                    grant, secret, credential, ceilings, timeout,
                )?
            }
            (Some(grant), None, credential) => BufferedHttpClient::authorized_with_credential(
                grant, credential, ceilings, timeout,
            )?,
            (None, None, None) => BufferedHttpClient::disabled(ceilings, timeout)?,
            _ => {
                return Err(ConfigurationError::InvalidCredential {
                    reason: "HTTP grant, secret-use grant, and resolved credential disagree",
                });
            }
        };
        let mut client = client.with_chat_slots(invocation.slots);
        if let Some(authorizer) = invocation.authorizer {
            client = client.with_request_authorizer(authorizer);
        }
        if let Some(logins) = invocation.logins {
            client = client.with_host_logins(logins.logins);
        }
        Ok(Self { client })
    }

    pub(crate) fn attempted(&self) -> bool {
        self.client.attempted()
    }

    pub(crate) fn into_evidence(self) -> Vec<HttpCallEvidence> {
        self.client.into_evidence()
    }

    pub(crate) async fn send(&mut self, request: Request) -> Result<Response, HttpError> {
        self.client
            .send(native_request(request))
            .await
            .map(|response| Response {
                status: response.status,
                headers: wit_headers(response.headers),
                body: response.body,
            })
            .map_err(map_error)
    }
}

fn native_request(request: Request) -> NativeRequest {
    NativeRequest {
        method: request.method,
        uri: request.uri,
        headers: request
            .headers
            .into_iter()
            .map(|header| NativeHeader {
                name: header.name,
                value: header.value,
            })
            .collect(),
        body: request.body,
    }
}

pub(crate) fn wit_headers(headers: Vec<NativeHeader>) -> Vec<Header> {
    headers
        .into_iter()
        .map(|header| Header {
            name: header.name,
            value: header.value,
        })
        .collect()
}

dekopon_core::wit_codes!(NativeErrorCode => ErrorCode {
    InvalidMethod, InvalidUri, InvalidHeader, RequestTooLarge, Denied, HostCallLimit, Dns,
    Connect, Tls, Timeout, Protocol, ResponseTooLarge, Internal,
});

pub(crate) fn map_error(error: NativeHttpError) -> HttpError {
    HttpError {
        code: error.code.into(),
        message: error.message,
    }
}
