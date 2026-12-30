use std::{borrow::Cow, time::SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::{
    http_request::{
        PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
        UriPathNormalizationMode, sign,
    },
    sign::v4,
};
use dekopon_broker_protocol::aws::{AwsHeaders, AwsRefusal, AwsTarget};
use dekopon_core::{Redacted, SecretBytes};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{
    Url,
    header::{HeaderName, HeaderValue},
};

use super::{
    AssertionScope, ConfigurationError, ErrorCode, HttpError, PreparedRequest, http_error,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Scope {
    service: String,
    region: String,
}

impl AssertionScope {
    pub fn aws(service: &str, region: &str) -> Result<Self, ConfigurationError> {
        for field in [service, region] {
            if field.is_empty()
                || !field
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return Err(ConfigurationError::InvalidCredential {
                    reason: "awsSigV4 requires service and region names made of letters, digits and hyphens",
                });
            }
        }
        Ok(Self {
            may_write: true,
            aws: Some(Scope {
                service: service.to_ascii_lowercase(),
                region: region.to_ascii_lowercase(),
            }),
        })
    }
}

pub(super) const EXTRA_HEADERS: &[&str] =
    &["x-amz-date", "x-amz-security-token", "x-amz-content-sha256"];

pub(super) fn signing_header(name: &HeaderName) -> bool {
    EXTRA_HEADERS.contains(&name.as_str())
        || matches!(
            name.as_str(),
            "x-amz-signature"
                | "x-amz-credential"
                | "x-amz-signedheaders"
                | "x-amz-algorithm"
                | "x-amz-expires"
                | "x-amz-region-set"
        )
}

pub(super) fn sign_post(
    target: &AwsTarget,
    sha256: [u8; 32],
    credentials: Credentials,
) -> Result<AwsHeaders, AwsRefusal> {
    let scope = Scope {
        service: target.service.clone(),
        region: target.region.clone(),
    };
    let url = format!("https://{}{}", target.host, target.path);
    let (instructions, _) = scope
        .sign(
            &credentials,
            SystemTime::now(),
            SigningSettings::default(),
            || {
                SignableRequest::new(
                    "POST",
                    &url,
                    [("content-type", "application/json")].into_iter(),
                    SignableBody::Precomputed(dekopon_core::hex(&sha256)),
                )
            },
        )
        .map_err(|error| {
            dekopon_core::warn_event!(event: "broker_aws_signing_failed", class: "signing", error: &error);
            AwsRefusal::Signing
        })?;
    let headers = instructions.into_parts().0;
    let get = |name| {
        headers
            .iter()
            .find(|h| h.name() == name)
            .map(|h| h.value().to_owned())
            .ok_or(AwsRefusal::Signing)
    };
    Ok(AwsHeaders {
        authorization: Redacted::new(get("authorization")?),
        session: Redacted::new(get("x-amz-security-token")?),
        date: get("x-amz-date")?,
    })
}

impl Scope {
    pub(super) fn wire_url(&self, url: &Url) -> Option<Url> {
        // The raw path guard has already rejected ambiguous escapes.
        const ENCODE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'.')
            .remove(b'_')
            .remove(b'~')
            .remove(b'/')
            .remove(b'%');
        if self.service != "s3" {
            return None;
        }
        let path: Cow<'_, str> = utf8_percent_encode(url.path(), ENCODE).into();
        let Cow::Owned(path) = path else {
            return None;
        };
        let mut wire = url.clone();
        wire.set_path(&path);
        Some(wire)
    }

    fn sign<'a>(
        &self,
        credentials: &Credentials,
        time: SystemTime,
        settings: SigningSettings,
        request: impl FnOnce() -> Result<SignableRequest<'a>, aws_sigv4::http_request::SigningError>,
    ) -> Result<(aws_sigv4::http_request::SigningInstructions, String), HttpError> {
        let identity = credentials.clone().into();
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.region)
            .name(&self.service)
            .time(time)
            .settings(settings)
            .build()
            .map_err(|error| {
                http_error(
                    ErrorCode::Internal,
                    format!("AWS signing parameters: {error}"),
                )
            })?
            .into();
        // The canonical request in signer traces includes credential-bearing headers.
        Ok(
            tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                let signable = request()?;
                sign(signable, &params)
            })
            .map_err(|error| {
                http_error(
                    ErrorCode::Internal,
                    format!("AWS request signing failed: {error}"),
                )
            })?
            .into_parts(),
        )
    }

    pub(super) fn inject(
        &self,
        request: &mut PreparedRequest,
        credentials: Credentials,
        echoes: &mut Vec<SecretBytes>,
        time: SystemTime,
    ) -> Result<(), HttpError> {
        let mut settings = SigningSettings::default();
        settings.excluded_headers = None;
        if self.service == "s3" {
            settings.percent_encoding_mode = PercentEncodingMode::Single;
            settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
            settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        }
        let headers = request
            .headers
            .iter()
            .map(|(name, value)| {
                std::str::from_utf8(value.as_bytes()).map(|text| (name.as_str(), text))
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                http_error(
                    ErrorCode::InvalidHeader,
                    format!("awsSigV4 requires UTF-8 headers: {error}"),
                )
            })?;
        let (instructions, signature) = self.sign(&credentials, time, settings, || {
            SignableRequest::new(
                request.method.as_str(),
                request.url.as_str(),
                headers.into_iter(),
                SignableBody::Bytes(&request.body),
            )
        })?;
        for header in instructions.into_parts().0 {
            let mut value = HeaderValue::from_str(header.value()).map_err(|error| {
                http_error(ErrorCode::Internal, format!("AWS signing header: {error}"))
            })?;
            value.set_sensitive(true);
            request.headers.insert(header.name(), value);
        }
        echoes.extend(
            [
                credentials.access_key_id(),
                credentials.secret_access_key(),
                &signature,
            ]
            .into_iter()
            .chain(credentials.session_token())
            .map(|value| SecretBytes::new(value.as_bytes().to_vec())),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::{
        Method,
        header::{AUTHORIZATION, HeaderMap, RANGE},
    };

    #[test]
    fn published_s3_get_object_and_lifecycle_signatures_match() {
        let scope = Scope {
            service: "s3".into(),
            region: "us-east-1".into(),
        };
        let host = "examplebucket.s3.amazonaws.com";
        let time = humantime::parse_rfc3339("2013-05-24T00:00:00Z").unwrap();
        let example = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
            None,
            "example",
        );
        for (method, path, headers, body, signature) in [
            (
                Method::GET,
                "/test.txt",
                vec![(RANGE, "bytes=0-9")],
                "",
                "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
            ),
            (
                Method::GET,
                "/?lifecycle",
                vec![],
                "",
                "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
            ),
            (
                Method::PUT,
                "/test$file.text",
                vec![
                    (reqwest::header::DATE, "Fri, 24 May 2013 00:00:00 GMT"),
                    (
                        HeaderName::from_static("x-amz-storage-class"),
                        "REDUCED_REDUNDANCY",
                    ),
                ],
                "Welcome to Amazon S3.",
                "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
            ),
        ] {
            let mut request = PreparedRequest {
                method,
                url: format!("https://{host}{path}").parse().unwrap(),
                headers: HeaderMap::new(),
                body: body.as_bytes().to_vec(),
                host: host.into(),
                authority: host.into(),
                addresses: vec![],
                request_bytes: 0,
            };
            for (name, value) in headers {
                request
                    .headers
                    .insert(name, HeaderValue::from_static(value));
            }
            if let Some(wire) = scope.wire_url(&request.url) {
                request.url = wire;
            }
            scope
                .inject(&mut request, example.clone(), &mut vec![], time)
                .unwrap();
            let auth = &request.headers[AUTHORIZATION];
            assert_eq!(
                auth.to_str().unwrap().split_once("Signature=").unwrap().1,
                signature
            );
            assert!(auth.is_sensitive());
        }
    }
}
