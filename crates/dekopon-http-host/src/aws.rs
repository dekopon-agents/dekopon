use std::time::SystemTime;

use aws_credential_types::Credentials;
use aws_sigv4::{
    http_request::{
        PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
        UriPathNormalizationMode, sign,
    },
    sign::v4,
};
use dekopon_core::SecretBytes;
use reqwest::header::{HeaderName, HeaderValue};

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

impl Scope {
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
        let (instructions, signature) =
            tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                let signable = SignableRequest::new(
                    request.method.as_str(),
                    request.url.as_str(),
                    headers.into_iter(),
                    SignableBody::Bytes(&request.body),
                )?;
                sign(signable, &params)
            })
            .map_err(|error| {
                http_error(
                    ErrorCode::Internal,
                    format!("AWS request signing failed: {error}"),
                )
            })?
            .into_parts();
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
        for (path, range, signature) in [
            (
                "/test.txt",
                Some("bytes=0-9"),
                "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
            ),
            (
                "/?lifecycle",
                None,
                "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
            ),
        ] {
            let mut request = PreparedRequest {
                method: Method::GET,
                url: format!("https://{host}{path}").parse().unwrap(),
                headers: HeaderMap::new(),
                body: vec![],
                host: host.into(),
                authority: host.into(),
                addresses: vec![],
                request_bytes: 0,
            };
            if let Some(range) = range {
                request
                    .headers
                    .insert(RANGE, HeaderValue::from_static(range));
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
