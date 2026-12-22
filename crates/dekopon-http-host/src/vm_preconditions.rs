use std::time::{SystemTime, UNIX_EPOCH};

use dekopon_capability::SecretUseGrant;
use dekopon_core::{SecretBytes, SecretSinkKind};
use reqwest::header::HeaderValue;

use super::{
    BoundCredential, ConfigurationError, ErrorCode, HttpError, PreparedRequest, http_error,
    is_vm_exec, secret_allows_request,
};

pub(super) const VM_PRECONDITION_HEADER: &str = "x-dekopon-vm-precondition";

#[derive(Clone)]
pub(super) enum VmPreconditions {
    Ready {
        header: HeaderValue,
        grants: Vec<SecretUseGrant>,
        echoes: Vec<SecretBytes>,
        expires_at: u64,
    },
    Sent(Vec<SecretBytes>),
}

impl VmPreconditions {
    pub(super) fn echo_values(&self) -> &[SecretBytes] {
        match self {
            Self::Ready { .. } => &[],
            Self::Sent(values) => values,
        }
    }
}

impl BoundCredential {
    pub fn with_vm_preconditions(
        mut self,
        header: SecretBytes,
        logins: Vec<(SecretUseGrant, SecretBytes)>,
        expires_at: u64,
    ) -> Result<Self, ConfigurationError> {
        if self.assertion.is_some()
            || self
                .secret_binding
                .as_ref()
                .is_none_or(|binding| binding.grant.sink != SecretSinkKind::HttpBearer)
            || logins.is_empty()
            || logins.iter().any(|(grant, _)| {
                grant.sink != SecretSinkKind::VmPrecondition
                    || grant.allow_query
                    || grant.max_injections != 1
            })
        {
            return Err(ConfigurationError::InvalidCredential {
                reason: "VM preconditions require a runner bearer and one-shot login grants",
            });
        }
        let mut value = HeaderValue::from_bytes(header.expose()).map_err(|source| {
            dekopon_core::error_event!(event: "vm_precondition_header_failed", class: "invalid-header", error: &source);
            ConfigurationError::InvalidCredential { reason: "invalid VM precondition header" }
        })?;
        value.set_sensitive(true);
        let (grants, mut echoes): (Vec<_>, Vec<_>) = logins.into_iter().unzip();
        echoes.push(header);
        self.vm_preconditions = Some(VmPreconditions::Ready {
            header: value,
            grants,
            echoes,
            expires_at,
        });
        Ok(self)
    }

    pub(super) fn inject_preconditions(
        &mut self,
        request: &mut PreparedRequest,
    ) -> Result<(), HttpError> {
        match &mut self.vm_preconditions {
            None => {}
            Some(VmPreconditions::Sent(_)) => self.vm_preconditions = None,
            Some(VmPreconditions::Ready {
                header,
                grants,
                echoes,
                expires_at,
            }) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|source| http_error(ErrorCode::Internal, source.to_string()))?;
                if now.as_secs() >= *expires_at {
                    return Err(http_error(
                        ErrorCode::Protocol,
                        "VM login expired before exec. Retry with fresh logins",
                    ));
                }
                if !is_vm_exec(request) {
                    return Ok(());
                }
                if grants
                    .iter()
                    .any(|grant| !secret_allows_request(grant, request))
                {
                    return Err(http_error(
                        ErrorCode::Denied,
                        "exec is outside the VM login bindings",
                    ));
                }
                request
                    .headers
                    .insert(VM_PRECONDITION_HEADER, header.clone());
                self.vm_preconditions = Some(VmPreconditions::Sent(std::mem::take(echoes)));
            }
        }
        Ok(())
    }
}
