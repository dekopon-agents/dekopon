use std::{
    collections::BTreeMap,
    fmt::Display,
    time::{SystemTime, UNIX_EPOCH},
};

use dekopon_capability::SecretUseGrant;
use dekopon_core::{SecretBytes, SecretSinkKind};
use reqwest::header::HeaderValue;

use super::{
    BoundCredential, ConfigurationError, ErrorCode, HttpError, PreparedRequest, http_error,
    is_vm_exec, secret_allows_request,
};

pub(super) const VM_PRECONDITION_HEADER: &str = "x-dekopon-vm-precondition";

#[derive(Clone)]
pub struct VmLogin {
    pub name: String,
    pub grant: SecretUseGrant,
    pub expires_at: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq, PartialOrd, Ord)]
pub enum VmLoginRefusal {
    #[error("login expired before exec (retryable=true)")]
    Expired,
    #[error("exec outside login binding (retryable=false)")]
    Outside,
}

impl VmLogin {
    pub fn check_expiry(&self, now: u64) -> Result<(), VmLoginRefusal> {
        if now >= self.expires_at {
            return Err(VmLoginRefusal::Expired);
        }
        Ok(())
    }
}

pub fn vm_login_message<'a, P: Display>(
    problems: &BTreeMap<P, Vec<usize>>,
    name: impl Fn(&P, usize) -> Option<&'a str>,
    budget: usize,
) -> String {
    let render = |by_position: bool| {
        problems
            .iter()
            .map(|(problem, positions)| {
                if positions.is_empty() {
                    return problem.to_string();
                }
                if by_position {
                    let ranges = positions
                        .chunk_by(|a, b| *b == *a + 1)
                        .map(|run| {
                            let first = run[0] + 1;
                            if run.len() == 1 {
                                format!("#{first}")
                            } else {
                                format!("#{first}-#{}", first + run.len() - 1)
                            }
                        })
                        .collect::<Vec<_>>();
                    return format!("{problem}: {}", ranges.join(", "));
                }
                let labels = positions
                    .iter()
                    .map(|&index| {
                        name(problem, index)
                            .map_or_else(|| format!("#{}", index + 1), str::to_owned)
                    })
                    .collect::<Vec<_>>();
                format!("{}: {problem}", labels.join(", "))
            })
            .collect::<Vec<_>>()
            .join("; ")
    };
    let message = render(false);
    if message.len() > budget {
        render(true)
    } else {
        message
    }
}

#[derive(Clone)]
pub(super) enum VmPreconditions {
    Ready {
        header: HeaderValue,
        logins: Vec<VmLogin>,
        echoes: Vec<SecretBytes>,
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
        logins: Vec<(VmLogin, SecretBytes)>,
    ) -> Result<Self, ConfigurationError> {
        if self.assertion.is_some()
            || self
                .secret_binding
                .as_ref()
                .is_none_or(|binding| binding.grant.sink != SecretSinkKind::HttpBearer)
            || logins.is_empty()
            || logins.iter().any(|(login, _)| {
                let grant = &login.grant;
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
        let (logins, mut echoes): (Vec<_>, Vec<_>) = logins.into_iter().unzip();
        echoes.push(header);
        self.vm_preconditions = Some(VmPreconditions::Ready {
            header: value,
            logins,
            echoes,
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
                logins,
                echoes,
            }) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|source| http_error(ErrorCode::Internal, source.to_string()))?;
                let exec = is_vm_exec(request);
                let mut problems = BTreeMap::<_, Vec<_>>::new();
                for (index, login) in logins.iter().enumerate() {
                    if let Err(reason) = login.check_expiry(now.as_secs()) {
                        problems.entry(reason).or_default().push(index);
                    }
                    if exec
                        && !secret_allows_request(
                            &login.grant,
                            &request.method,
                            &request.url,
                            &request.host,
                        )
                    {
                        problems
                            .entry(VmLoginRefusal::Outside)
                            .or_default()
                            .push(index);
                    }
                }
                if !problems.is_empty() {
                    let message = vm_login_message(
                        &problems,
                        |_, index| Some(&logins[index].name),
                        super::MAX_ERROR_MESSAGE_BYTES,
                    );
                    return Err(http_error(ErrorCode::Denied, message));
                }
                if !exec {
                    return Ok(());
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
