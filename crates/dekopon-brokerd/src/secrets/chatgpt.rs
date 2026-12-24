use std::{path::Path, sync::Arc};

use dekopon_broker::{LoginFailure, PushedToken, SecretMaterial, TokenTarget};
use dekopon_core::{FileTier, SecretDrn, error_chain, read_trusted_file};
use dekopon_model_auth::chatgpt::{
    ChatGptAuthStatus, ChatGptError, CredentialFile, RefreshClient, RefreshOutcome,
    ResolvedCredential,
};
use sha2::{Digest as _, Sha256};
use tracing::Instrument as _;

use super::{REAUTHORIZATION_CODES, REFRESH_TIMEOUT, RefreshError};
use crate::socket;

const HARD_MAX_CHATGPT_AUTH_BYTES: usize = 64 * 1024;
const CHATGPT_BACKEND_HOST: &str = "chatgpt.com";

pub(crate) struct ChatGptSubscription {
    drn: SecretDrn,
    credential: Arc<CredentialFile>,
    auth_digest: [u8; 32],
    status: ChatGptAuthStatus,
    refresh: RefreshClient,
}

impl std::fmt::Debug for ChatGptSubscription {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ChatGptSubscription")
            .field("drn", &self.drn)
            .finish_non_exhaustive()
    }
}

impl ChatGptSubscription {
    pub(crate) fn open(
        drn: &SecretDrn,
        auth_file: &Path,
        expected_uid: u32,
    ) -> Result<Self, String> {
        let bytes = read_trusted_file(
            auth_file,
            expected_uid,
            FileTier::Private,
            HARD_MAX_CHATGPT_AUTH_BYTES,
        );
        #[cfg(test)]
        crate::private_read_witness::record(auth_file, &bytes);
        let bytes = bytes.map_err(|source| {
            format!(
                "{drn} authFile {} is not trusted input ({}): {}",
                auth_file.display(),
                source.category(),
                error_chain(&source)
            )
        })?;
        let auth_digest = Sha256::digest(&bytes).into();
        // The auth-file parent must be writable, since a read-only parent would leave a
        // rotated-but-unsaved retired token on disk for reuse.
        socket::validate_private_parent(auth_file, expected_uid).map_err(|source| {
            format!(
                "{drn} authFile {} needs an owner-only parent directory: {}",
                auth_file.display(),
                error_chain(&source)
            )
        })?;
        let parent = auth_file.parent().ok_or_else(|| {
            format!(
                "{drn} authFile {} has no parent directory",
                auth_file.display()
            )
        })?;
        if !parent_is_owner_writable(parent) {
            return Err(format!(
                "{drn} authFile {} has a parent directory the broker cannot write; a rotated \
                 credential is persisted by renaming a sibling temporary file over the target",
                auth_file.display()
            ));
        }
        let credential = CredentialFile::from_document(auth_file, &bytes).map_err(|source| {
            format!(
                "{drn} authFile {} is not a Dekopon ChatGPT credential: {}",
                auth_file.display(),
                error_chain(&source)
            )
        })?;
        let status = credential.status().map_err(|source| {
            format!(
                "{drn} authFile {} could not be inspected: {}",
                auth_file.display(),
                error_chain(&source)
            )
        })?;
        let client = dekopon_model::egress_client(REFRESH_TIMEOUT, &[]).map_err(|source| {
            format!("{drn} could not build the ChatGPT refresh client: {source}")
        })?;
        let refresh = RefreshClient::new(client, REFRESH_TIMEOUT);
        Ok(Self {
            drn: drn.clone(),
            credential: Arc::new(credential),
            auth_digest,
            status,
            refresh,
        })
    }

    #[cfg(test)]
    pub(super) fn open_at_local_endpoints(
        drn: &SecretDrn,
        auth_file: &Path,
        expected_uid: u32,
        base: &str,
    ) -> Result<Self, String> {
        let opened = Self::open(drn, auth_file, expected_uid)?;
        let bytes = std::fs::read(auth_file).map_err(|source| source.to_string())?;
        let credential = CredentialFile::from_document_at_local_endpoints(auth_file, &bytes, base)
            .map_err(|source| source.to_string())?;
        Ok(Self {
            credential: Arc::new(credential),
            ..opened
        })
    }

    pub(super) fn auth_digest(&self) -> &[u8; 32] {
        &self.auth_digest
    }

    pub(super) fn same_generation(&self, previous: &Self) -> bool {
        self.auth_digest == previous.auth_digest && self.status.path == previous.status.path
    }

    pub(super) fn log_loaded(&self) {
        tracing::info!(
            event = "broker_chatgpt_credential_loaded",
            credential = %self.drn,
            path = %self.status.path.display(),
            expires_at = self.status.expires_at,
            expired = self.status.expired,
            "broker.chatgpt.credential.loaded"
        );
    }

    pub(crate) fn file(&self) -> Arc<CredentialFile> {
        Arc::clone(&self.credential)
    }

    pub(crate) async fn resolve(&self) -> Result<SecretMaterial, RefreshError> {
        let resolved = self.current().await?;
        Ok(
            SecretMaterial::new(resolved.access.expose().as_bytes().to_vec())
                .with_chatgpt_account(dekopon_core::Redacted::new(resolved.account_id)),
        )
    }

    pub(crate) async fn pushed_token(&self) -> Result<PushedToken, RefreshError> {
        let resolved = self.current().await?;
        Ok(PushedToken {
            token: resolved.access,
            on: vec![TokenTarget::Bearer {
                host: CHATGPT_BACKEND_HOST.to_owned(),
                paths: None,
            }],
        })
    }

    async fn current(&self) -> Result<ResolvedCredential, RefreshError> {
        let span = tracing::info_span!(
            target: "credential",
            "broker.credential.refresh",
            credential = %self.drn,
            trigger = "use",
            secret.source.kind = "chatgpt-subscription",
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        let resolved = match self
            .credential
            .current(&self.refresh)
            .instrument(span.clone())
            .await
        {
            Ok(resolved) => resolved,
            Err(source) => {
                span.record("outcome", "failed");
                span.record("otel.status_code", "error");
                return Err(self.classify(&source));
            }
        };
        span.record(
            "outcome",
            resolved.refresh.map_or("current", RefreshOutcome::label),
        );
        Ok(resolved)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "ChatGptError is foreign; every variant not named is a permanent local fault"
    )]
    fn classify(&self, error: &ChatGptError) -> RefreshError {
        let (category, transient) = match error {
            ChatGptError::TokenRefused { status, code, .. } => {
                if code
                    .as_deref()
                    .is_some_and(|code| REAUTHORIZATION_CODES.contains(&code))
                {
                    ("reauthorization-required", None)
                } else if (500..600).contains(status) {
                    ("token-endpoint-unavailable", Some(LoginFailure::Unanswered))
                } else {
                    ("token-endpoint-rejected", Some(LoginFailure::Refused))
                }
            }
            ChatGptError::RefreshTask(_) => ("refresh-task", Some(LoginFailure::Permanent)),
            ChatGptError::Request(_) => ("transport", Some(LoginFailure::Unanswered)),
            ChatGptError::Protocol(_) => ("token-endpoint-protocol", Some(LoginFailure::Permanent)),
            _ => ("credential-unusable", None),
        };
        if let Some(failure) = transient {
            dekopon_core::warn_event!(
                event: "broker_chatgpt_credential_refresh_failed",
                class: category,
                error: error,
                credential = %self.drn
            );
            RefreshError::Unavailable { category, failure }
        } else {
            dekopon_core::error_event!(
                event: "broker_chatgpt_credential_reauth_required",
                class: category,
                error: error,
                credential = %self.drn,
                path = %self.credential.path().display(),
                remedy = "dekopon-gatewayd auth chatgpt login --auth-file"
            );
            RefreshError::ReauthorizationRequired
        }
    }
}

fn parent_is_owner_writable(parent: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    std::fs::symlink_metadata(parent)
        .is_ok_and(|metadata| metadata.permissions().mode() & 0o200 != 0)
}
