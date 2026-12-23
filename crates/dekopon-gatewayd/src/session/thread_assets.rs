use std::sync::Arc;
use std::time::Duration;

use dekopon_agent::attachment::ThreadAssetImport;
use dekopon_broker_protocol::{ChatTransportKind, Conversation};
use dekopon_process::{CancelSignal, TreeContext};
use dekopon_shell::{CapabilityCallResult, Streams};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::runtime::Handle;

use crate::asset::{SessionAssets, byte_limit};
use crate::transport::{ChatDriver, InboundMessage, deadline::within};

pub(super) struct ThreadAssets {
    driver: Arc<dyn ChatDriver>,
    conversation: Conversation,
    assets: Arc<SessionAssets>,
    runtime: Handle,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    message_ts: String,
    file_id: String,
}

impl ThreadAssets {
    pub(super) fn for_turn(
        message: &InboundMessage,
        driver: &Arc<dyn ChatDriver>,
        assets: &Arc<SessionAssets>,
    ) -> Option<Arc<dyn ThreadAssetImport>> {
        (message.transport_kind == ChatTransportKind::Slack
            && message.conversation.thread.is_some())
        .then(|| {
            Arc::new(Self {
                driver: Arc::clone(driver),
                conversation: message.conversation.clone(),
                assets: Arc::clone(assets),
                runtime: Handle::current(),
            }) as Arc<dyn ThreadAssetImport>
        })
    }
}

impl ThreadAssetImport for ThreadAssets {
    fn import(
        &self,
        input: &Value,
        stdout: Streams,
        tree: &TreeContext,
        cancel: &CancelSignal,
    ) -> CapabilityCallResult {
        let Ok(Import {
            message_ts,
            file_id,
        }) = serde_json::from_value(input.clone())
        else {
            return failure("invalid Slack attachment coordinates");
        };
        if !(2..=32).contains(&file_id.len())
            || !file_id.starts_with('F')
            || !file_id
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            || message_ts.len() > 24
        {
            return failure("invalid Slack attachment coordinates");
        }
        if cancel.is_cancelled() || tree.is_cancelled() || tree.remaining().is_zero() {
            return failure("Slack attachment import was cancelled");
        }
        let Some(history) = self.driver.history() else {
            return failure("Slack thread history is unavailable");
        };
        let asset = self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = cancel.cancelled() => None,
                asset = within(
                    tree.remaining().min(Duration::from_secs(5)),
                    history.attachment(&self.conversation, &message_ts, &file_id),
                ) => Some(asset),
            }
        });
        if cancel.is_cancelled() || tree.is_cancelled() || tree.remaining().is_zero() {
            return failure("Slack attachment import was cancelled");
        }
        let asset = match asset {
            Some(Ok(Ok(Some(asset)))) => asset,
            Some(Ok(Ok(None))) => return failure("the file is unavailable in this Slack thread"),
            Some(Ok(Err(error))) => {
                dekopon_core::warn_event!(
                    event: "gateway_slack_attachment_lookup_failed",
                    class: error.category(),
                    error: &error
                );
                return failure("Slack attachment lookup failed");
            }
            Some(Err(_)) => return failure("Slack attachment lookup timed out"),
            None => return failure("Slack attachment import was cancelled"),
        };
        let limit = byte_limit(&asset.mime, asset.source.as_ref());
        if asset.size.is_some_and(|size| size > limit) {
            return failure(&format!(
                "Slack attachment exceeds {} MiB",
                limit / (1024 * 1024)
            ));
        }
        let Some(id) = self.assets.register_thread_attachment(asset) else {
            return failure("the conversation closed before the attachment could be registered");
        };
        stdout.reply(&json!({ "asset": format!("chat-asset:{id}") }))
    }
}

fn failure(message: &str) -> CapabilityCallResult {
    CapabilityCallResult::Failed {
        error: message.to_owned(),
        detail: None,
    }
}
