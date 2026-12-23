use std::sync::Arc;
use std::time::Duration;

use dekopon_agent::attachment::ThreadAssetImport;
use dekopon_broker_protocol::{ChatTransportKind, Conversation};
use dekopon_process::{CancelSignal, TreeContext};
use dekopon_shell::{CapabilityCallResult, Streams};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::runtime::Handle;

use crate::asset::SessionAssets;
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
            Some(Ok(Ok(None))) => {
                return failure(
                    "the file is unavailable in this Slack thread. Check that the timestamp is the message that carries it, or ask for the file again.",
                );
            }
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
        if asset
            .size
            .is_some_and(|size| size > dekopon_model::asset::MAX_ATTACHMENT_BYTES as u64)
        {
            return failure(
                "Slack attachment exceeds 100 MiB. Ask for a smaller copy or an extract from the original.",
            );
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asset::{AssetAccess, AssetFence, NativeInputs, retention_tests};
    use crate::conversation::ConversationKey;
    use crate::tests::{owned_slack_message, slack, spawn_http_mock};
    use dekopon_agent::attachment::{ChatAssetSource as _, TextReader};

    const FILE: &str = "F0199";
    const POSTED: &str = "1700000000.000002";

    async fn import(size: u64) -> (CapabilityCallResult, Vec<String>) {
        let mock = spawn_http_mock(move |_, _| {
            json!({"ok": true, "messages": [{
                "ts": POSTED,
                "thread_ts": "1700000000.000001",
                "files": [{
                    "id": FILE,
                    "name": "photo.png",
                    "mimetype": "image/png",
                    "size": size,
                    "url_private_download": "https://files.slack.com/files-pri/team-file/photo.png"
                }]
            }]})
        });
        let access = AssetAccess::persistent(
            ConversationKey::private(
                &"reviewer".parse().unwrap(),
                "slack",
                "import",
                &"drn:tel:number::15550000001".parse().unwrap(),
            ),
            1,
            Arc::new(AssetFence::new()),
        );
        let transport = slack(&mock.base);
        let assets = Arc::new(SessionAssets::new(
            retention_tests::store(1 << 30),
            access,
            crate::transport::ChatTransport::asset_fetcher(&transport),
            Handle::current(),
            NativeInputs::ALL,
        ));
        let driver = crate::transport::ChatTransport::driver(&transport);
        let importer =
            ThreadAssets::for_turn(&owned_slack_message("import it", false), &driver, &assets)
                .unwrap();
        let result = tokio::task::spawn_blocking(move || {
            let (output, _reader) = Streams::socket_pair().unwrap();
            importer.import(
                &json!({"message_ts": POSTED, "file_id": FILE}),
                Streams {
                    stdin: None,
                    stdout: output.into(),
                },
                &TreeContext::new(
                    dekopon_process::Limits::default(),
                    dekopon_process::CallBudget::new(1),
                    dekopon_test_support::shell_threads(),
                ),
                &CancelSignal::never(),
            )
        })
        .await
        .unwrap();
        (result, assets.list(TextReader::Absent).collect())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thread_picture_imports_up_to_the_document_limit() {
        let limit = dekopon_model::asset::MAX_ATTACHMENT_BYTES as u64;
        let (result, listed) = import(limit).await;
        assert_eq!(result, CapabilityCallResult::Succeeded);
        assert_eq!(
            listed,
            [
                "chat-asset:1 — photo.png (image/png, 100.0 MB) — too large to look at (over 8.0 MB); a command can take it as chat-asset:1"
            ]
        );
        let (result, listed) = import(limit + 1).await;
        assert_eq!(
            result,
            failure(
                "Slack attachment exceeds 100 MiB. Ask for a smaller copy or an extract from the original."
            )
        );
        assert!(listed.is_empty());
    }
}
