use std::sync::Arc;
use std::time::Duration;

use dekopon_agent::attachment::{ImportReach, OtherThreads, ThreadAssetImport};
use dekopon_broker_protocol::{ChatTransportKind, Conversation};
use dekopon_process::{CancelSignal, TreeContext};
use dekopon_shell::{CapabilityCallResult, Streams};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::runtime::Handle;

use crate::asset::SessionAssets;
use crate::transport::{
    ChatDriver, InboundMessage, TransportError, deadline::within, slack::canonical_timestamp,
};

pub(super) struct ThreadAssets {
    driver: Arc<dyn ChatDriver>,
    conversation: Conversation,
    assets: Arc<SessionAssets>,
    runtime: Handle,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    thread_ts: Option<String>,
    message_ts: String,
    file_id: String,
}

enum Place {
    CurrentThread(OtherThreads),
    Thread(String),
}

impl Place {
    fn missing(&self) -> CapabilityCallResult {
        match self {
            Self::CurrentThread(other) => not_in_this_thread(
                "the file is unavailable in this Slack thread. Check that the timestamp is the message that carries it, or ask for the file again.",
                *other,
            ),
            Self::Thread(root) => failure(&format!(
                "the file is unavailable in thread {root} of this conversation. Check that {root} is the first message of its thread and that the other timestamp is the message that carries the file, or ask for the file again."
            )),
        }
    }
}

fn not_in_this_thread(refusal: &str, other: OtherThreads) -> CapabilityCallResult {
    match other {
        OtherThreads::Granted => failure(&format!(
            "{refusal} If it is in another thread of this conversation, add --thread ROOT"
        )),
        OtherThreads::NotGranted => failure(refusal),
    }
}

impl ThreadAssets {
    pub(super) fn for_turn(
        message: &InboundMessage,
        driver: &Arc<dyn ChatDriver>,
        assets: &Arc<SessionAssets>,
    ) -> Option<Arc<dyn ThreadAssetImport>> {
        (message.transport_kind == ChatTransportKind::Slack).then(|| {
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
        reach: ImportReach,
        input: &Value,
        stdout: Streams,
        tree: &TreeContext,
        cancel: &CancelSignal,
    ) -> CapabilityCallResult {
        let Import {
            thread_ts,
            message_ts,
            file_id,
        } = match Import::deserialize(input) {
            Ok(import) => import,
            Err(error) => {
                return failure(&format!("invalid Slack attachment coordinates: {error}"));
            }
        };
        let place = match (reach, thread_ts) {
            (ImportReach::CurrentThread(other), None) => Place::CurrentThread(other),
            (ImportReach::NamedThread, Some(root)) => Place::Thread(root),
            (ImportReach::CurrentThread(_), Some(_)) => {
                return failure(
                    "invalid Slack attachment coordinates: this import takes no thread_ts",
                );
            }
            (ImportReach::NamedThread, None) => {
                return failure("invalid Slack attachment coordinates: missing field `thread_ts`");
            }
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
        let mut conversation = self.conversation.clone();
        match &place {
            Place::CurrentThread(other) => {
                if conversation.thread.is_none() {
                    return not_in_this_thread(
                        "the current message is not in a Slack thread.",
                        *other,
                    );
                }
            }
            Place::Thread(root) => {
                if !canonical_timestamp(root) {
                    return failure(&format!(
                        "{root:?} is not a thread's timestamp. ROOT is the timestamp of the thread's first message, such as 1700000000.000001."
                    ));
                }
                conversation.thread = Some(root.clone());
            }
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
                    history.attachment(&conversation, &message_ts, &file_id),
                ) => Some(asset),
            }
        });
        if cancel.is_cancelled() || tree.is_cancelled() || tree.remaining().is_zero() {
            return failure("Slack attachment import was cancelled");
        }
        let asset = match asset {
            Some(Ok(Ok(Some(asset)))) => asset,
            Some(Ok(Ok(None))) => return place.missing(),
            Some(Ok(Err(error))) => {
                if let (Place::Thread(root), TransportError::Service { code }) = (&place, &error)
                    && *code == "thread_not_found"
                {
                    return failure(&format!(
                        "{root} is not a thread in this conversation. ROOT is the timestamp of the thread's first message."
                    ));
                }
                dekopon_core::warn_event!(
                    event: "gateway_slack_attachment_lookup_failed",
                    class: error.category(),
                    error: &error
                );
                const REFUSED: &str = "Slack refused to look the file up";
                if let TransportError::Service { code } = &error
                    && let Some(code) = code.code().filter(|code| *code != "unknown")
                {
                    return failure(&format!("{REFUSED}: {code}"));
                }
                if let TransportError::Request(_) | TransportError::ConnectTimeout = error {
                    return failure("could not reach Slack to look the file up");
                }
                return failure(REFUSED);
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
        lookup(&mock.base).await
    }

    async fn lookup(base: &str) -> (CapabilityCallResult, Vec<String>) {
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
        let transport = slack(base);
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
                ImportReach::CurrentThread(OtherThreads::NotGranted),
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
    async fn a_lookup_refusal_only_repeats_a_known_slack_code_or_http_status() {
        const REFUSED: &str = "Slack refused to look the file up";
        for (status, body, expected) in [
            (
                200,
                json!({"ok":false,"error":"missing_scope"}),
                "Slack refused to look the file up: missing_scope",
            ),
            (
                403,
                json!({}),
                "Slack refused to look the file up: http-403",
            ),
            (200, json!({"ok":false,"error":"new_code"}), REFUSED),
            (
                200,
                json!({"ok":false,"error":"missing_scope\nmade-up-token"}),
                REFUSED,
            ),
            (200, json!({"ok":false}), REFUSED),
            (200, json!({}), REFUSED),
        ] {
            let mock = crate::tests::spawn_raw_http_mock(move |_| {
                (status, "application/json", body.to_string().into_bytes())
            });
            assert_eq!(lookup(&mock.base).await, (failure(expected), vec![]));
            let calls = mock.calls();
            assert_eq!(calls.len(), 1);
            assert!(calls[0].0.starts_with("/api/conversations.replies?"));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unanswered_lookup_says_slack_could_not_be_reached() {
        let base = crate::tests::serve_http(|_, _, _| vec![]);
        assert_eq!(
            lookup(&base).await,
            (failure("could not reach Slack to look the file up"), vec![])
        );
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
