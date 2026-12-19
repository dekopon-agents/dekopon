use std::sync::Arc;

use dekopon_agent::attachment::{MessageError, ReplyAttachments};
use dekopon_process::CancelSignal;

use crate::transport::{ChatDriver, ReplyTarget};

pub(super) fn offer(
    attachments: ReplyAttachments,
    driver: &Arc<dyn ChatDriver>,
    target: ReplyTarget,
    stop: CancelSignal,
) -> ReplyAttachments {
    let driver = Arc::clone(driver);
    let runtime = tokio::runtime::Handle::current();
    attachments.with_messages(Box::new(move |action, tree| {
        let slack = driver.slack().ok_or(MessageError::Unavailable)?;
        runtime.block_on(async {
            tokio::select! {
                biased;
                result = slack.act_on_message(&target, action) => result,
                () = stop.cancelled() => Err(MessageError::Unclear { cause: "cancelled" }),
                () = tree.cancelled() => Err(MessageError::Unclear { cause: "cancelled" }),
                () = tokio::time::sleep(tree.remaining()) => {
                    Err(MessageError::Unclear { cause: "deadline" })
                }
            }
        })
    }))
}
