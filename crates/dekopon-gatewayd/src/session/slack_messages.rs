use std::sync::Arc;

use dekopon_agent::attachment::{MessageError, ReplyAttachments};
use dekopon_process::CancelSignal;

use crate::transport::{ChatDriver, deadline::within, slack::PostTurn};

pub(super) fn offer(
    attachments: ReplyAttachments,
    driver: &Arc<dyn ChatDriver>,
    turn: PostTurn,
    stop: CancelSignal,
) -> ReplyAttachments {
    let driver = Arc::clone(driver);
    let runtime = tokio::runtime::Handle::current();
    attachments.with_messages(Box::new(move |action, tree| {
        let slack = driver.slack().ok_or(MessageError::Unavailable)?;
        runtime.block_on(async {
            let context = slack
                .post_context(&turn, &stop, tree)
                .await
                .map_err(|_reported| MessageError::Stopped)?;
            tokio::select! {
                biased;
                result = within(tree.remaining(), slack.act_on_message(&context, action)) => {
                    result.unwrap_or(Err(MessageError::Unclear { cause: "deadline" }))
                }
                () = stop.cancelled() => Err(MessageError::Unclear { cause: "cancelled" }),
                () = tree.cancelled() => Err(MessageError::Unclear { cause: "cancelled" }),
            }
        })
    }))
}
