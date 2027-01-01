use super::{Chat, Delivery, ProgressPolicy, UndeliveredAnswer, chat::CALL_DEADLINE};
use crate::transport::{
    MAX_OUTBOUND_TEXT_BYTES, OutboundReply, ReplyTarget, TransportError,
    deadline::within,
    receipt::{Attempt, Receipt},
    slack::{PostTurn, Sent},
};
use dekopon_agent::attachment::{
    AttachmentReference, PostError, PostReport, PostService, ReplyAttachments,
};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
#[derive(Default)]
pub(super) struct Posts {
    receipts: Vec<PostReceipt>,
    sending: usize,
}

enum PostReceipt {
    Confirmed { text: String, owed: Option<String> },
    Unclear,
}

impl Chat {
    pub fn has_posts(&self) -> bool {
        !self.posts.lock().receipts.is_empty()
    }

    // Cancellation can reach the renderer before the sending thread records whether dispatch began.
    pub async fn posted_since(&self, count: usize) -> bool {
        let deadline = Instant::now() + CALL_DEADLINE;
        loop {
            let changed = {
                let posts = self.posts.lock();
                if posts.receipts.len() > count {
                    return true;
                }
                if posts.sending == 0 {
                    return false;
                }
                self.changed.notified()
            };
            let receipt = dekopon_concurrency::wait("progress.post_receipt", changed);
            if let Err(error) = tokio::time::timeout_at(deadline, receipt).await {
                tracing::debug!(
                    name: "gateway.post.receipt.timeout",
                    %error,
                    "gateway.post.receipt.timeout"
                );
                return true;
            }
        }
    }

    pub fn post_count(&self) -> usize {
        self.posts.lock().receipts.len()
    }
    fn record_post(
        &self,
        text: &str,
        files: &[AttachmentReference],
        receipt: &mut Receipt,
    ) -> Vec<Attempt> {
        let attempts = receipt.files();
        if receipt.has_confirmed() {
            let mut delivered = text.to_owned();
            delivered.truncate(receipt.confirmed());
            for (file, attempt) in files.iter().zip(&attempts) {
                if *attempt == Attempt::Confirmed {
                    delivered.push_str(&format!("\n[attached {file}]"));
                }
            }
            let owed = receipt.take_files_line();
            self.posts.lock().receipts.push(PostReceipt::Confirmed {
                text: delivered,
                owed,
            });
        } else if receipt.may_have_landed() {
            self.posts.lock().receipts.push(PostReceipt::Unclear);
        }
        attempts
    }
}
impl ProgressPolicy {
    pub(crate) fn with_posts(
        &self,
        service: PostService,
        attachments: ReplyAttachments,
        turn: Option<PostTurn>,
        stop: dekopon_process::CancelSignal,
    ) -> ReplyAttachments {
        let chat = Arc::clone(&self.chat);
        let runtime = tokio::runtime::Handle::current();
        let fits = chat.inputs.reply.fits_one_message();
        let send = move |text: &str,
                         images: Vec<dekopon_agent::attachment::GeneratedImage>,
                         tree: &dekopon_process::TreeContext| {
            if !chat.running()
                || stop.is_cancelled()
                || tree.is_cancelled()
                || tree.remaining().is_zero()
            {
                return PostError::Stopped.into();
            }
            let driver = chat.inputs.driver.as_ref();
            let target = &chat.inputs.reply;
            let files: Vec<_> = images
                .iter()
                .enumerate()
                .map(|(i, image)| image.attachment_reference(i))
                .collect();
            let reply = OutboundReply::with_images(text.to_owned(), images);
            if service != PostService::Slack {
                let mut receipt = Receipt::of(&reply);
                chat.posts.lock().sending += 1;
                let outcome = runtime.block_on(async {
                    let result = tokio::select! {
                        biased;
                        () = stop.cancelled() => None,
                        () = tree.cancelled() => None,
                        result = within(tree.remaining(), driver.send(target, reply, &mut receipt)) => Some(result),
                    };
                    let error = match result {
                        Some(Ok(Ok(()))) => return Ok(()),
                        Some(Ok(Err(error))) => post_failure(error, target, &receipt),
                        Some(Err(_elapsed)) if receipt.may_have_landed() => {
                            return Err(PostError::Unconfirmed { cause: "deadline".to_owned() });
                        }
                        Some(Err(_elapsed)) => return Err(PostError::DeadlineBeforeDelivery),
                        None if receipt.may_have_landed() => return Err(PostError::Interrupted),
                        None => return Err(PostError::Stopped),
                    };
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => {}
                        () = tree.cancelled() => {}
                        _ = within(tree.remaining(), async {
                            if let Some(line) = receipt.take_files_line() {
                                Delivery::send(driver, target, OutboundReply::text(line)).await;
                            }
                        }) => {}
                    }
                    Err(error)
                });
                let files = chat.record_post(text, &files, &mut receipt);
                chat.posts.lock().sending -= 1;
                if !chat.running() {
                    chat.changed.notify_waiters();
                }
                return PostReport {
                    messages: Vec::new(),
                    rate_limit_wait: Duration::ZERO,
                    rest: receipt.rest(),
                    files,
                    outcome,
                };
            }
            let (Some(slack), Some(turn)) = (driver.slack(), &turn) else {
                return PostError::Unavailable.into();
            };
            let Ok(context) = runtime.block_on(slack.post_context(turn, &stop, tree)) else {
                return PostError::Stopped.into();
            };
            let mut receipt = Receipt::default();
            let mut sent = Sent::new(&mut receipt);
            let outcome = runtime.block_on(async {
                tokio::select! {
                    biased;
                    result = within(
                        tree.remaining(),
                        slack.post_now(&context, reply, &stop, &mut sent),
                    ) => {
                        result.unwrap_or(Err(PostError::Unclear {
                            cause: "deadline",
                        }))
                    }
                    () = tree.cancelled() => Err(PostError::Unclear {
                        cause: "cancelled",
                    }),
                }
            });
            // A command deadline can drop the post while its upload notice is in flight.
            sent.receipt.refusals_reported();
            let files = chat.record_post(text, &files, sent.receipt);
            let rate_limit_wait = sent.rate_limit_wait;
            // The post has landed by now, so running out of time here only leaves it unnamed.
            let mut messages = Vec::new();
            runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = within(
                        tree.remaining(),
                        slack.name_posts(sent, &mut messages),
                    ) => {}
                    () = stop.cancelled() => {}
                    () = tree.cancelled() => {}
                }
            });
            PostReport {
                messages,
                rate_limit_wait,
                rest: receipt.rest(),
                files,
                outcome,
            }
        };
        match service {
            PostService::Slack => attachments.with_post(MAX_OUTBOUND_TEXT_BYTES, send),
            PostService::Discord | PostService::WhatsApp => {
                attachments.with_service_post(service, fits, send)
            }
        }
    }

    pub(crate) fn take_post_notices(&self) -> Vec<String> {
        self.chat
            .posts
            .lock()
            .receipts
            .iter_mut()
            .filter_map(|post| match post {
                PostReceipt::Confirmed { owed, .. } => owed.take(),
                PostReceipt::Unclear => None,
            })
            .collect()
    }

    pub(crate) fn posted_text(&self) -> Option<String> {
        self.chat.posted_text()
    }
}

impl Chat {
    pub(super) fn posted_text(&self) -> Option<String> {
        let posts = self.posts.lock();
        let confirmed = posts
            .receipts
            .iter()
            .filter_map(|receipt| match receipt {
                PostReceipt::Confirmed { text, .. } => Some(text.as_str()),
                PostReceipt::Unclear => None,
            })
            .collect::<Vec<_>>();
        (!confirmed.is_empty()).then(|| confirmed.join("\n\n"))
    }
}
fn post_failure(error: TransportError, target: &ReplyTarget, receipt: &Receipt) -> PostError {
    let service = target.service();
    dekopon_core::error_event!(
        event: "gateway_post_failed",
        class: if receipt.has_confirmed() { "partial-delivery" } else { error.category() },
        service,
        error = dekopon_core::cause_chain(&error)
    );
    let reason = |error: &TransportError| {
        if let (
            ReplyTarget::WhatsApp { .. },
            TransportError::ReplyRefused {
                service_code: Some(131047),
                ..
            },
        ) = (target, error)
        {
            "WhatsApp said 131047, the 24-hour reply window has closed".to_owned()
        } else if let TransportError::Request(source) = error
            && source
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout)
        {
            format!("{service} timed out")
        } else {
            UndeliveredAnswer::said(error, service)
        }
    };
    if receipt.has_confirmed() {
        return PostError::PartlyAccepted {
            cause: reason(&error),
        };
    }
    let cause = reason(&error);
    if receipt.may_have_landed() {
        PostError::Unconfirmed { cause }
    } else {
        PostError::Rejected { cause }
    }
}
