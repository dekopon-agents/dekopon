use std::time::Duration;

use dekopon_agent::attachment::{MessageAction, MessageError, PostedMessage};
use serde_json::{Value, json};

use super::{
    SlackReplier, Tables, answer_blocks, canonical_timestamp, fits_update, footer_uuid, may_pass,
    notification_text, refusal, warn_table_refused,
};
use crate::transport::{ReplyTarget, TransportError, receipt::Receipt};

// Slack attaches a share to its message after confirming the upload.
const SHARE_LOOKUP_DELAYS: [Duration; 4] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

pub(crate) struct Sent<'a> {
    pub(crate) rate_limit_wait: Duration,
    pub(super) messages: Vec<String>,
    pub(super) share: Option<String>,
    pub(crate) receipt: &'a mut Receipt,
}

impl<'a> Sent<'a> {
    pub(crate) fn new(receipt: &'a mut Receipt) -> Self {
        Self {
            rate_limit_wait: Duration::ZERO,
            messages: Vec::new(),
            share: None,
            receipt,
        }
    }
}

impl SlackReplier {
    pub(super) fn remember_posted(&self, channel: &str, thread_ts: Option<&str>, ts: &str) {
        self.posted.lock().insert(
            format!("{channel}:{ts}"),
            thread_ts.unwrap_or(ts).to_owned(),
        );
    }

    // Only a classic DM replies without a thread, and there the whole DM is the conversation.
    fn posted_here(&self, channel: &str, thread_ts: Option<&str>, ts: &str) -> bool {
        self.posted
            .lock()
            .get(&format!("{channel}:{ts}"))
            .is_some_and(|root| thread_ts.is_none_or(|thread| thread == root))
    }

    pub(super) async fn find_share(&self, target: &ReplyTarget, file: &str) -> Option<String> {
        let ReplyTarget::Slack { channel, thread_ts } = target else {
            return None;
        };
        let mut delays = SHARE_LOOKUP_DELAYS.iter();
        loop {
            let (cause, retry) = match self.lookup("files.info", &[("file", file)]).await {
                Ok(body) => {
                    let mut shares =
                        shares_in(&body["file"]["shares"], channel, thread_ts.as_deref());
                    match (shares.next(), shares.next()) {
                        (Some(ts), None) => {
                            self.remember_posted(channel, thread_ts.as_deref(), ts);
                            return Some(ts.to_owned());
                        }
                        (Some(_), Some(_)) => ("ambiguous".to_owned(), false),
                        (None, _) => ("unlisted".to_owned(), body["file"].is_object()),
                    }
                }
                Err(TransportError::Service { code }) => {
                    (code.logged().into_owned(), may_pass(&code))
                }
                Err(error) => (error.category().to_owned(), true),
            };
            match delays.next().filter(|_| retry) {
                Some(delay) => tokio::time::sleep(*delay).await,
                None => {
                    dekopon_core::warn_event!(
                        event: "gateway_slack_share_unlocated",
                        class: "lookup",
                        cause
                    );
                    return None;
                }
            }
        }
    }

    pub(crate) async fn name_posts(
        &self,
        target: &ReplyTarget,
        sent: Sent<'_>,
        posted: &mut Vec<PostedMessage>,
    ) {
        let ReplyTarget::Slack { channel, .. } = target else {
            return;
        };
        let unlinked = |ts| PostedMessage {
            ts,
            permalink: None,
        };
        posted.extend(sent.messages.into_iter().map(unlinked));
        if let Some(file) = &sent.share {
            posted.extend(self.find_share(target, file).await.map(unlinked));
        }
        for message in posted {
            match self.permalink(channel, &message.ts).await {
                Ok(link) => message.permalink = Some(link),
                Err(error) => dekopon_core::warn_event!(
                    event: "gateway_slack_permalink_failed",
                    class: error.category(),
                    error: &error
                ),
            }
        }
    }

    async fn permalink(&self, channel: &str, ts: &str) -> Result<String, TransportError> {
        let query = [("channel", channel), ("message_ts", ts)];
        let body = self.lookup("chat.getPermalink", &query).await?;
        body["permalink"]
            .as_str()
            .map(str::to_owned)
            .ok_or(TransportError::Response)
    }

    pub(crate) async fn act_on_message(
        &self,
        target: &ReplyTarget,
        action: MessageAction<'_>,
    ) -> Result<Value, MessageError> {
        let ReplyTarget::Slack { channel, thread_ts } = target else {
            return Err(MessageError::Unavailable);
        };
        let thread_ts = thread_ts.as_deref();
        let body = match action {
            MessageAction::Edit { ts, text } => {
                if !self.posted_here(channel, thread_ts, ts) {
                    return Err(MessageError::NotOurs);
                }
                if text.trim().is_empty() {
                    return Err(MessageError::Empty);
                }
                if !fits_update(text) {
                    return Err(MessageError::TooLong);
                }
                let edit = |tables| {
                    answer_blocks(text, None, tables, footer_uuid).map(
                        |blocks| json!({"channel": channel, "ts": ts, "text": notification_text(text), "blocks": blocks}),
                    )
                };
                let tables = Tables::of(text);
                let body = edit(tables).map_err(failed)?;
                let mut edited = self.change_message("chat.update", &body).await;
                if tables == Tables::Wrapped
                    && let Some(code) = edited.as_ref().err().and_then(refusal)
                {
                    warn_table_refused(code);
                    let body = edit(Tables::Markdown).map_err(failed)?;
                    edited = self.change_message("chat.update", &body).await;
                }
                let body = edited.map_err(failed)?;
                self.reword_answer(channel, ts, text);
                body
            }
            MessageAction::Delete { ts } => {
                if !self.posted_here(channel, thread_ts, ts) {
                    return Err(MessageError::NotOurs);
                }
                let body = self
                    .change_message("chat.delete", &json!({"channel": channel, "ts": ts}))
                    .await
                    .map_err(failed)?;
                let key = format!("{channel}:{ts}");
                self.posted.lock().take(&key);
                self.answers.lock().take(&key);
                body
            }
            MessageAction::Permalink { ts } => {
                let link = self.permalink(channel, ts).await.map_err(failed)?;
                if !self.posted_here(channel, thread_ts, ts)
                    && thread_ts.is_some_and(|thread| {
                        linked_thread(&link).as_deref().unwrap_or(ts) != thread
                    })
                {
                    return Err(MessageError::Elsewhere);
                }
                return Ok(json!({"ok": true, "channel": channel, "ts": ts, "permalink": link}));
            }
        };
        Ok(json!({"ok": body["ok"], "channel": body["channel"], "ts": body["ts"]}))
    }
}

// Anyone can share the same file again elsewhere, so only a share in the upload's own thread counts.
fn shares_in<'a>(
    shares: &'a Value,
    channel: &str,
    thread_ts: Option<&str>,
) -> impl Iterator<Item = &'a str> {
    shares
        .as_object()
        .into_iter()
        .flat_map(|audiences| audiences.values())
        .filter_map(move |audience| audience[channel].as_array())
        .flatten()
        .filter_map(move |share| {
            let ts = share["ts"].as_str().filter(|ts| canonical_timestamp(ts))?;
            let parent = share["thread_ts"].as_str().filter(|parent| *parent != ts);
            (parent == thread_ts).then_some(ts)
        })
}

fn linked_thread(link: &str) -> Option<String> {
    reqwest::Url::parse(link)
        .ok()?
        .query_pairs()
        .find(|(name, _)| name == "thread_ts")
        .map(|(_, root)| root.into_owned())
}

fn failed(error: TransportError) -> MessageError {
    dekopon_core::warn_event!(
        event: "gateway_slack_message_failed",
        class: error.category(),
        error: &error
    );
    if let TransportError::Service { code } = &error {
        MessageError::Refused {
            code: code.logged().into_owned(),
        }
    } else if let TransportError::ProgressCooldown = &error {
        MessageError::Refused {
            code: "ratelimited".to_owned(),
        }
    } else if let TransportError::Unclear(source) = &error {
        MessageError::Unclear {
            cause: source.category(),
        }
    } else {
        MessageError::Unanswered {
            cause: error.category(),
        }
    }
}
