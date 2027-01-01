use std::{collections::VecDeque, sync::Arc, time::Duration};

use dekopon_agent::attachment::{MessageAction, MessageError, PostedMessage};
use dekopon_core::AgentId;
use dekopon_process::{CancelSignal, TreeContext};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    DEDUP_CAPACITY, SlackReplier, Tables, Tracked, answer_blocks, answer_notification,
    canonical_timestamp, fits_update, footer_uuid, may_pass, refusal, warn_table_refused,
};
use crate::{
    store::{DurableStore, StoreFailed},
    transport::{InboundMessage, ReplyTarget, TransportError, receipt::Receipt},
};

// Slack attaches a share to its message after confirming the upload.
const SHARE_LOOKUP_DELAYS: [Duration; 4] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Owner {
    transport: String,
    team: Option<String>,
    agent: AgentId,
    target: ReplyTarget,
}

#[derive(Clone)]
pub(crate) struct PostTurn {
    owner: Owner,
    store: Option<Arc<DurableStore>>,
}

impl PostTurn {
    pub(crate) fn new(
        message: &InboundMessage,
        agent: &AgentId,
        store: Option<Arc<DurableStore>>,
    ) -> Self {
        Self {
            owner: Owner {
                transport: message.transport.clone(),
                team: message.conversation.container.clone(),
                agent: agent.clone(),
                target: message.reply.clone(),
            },
            store,
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Installation {
    pub(super) team: String,
    pub(super) bot: String,
}

pub(crate) struct PostContext {
    turn: PostTurn,
    installation: Installation,
}

impl PostContext {
    pub(super) fn target(&self) -> &ReplyTarget {
        &self.turn.owner.target
    }

    #[cfg(test)]
    pub(crate) fn reply(target: ReplyTarget) -> Self {
        Self {
            turn: PostTurn {
                owner: Owner {
                    transport: "workspace-slack".into(),
                    team: None,
                    agent: "reviewer".parse().unwrap(),
                    target,
                },
                store: None,
            },
            installation: Installation {
                team: crate::tests::TEAM.into(),
                bot: crate::tests::BOT_USER.into(),
            },
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) enum Posted {
    Explicit(Owner, Installation),
    #[serde(skip)]
    Reply(String),
}

type Saved = VecDeque<(String, Posted)>;

impl Tracked<Posted> {
    fn restored(entries: Saved) -> Self {
        Self {
            entries,
            capacity: DEDUP_CAPACITY,
        }
    }
}

#[derive(PartialEq)]
enum Purpose {
    Reply,
    Post,
}

pub(crate) struct Sent<'a> {
    pub(super) post: Option<&'a PostContext>,
    pub(crate) rate_limit_wait: Duration,
    pub(super) messages: Vec<String>,
    pub(super) share: Option<String>,
    pub(crate) receipt: &'a mut Receipt,
}

impl<'a> Sent<'a> {
    pub(crate) fn new(receipt: &'a mut Receipt) -> Self {
        Self {
            post: None,
            rate_limit_wait: Duration::ZERO,
            messages: Vec::new(),
            share: None,
            receipt,
        }
    }
}

impl SlackReplier {
    pub(crate) async fn post_context(
        &self,
        turn: &PostTurn,
        stop: &CancelSignal,
        tree: &TreeContext,
    ) -> Result<PostContext, TransportError> {
        let mut login = self.installation.clone();
        let ready = dekopon_concurrency::wait("slack.login", login.wait_for(Option::is_some));
        let error = tokio::select! {
            biased;
            () = stop.cancelled() => TransportError::AnswerStopped,
            () = tree.cancelled() => TransportError::AnswerStopped,
            result = tokio::time::timeout(tree.remaining(), ready) => match result {
                Err(_) => TransportError::ConnectTimeout,
                Ok(Err(_)) => TransportError::Closed,
                Ok(Ok(_)) if tree.remaining().is_zero() => TransportError::ConnectTimeout,
                Ok(Ok(value)) => match &*value {
                    Some(installation) => return Ok(PostContext {
                        turn: turn.clone(),
                        installation: installation.clone(),
                    }),
                    None => TransportError::Closed,
                },
            },
        };
        tracing::debug!(name: "slack.login.stopped", cause = error.category(), %error, "slack.login.stopped");
        Err(error)
    }

    fn posts_key(&self) -> String {
        format!("slack-posts/{}", self.name)
    }

    fn change_posts(&self, context: &PostContext, change: impl FnOnce(&mut Tracked<Posted>)) {
        if let Some(store) = &context.turn.store {
            // A store failure stops the gateway, but Slack has already confirmed the write.
            let result = store.update_meta(&self.posts_key(), |entries: &mut Saved| {
                let mut posts = Tracked::restored(std::mem::take(entries));
                change(&mut posts);
                *entries = posts.entries;
            });
            match result {
                Ok(()) | Err(StoreFailed) => {}
            }
        } else {
            change(&mut self.posted.lock());
        }
    }

    pub(crate) fn confirm_posts(&self, context: &PostContext, timestamps: &[String]) {
        let ReplyTarget::Slack { channel, .. } = context.target() else {
            return;
        };
        self.change_posts(context, |posts| {
            for ts in timestamps {
                posts.insert(
                    format!("{channel}:{ts}"),
                    Posted::Explicit(context.turn.owner.clone(), context.installation.clone()),
                );
            }
        });
    }

    pub(super) fn remember_posted(&self, channel: &str, thread_ts: Option<&str>, ts: &str) {
        self.posted.lock().insert(
            format!("{channel}:{ts}"),
            Posted::Reply(thread_ts.unwrap_or(ts).to_owned()),
        );
    }

    fn posted_here(
        &self,
        context: &PostContext,
        channel: &str,
        thread_ts: Option<&str>,
        ts: &str,
    ) -> Result<Option<Purpose>, MessageError> {
        let key = format!("{channel}:{ts}");
        let matched = |posted: &Posted| match posted {
            Posted::Explicit(owner, installation) => (context.turn.owner == *owner
                && context.installation == *installation)
                .then_some(Purpose::Post),
            Posted::Reply(root) => thread_ts
                .is_none_or(|thread| thread == root)
                .then_some(Purpose::Reply),
        };
        if let Some(store) = &context.turn.store {
            let entries = store
                .read_meta::<Saved>(&self.posts_key())
                .map_err(|StoreFailed| MessageError::Unavailable)?
                .unwrap_or_default();
            if let Some(posted) = Tracked::restored(entries).get(&key) {
                return Ok(matched(posted));
            }
        }
        let live = self.posted.lock();
        Ok(live
            .get(&key)
            .and_then(matched)
            .filter(|purpose| *purpose == Purpose::Reply || context.turn.store.is_none()))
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
                        (Some(ts), None) => return Some(ts.to_owned()),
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

    pub(crate) async fn name_posts(&self, sent: Sent<'_>, posted: &mut Vec<PostedMessage>) {
        let Some(context) = sent.post else {
            return;
        };
        let target = context.target();
        let ReplyTarget::Slack { channel, .. } = target else {
            return;
        };
        let unlinked = |ts| PostedMessage {
            ts,
            permalink: None,
        };
        posted.extend(sent.messages.into_iter().map(unlinked));
        if let Some(file) = &sent.share
            && let Some(ts) = self.find_share(target, file).await
        {
            self.confirm_posts(context, std::slice::from_ref(&ts));
            posted.push(unlinked(ts));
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
        context: &PostContext,
        action: MessageAction<'_>,
    ) -> Result<Value, MessageError> {
        let ReplyTarget::Slack { channel, thread_ts } = context.target() else {
            return Err(MessageError::Unavailable);
        };
        let thread_ts = thread_ts.as_deref();
        let body = match action {
            MessageAction::Edit { ts, text } => {
                self.posted_here(context, channel, thread_ts, ts)?
                    .ok_or(MessageError::NotOurs)?;
                if text.trim().is_empty() {
                    return Err(MessageError::Empty);
                }
                if !fits_update(text) {
                    return Err(MessageError::TooLong);
                }
                let edit = |tables| {
                    answer_blocks(text, None, tables, footer_uuid).map(
                        |blocks| json!({"channel": channel, "ts": ts, "text": answer_notification(text), "blocks": blocks}),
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
                let purpose = self
                    .posted_here(context, channel, thread_ts, ts)?
                    .ok_or(MessageError::NotOurs)?;
                let body = self
                    .change_message("chat.delete", &json!({"channel": channel, "ts": ts}))
                    .await
                    .map_err(failed)?;
                let key = format!("{channel}:{ts}");
                match purpose {
                    Purpose::Post => self.change_posts(context, |posts| {
                        posts.take(&key);
                    }),
                    Purpose::Reply => {
                        self.posted.lock().take(&key);
                    }
                }
                self.answers.lock().take(&key);
                body
            }
            MessageAction::Permalink { ts } => {
                let link = self.permalink(channel, ts).await.map_err(failed)?;
                if self.posted_here(context, channel, thread_ts, ts)?.is_none()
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
