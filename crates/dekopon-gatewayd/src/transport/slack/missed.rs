use std::{
    collections::{BTreeMap, VecDeque},
    future::pending,
    sync::Arc,
    time::{Duration, SystemTime},
};

use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::time::{Instant, sleep_until};

use super::{
    Call, Failed, HISTORY_PAGE_LIMIT, SlackChannelKind, SlackReplier, canonical_timestamp, marks,
};
use crate::transport::{InboundMessage, TransportError};

const INFO: &str = "conversations.info";
const HISTORY: &str = "conversations.history";
const REPLIES: &str = "conversations.replies";
const PAGES: usize = 10;
const LINES: usize = 100;
const LIVE_LIMIT: usize = 100;
const WAIT: Duration = Duration::from_secs(30);
const RETRY: Duration = Duration::from_secs(1);

pub(super) struct Released {
    pub(super) chat: marks::ChatKey,
    pub(super) kind: SlackChannelKind,
    pub(super) rows: Vec<Value>,
    pub(super) live: Vec<InboundMessage>,
    pub(super) opened: (SystemTime, Instant),
}

pub(super) struct Look {
    opened: (SystemTime, Instant),
    transport: String,
    reported: bool,
    chats: BTreeMap<marks::ChatKey, Chat>,
    channel_kinds: BTreeMap<String, SlackChannelKind>,
    request: Option<Request>,
    looked: usize,
    found: usize,
}

struct Chat {
    marks: marks::ChatMarks,
    live: Vec<InboundMessage>,
    deadline: Option<Instant>,
    reads: VecDeque<Read>,
    replies: BTreeMap<String, String>,
    rows: Vec<Value>,
}

enum ReadKind {
    History,
    Replies { root: String },
    ChannelKind,
}

enum Page {
    Messages { rows: Vec<Value>, cursor: String },
    ChannelKind(SlackChannelKind),
}

struct Read {
    kind: ReadKind,
    oldest: String,
    cursor: String,
    pages: usize,
    retries: u8,
    ready_at: Instant,
    rows: Vec<Value>,
    excess: usize,
}

impl Read {
    fn new(kind: ReadKind, oldest: String) -> Self {
        Self {
            kind,
            oldest,
            cursor: String::new(),
            pages: 0,
            retries: 0,
            ready_at: Instant::now(),
            rows: Vec::new(),
            excess: 0,
        }
    }

    fn method(&self) -> &'static str {
        match self.kind {
            ReadKind::History => HISTORY,
            ReadKind::Replies { .. } => REPLIES,
            ReadKind::ChannelKind => INFO,
        }
    }

    fn query(&self, channel: &str, latest: String) -> Vec<(&'static str, String)> {
        let mut query = vec![("channel", channel.to_owned())];
        if let ReadKind::ChannelKind = self.kind {
            return query;
        }
        query.extend([
            ("oldest", self.oldest.clone()),
            ("latest", latest),
            ("limit", HISTORY_PAGE_LIMIT.to_string()),
        ]);
        if !self.cursor.is_empty() {
            query.push(("cursor", self.cursor.clone()));
        }
        if let ReadKind::Replies { root } = &self.kind {
            query.push(("ts", root.clone()));
        }
        query
    }
}

struct Request {
    chat: marks::ChatKey,
    result: BoxFuture<'static, Result<Value, Failed>>,
}

impl Look {
    pub(super) fn open(
        previous: Option<Self>,
        saved: BTreeMap<marks::ChatKey, marks::LookMark>,
        opened: (SystemTime, Instant),
        transport: &str,
    ) -> Self {
        let mut previous =
            previous.map_or_else(BTreeMap::new, |mut look| std::mem::take(&mut look.chats));
        let mut chats = BTreeMap::new();
        for (channel, mark) in saved {
            let marks::LookMark { marks, waiting } = mark;
            let (live, deadline) = previous
                .remove(&channel)
                .map_or_else(|| (Vec::new(), None), |chat| (chat.live, chat.deadline));
            let mut reads = VecDeque::new();
            let mut replies = marks.threads.clone();
            match marks.kind {
                SlackChannelKind::Im | SlackChannelKind::Mpim => {
                    reads.push_back(Read::new(ReadKind::History, marks::oldest(opened.0)));
                }
                SlackChannelKind::Channel | SlackChannelKind::PrivateChannel => {
                    add_replies(&mut reads, std::mem::take(&mut replies));
                }
            }
            chats.insert(
                channel,
                Chat {
                    marks,
                    live,
                    deadline: deadline.or_else(|| waiting.then_some(opened.1 + WAIT)),
                    reads,
                    replies,
                    rows: Vec::new(),
                },
            );
        }
        for (channel, mut chat) in previous {
            if !chat.live.is_empty() {
                chat.reads.clear();
                chat.rows.clear();
                chats.insert(channel, chat);
            }
        }
        let mut look = Self {
            opened,
            transport: transport.to_owned(),
            reported: false,
            chats,
            channel_kinds: BTreeMap::new(),
            request: None,
            looked: 0,
            found: 0,
        };
        if look.chats.is_empty() {
            look.report();
        }
        look
    }

    pub(super) fn hold(&mut self, message: InboundMessage) -> Result<(), Box<InboundMessage>> {
        let Some(line) = message.tracking.line() else {
            return Err(Box::new(message));
        };
        let Some(chat) = self.chats.get_mut(line.chat()) else {
            return Err(Box::new(message));
        };
        line.held_for_look();
        let first = *chat.deadline.get_or_insert_with(|| Instant::now() + WAIT);
        chat.live.push(message);
        if chat.live.len() >= LIVE_LIMIT {
            chat.deadline = Some(first.min(Instant::now()));
        }
        Ok(())
    }

    pub(super) fn enrich(&mut self, late: InboundMessage) -> Result<(), Box<InboundMessage>> {
        let Some(held) = self
            .chats
            .values_mut()
            .flat_map(|chat| &mut chat.live)
            .find(|held| {
                held.message_id.native_id() == late.message_id.native_id()
                    && held.subject == late.subject
                    && held.conversation == late.conversation
            })
        else {
            return Err(Box::new(late));
        };
        held.absorb(late);
        Ok(())
    }

    pub(super) async fn next(&mut self, slack: &Arc<SlackReplier>) -> Released {
        loop {
            let now = Instant::now();
            if let Some((channel, timeout)) = self.chats.iter().find_map(|(channel, chat)| {
                if chat.deadline.is_some_and(|deadline| deadline <= now) {
                    Some((channel.clone(), true))
                } else if chat.reads.is_empty() {
                    Some((channel.clone(), false))
                } else {
                    None
                }
            }) && let Some(mut chat) = self.chats.remove(&channel)
            {
                if timeout {
                    dekopon_core::warn_event!(event: "gateway_slack_catchup_abandoned", class: "live-wait-limit", transport = %slack.name, channel = %channel.channel, thread = channel.thread.as_deref());
                    if self
                        .request
                        .as_ref()
                        .is_some_and(|request| request.chat == channel)
                    {
                        self.request = None;
                    }
                    match chat.reads.front().map(|read| &read.kind) {
                        // Their privacy was never confirmed, and a public channel's rows must not pass as private.
                        Some(ReadKind::ChannelKind) => chat.rows.clear(),
                        Some(ReadKind::History | ReadKind::Replies { .. }) | None => {}
                    }
                }
                chat.rows.sort_by(|a, b| stamp(a).cmp(&stamp(b)));
                chat.rows.dedup_by(|a, b| stamp(a) == stamp(b));
                self.looked += 1;
                self.found += chat.rows.len();
                if self.chats.is_empty() {
                    self.report();
                }
                return Released {
                    chat: channel,
                    kind: chat.marks.kind,
                    rows: chat.rows,
                    live: chat.live,
                    opened: self.opened,
                };
            }
            let mut wake = self.chats.values().filter_map(|chat| chat.deadline).min();
            if self.request.is_none() {
                let mut selected = None;
                for (channel, chat) in &self.chats {
                    let Some(read) = chat.reads.front() else {
                        continue;
                    };
                    let ready = slack
                        .pauses
                        .until(read.method())
                        .map_or(read.ready_at, |pause| pause.max(read.ready_at));
                    if ready <= now {
                        let rank = (chat.deadline.is_some(), chat.marks.newest());
                        if selected.as_ref().is_none_or(|(_, _, prior)| rank > *prior) {
                            selected = Some((channel, read, rank));
                        }
                    } else {
                        wake = Some(wake.map_or(ready, |prior| ready.min(prior)));
                    }
                }
                if let Some((channel, read, _)) = selected {
                    let method = read.method();
                    let query = read.query(&channel.channel, super::slack_timestamp(self.opened.0));
                    let slack = Arc::clone(slack);
                    self.request = Some(Request {
                        chat: channel.clone(),
                        result: Box::pin(async move {
                            let query: Vec<_> = query
                                .iter()
                                .map(|(key, value)| (*key, value.as_str()))
                                .collect();
                            let request = slack.get_request(method, &query);
                            let call = Call {
                                limit: super::SLACK_REQUEST_TIMEOUT,
                                max_bytes: 8 * 1024 * 1024,
                                ..Call::now(method)
                            };
                            slack.pauses.send(call, || request.try_clone()).await
                        }),
                    });
                }
            }
            tokio::select! {
                biased;
                () = async { match wake { Some(at) => sleep_until(at).await, None => pending().await } } => {}
                result = async {
                    match &mut self.request {
                        Some(request) => (&mut request.result).await,
                        None => pending().await,
                    }
                } => {
                    if let Some(request) = self.request.take()
                        && let Some(chat) = self.chats.get_mut(&request.chat)
                    {
                        let gone = chat.page(
                            &slack.name, &request.chat, &super::slack_timestamp(self.opened.0),
                            &mut self.channel_kinds, result,
                        );
                        if let Some(root) = gone {
                            slack.marks.thread_gone(&request.chat.channel, &root);
                        }
                    }
                }
            }
        }
    }

    fn report(&mut self) {
        if std::mem::replace(&mut self.reported, true) {
            return;
        }
        tracing::info!(
            event = "gateway_slack_catchup",
            transport = %self.transport,
            chats.looked = self.looked,
            lines.found = self.found,
            duration_ms = self.opened.1.elapsed().as_millis() as u64,
            "Slack catch-up ended"
        );
    }
}

impl Drop for Look {
    fn drop(&mut self) {
        self.report();
    }
}

impl Chat {
    fn page(
        &mut self,
        transport: &str,
        chat: &marks::ChatKey,
        latest: &str,
        channel_kinds: &mut BTreeMap<String, SlackChannelKind>,
        result: Result<Value, Failed>,
    ) -> Option<String> {
        let channel = &chat.channel;
        let thread = chat.thread.as_deref();
        let read = self.reads.front_mut()?;
        let mut gone = None;
        let parsed = result.map_err(TransportError::from).and_then(|mut body| {
            if let ReadKind::ChannelKind = read.kind {
                return SlackChannelKind::of_info(&body["channel"])
                    .filter(|_| body["channel"]["id"].as_str() == Some(channel))
                    .map(Page::ChannelKind)
                    .ok_or(TransportError::Response);
            }
            let cursor = body["response_metadata"]["next_cursor"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            match body["messages"].take() {
                Value::Array(rows) => Ok(Page::Messages { rows, cursor }),
                Value::Null
                | Value::Bool(_)
                | Value::Number(_)
                | Value::String(_)
                | Value::Object(_) => Err(TransportError::Response),
            }
        });
        let (rows, cursor) = match (parsed, &read.kind) {
            (Ok(Page::Messages { rows, cursor }), _) => (rows, cursor),
            (Err(TransportError::Service { code }), ReadKind::Replies { root })
                if code == "thread_not_found" =>
            {
                gone = Some(root.clone());
                (Vec::new(), String::new())
            }
            (Ok(Page::ChannelKind(kind)), _) => {
                self.reads.pop_front();
                self.marks.kind = kind;
                channel_kinds.insert(channel.clone(), kind);
                return None;
            }
            (Err(error), _) if read.retries == 0 => {
                read.retries = 1;
                read.ready_at = Instant::now() + RETRY;
                tracing::debug!(event = "gateway_slack_catchup_retry", transport, channel, thread, method = read.method(), error = %error);
                return None;
            }
            (Err(error), _) => {
                dekopon_core::warn_event!(event: "gateway_slack_catchup_read_failed", class: error.category(), error: &error, transport, channel, thread, method = read.method());
                self.reads.clear();
                self.rows.clear();
                return None;
            }
        };
        read.pages += 1;
        read.retries = 0;
        read.cursor = cursor;
        for row in rows {
            let Some(ts) = stamp(&row).filter(|ts| *ts <= latest) else {
                continue;
            };
            match &read.kind {
                ReadKind::History => {
                    let top = self.marks.top.as_deref().or_else(|| self.marks.newest());
                    if row["thread_ts"].as_str().is_some_and(|root| root != ts) {
                        continue;
                    }
                    let from = self.marks.threads.get(ts).map(String::as_str).or(top);
                    self.replies.remove(ts);
                    if let Some(from) = from
                        && row["latest_reply"]
                            .as_str()
                            .is_some_and(|reply| reply > from && canonical_timestamp(reply))
                    {
                        self.replies.insert(ts.to_owned(), from.to_owned());
                    }
                    if self
                        .marks
                        .threads
                        .get(ts)
                        .map(String::as_str)
                        .or(top)
                        .is_some_and(|from| ts > from)
                    {
                        read.rows.push(row);
                    }
                }
                ReadKind::Replies { .. } if ts > read.oldest.as_str() => read.rows.push(row),
                ReadKind::Replies { .. } | ReadKind::ChannelKind => {}
            }
        }
        read.rows
            .sort_by(|left, right| stamp(left).cmp(&stamp(right)));
        read.rows
            .dedup_by(|left, right| stamp(left) == stamp(right));
        let excess = read.rows.len().saturating_sub(LINES);
        read.excess += excess;
        read.rows.drain(..excess);
        if (read.cursor.is_empty() || read.pages >= PAGES)
            && let Some(mut read) = self.reads.pop_front()
        {
            if read.excess > 0 || !read.cursor.is_empty() {
                dekopon_core::warn_event!(
                    event: "gateway_slack_catchup_capped",
                    class: "read-limit",
                    transport,
                    channel,
                    thread,
                    method = read.method(),
                    lines.omitted = read.excess,
                    pages.capped = !read.cursor.is_empty()
                );
            }
            self.rows.append(&mut read.rows);
            if let ReadKind::History = read.kind {
                add_replies(&mut self.reads, std::mem::take(&mut self.replies));
            }
            if self.reads.is_empty() && !self.rows.is_empty() && chat.thread.is_some() {
                if let Some(kind) = channel_kinds.get(channel) {
                    self.marks.kind = *kind;
                } else {
                    self.reads
                        .push_back(Read::new(ReadKind::ChannelKind, String::new()));
                }
            }
        }
        gone
    }
}

fn add_replies(reads: &mut VecDeque<Read>, replies: BTreeMap<String, String>) {
    reads.extend(
        replies
            .into_iter()
            .map(|(root, oldest)| Read::new(ReadKind::Replies { root }, oldest)),
    );
}

pub(super) fn stamp(row: &Value) -> Option<&str> {
    row["ts"].as_str().filter(|ts| canonical_timestamp(ts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_read_keeps_the_newest_hundred_messages_from_at_most_ten_pages() {
        let root = "1700000000.000000";
        let key = marks::ChatKey {
            channel: "C0ROOM".to_owned(),
            thread: Some(root.to_owned()),
        };
        let marks = marks::ChatMarks {
            kind: SlackChannelKind::Channel,
            top: None,
            threads: BTreeMap::from([(root.to_owned(), root.to_owned())]),
        };
        let mut chat = Chat {
            marks,
            live: Vec::new(),
            deadline: None,
            reads: VecDeque::from([Read::new(
                ReadKind::Replies {
                    root: root.to_owned(),
                },
                root.to_owned(),
            )]),
            replies: BTreeMap::new(),
            rows: Vec::new(),
        };
        let mut channel_kinds = BTreeMap::from([(key.channel.clone(), SlackChannelKind::Channel)]);
        for page in 0..PAGES {
            let messages = (page * 12 + 1..=page * 12 + 12)
                .map(|row| json!({"ts": format!("1700000000.{row:06}")}))
                .collect::<Vec<_>>();
            chat.page(
                "slack",
                &key,
                "1700000001.000000",
                &mut channel_kinds,
                Ok(json!({
                    "messages": messages, "response_metadata": {"next_cursor": "more"}
                })),
            );
        }
        assert!(chat.reads.is_empty());
        assert_eq!(chat.rows.len(), 100);
        assert_eq!(chat.rows.first().and_then(stamp), Some("1700000000.000021"));
        assert_eq!(chat.rows.last().and_then(stamp), Some("1700000000.000120"));
    }
}
