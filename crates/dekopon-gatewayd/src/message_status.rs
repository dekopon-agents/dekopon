use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_agent::{CancelSource, ProgressEvent};
use dekopon_concurrency::Mutex;
use tokio::{sync::oneshot, time::Instant};

use crate::{session::MessageOutcome, transport::local::Owed};

mod socket;
pub(crate) use socket::{GATEWAYS, chats, directory, link_chats, listen};
pub use socket::{LookupError, lookup};

const RECENT: usize = 1024;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Message {
    workspace: String,
    channel: String,
    stamp: String,
}

impl Message {
    fn from_link(link: &str) -> Result<Self, LookupError> {
        let url = reqwest::Url::parse(link).map_err(|error| {
            tracing::debug!(%error, "gateway.message_status.invalid_link");
            LookupError::Link
        })?;
        let workspace = url
            .host_str()
            .filter(|host| host.ends_with(".slack.com"))
            .ok_or(LookupError::Link)?;
        let (channel, stamp) = url
            .path()
            .trim_end_matches('/')
            .strip_prefix("/archives/")
            .and_then(|path| path.split_once("/p"))
            .ok_or(LookupError::Link)?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || channel.is_empty()
            || !channel.bytes().all(|b| b.is_ascii_alphanumeric())
            || stamp.len() != 16
            || !stamp.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(LookupError::Link);
        }
        Ok(Self {
            workspace: workspace.to_owned(),
            channel: channel.to_ascii_lowercase(),
            stamp: stamp.to_owned(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    Waiting,
    Processing,
    Model,
    Command,
    Answering,
    Finished(MessageOutcome),
    Ignored,
    Abandoned,
}

#[derive(Clone, Copy, Debug)]
struct Status {
    stage: Stage,
    since: Instant,
    at: SystemTime,
}

impl Status {
    fn new(stage: Stage) -> Self {
        Self {
            stage,
            since: Instant::now(),
            at: SystemTime::now(),
        }
    }

    fn render(self) -> String {
        let label = match self.stage {
            Stage::Waiting => "waiting its turn",
            Stage::Processing => "processing",
            Stage::Model => "waiting for the model",
            Stage::Command => "running a command",
            Stage::Answering => "sending the reply",
            Stage::Finished(outcome) => &format!("finished ({})", outcome.label()),
            Stage::Ignored => "ignored",
            Stage::Abandoned => "finished (abandoned)",
        };
        format!(
            "{label} since {} ({} elapsed)",
            humantime::format_rfc3339_millis(self.at),
            humantime::format_duration(Duration::from_millis(
                u64::try_from(self.since.elapsed().as_millis()).unwrap_or(u64::MAX)
            ))
        )
    }
}

#[derive(Default)]
struct Records {
    active: HashMap<Message, Status>,
    recent: VecDeque<(Message, Status)>,
}

pub(crate) struct History {
    started: SystemTime,
    records: Mutex<Records>,
}

impl Default for History {
    fn default() -> Self {
        Self {
            started: SystemTime::now(),
            records: Mutex::new("status.records", Default::default()),
        }
    }
}

impl History {
    pub(crate) fn receive(self: &Arc<Self>, workspace: &str, channel: &str, ts: &str) -> Tracking {
        let key = Message {
            workspace: workspace.to_owned(),
            channel: channel.to_ascii_lowercase(),
            stamp: ts.replace('.', ""),
        };
        let mut records = self.records.lock();
        if records.active.contains_key(&key) {
            return Tracking::default();
        }
        records
            .active
            .insert(key.clone(), Status::new(Stage::Waiting));
        Tracking::new(Watchers {
            receipts: vec![Receipt {
                history: Arc::clone(self),
                key,
            }],
            ..Watchers::default()
        })
    }

    fn answer(&self, key: &Message) -> String {
        let records = self.records.lock();
        let status = records.active.get(key).copied().or_else(|| {
            records
                .recent
                .iter()
                .rev()
                .find(|(candidate, _)| candidate == key)
                .map(|(_, status)| *status)
        });
        drop(records);
        status.map_or_else(
            || {
                format!(
                    "no record of this message (gateway started {})",
                    humantime::format_rfc3339_millis(self.started)
                )
            },
            Status::render,
        )
    }
}

struct Receipt {
    history: Arc<History>,
    key: Message,
}

impl Drop for Receipt {
    fn drop(&mut self) {
        let mut records = self.history.records.lock();
        if let Some(status) = records.active.remove(&self.key) {
            let end = match status.stage {
                Stage::Waiting => Status::new(Stage::Ignored),
                Stage::Processing | Stage::Model | Stage::Command | Stage::Answering => {
                    Status::new(Stage::Abandoned)
                }
                Stage::Finished(_) | Stage::Ignored | Stage::Abandoned => status,
            };
            if records.recent.len() == RECENT {
                records.recent.pop_front();
            }
            records.recent.push_back((self.key.clone(), end));
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TurnEnd {
    pub(crate) outcome: MessageOutcome,
    pub(crate) failure: Option<&'static str>,
    pub(crate) stopped_by: Option<CancelSource>,
}

impl From<MessageOutcome> for TurnEnd {
    fn from(outcome: MessageOutcome) -> Self {
        Self {
            outcome,
            failure: None,
            stopped_by: None,
        }
    }
}

pub(crate) struct TurnWatch {
    pub(crate) answer: oneshot::Sender<TurnEnd>,
    pub(crate) held: dekopon_concurrency::Permit,
}

impl TurnWatch {
    fn end(self, end: TurnEnd) {
        let Self { answer, held } = self;
        if answer.send(end).is_err() {
            tracing::debug!(
                event = "gateway_turn_watch_closed",
                outcome = end.outcome.label(),
                "gateway.turn_watch.closed"
            );
        }
        drop(held);
    }
}

#[derive(Default)]
struct Watchers {
    receipts: Vec<Receipt>,
    turn: Option<TurnWatch>,
    owed: Vec<Owed>,
}

#[derive(Clone)]
pub(crate) struct Tracking(Arc<Mutex<Watchers>>);

impl Default for Tracking {
    fn default() -> Self {
        Self::new(Watchers::default())
    }
}

impl std::fmt::Debug for Tracking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Tracking")
            .field(&self.0.lock().receipts.len())
            .finish()
    }
}

impl Tracking {
    fn new(watchers: Watchers) -> Self {
        Self(Arc::new(Mutex::new("status.watchers", watchers)))
    }

    pub(crate) fn watched(turn: TurnWatch, owed: Option<Owed>) -> Self {
        Self::new(Watchers {
            turn: Some(turn),
            owed: owed.into_iter().collect(),
            ..Watchers::default()
        })
    }

    pub(crate) fn owing(owed: Option<Owed>) -> Self {
        Self::new(Watchers {
            owed: owed.into_iter().collect(),
            ..Watchers::default()
        })
    }

    pub(crate) fn absorb(&self, other: Self) {
        let incoming = std::mem::take(&mut *other.0.lock());
        let mut watchers = self.0.lock();
        let available = RECENT.saturating_sub(watchers.receipts.len());
        watchers
            .receipts
            .extend(incoming.receipts.into_iter().take(available));
        watchers.owed.extend(incoming.owed);
        let joined = if watchers.turn.is_none() {
            watchers.turn = incoming.turn;
            None
        } else {
            incoming.turn
        };
        drop(watchers);
        if let Some(joined) = joined {
            joined.end(MessageOutcome::Steered.into());
        }
    }

    pub(crate) fn finished(&self, end: impl Into<TurnEnd>) {
        let end = end.into();
        self.set(Stage::Finished(end.outcome));
        let (turn, owed) = {
            let mut watchers = self.0.lock();
            (watchers.turn.take(), std::mem::take(&mut watchers.owed))
        };
        if let Some(turn) = turn {
            turn.end(end);
        }
        drop(owed);
    }

    pub(crate) fn set(&self, stage: Stage) {
        let watchers = self.0.lock();
        let next = Status::new(stage);
        for receipt in watchers.receipts.iter() {
            if let Some(status) = receipt.history.records.lock().active.get_mut(&receipt.key)
                && status.stage != stage
            {
                match (status.stage, stage) {
                    // A stopped script and a late progress event report after the reply has begun.
                    (Stage::Answering, Stage::Processing)
                    | (Stage::Finished(_) | Stage::Ignored | Stage::Abandoned, _) => {}
                    (
                        Stage::Waiting
                        | Stage::Processing
                        | Stage::Model
                        | Stage::Command
                        | Stage::Answering,
                        _,
                    ) => *status = next,
                }
            }
        }
    }

    pub(crate) fn progress(&self, event: &ProgressEvent) {
        let stage = match event {
            ProgressEvent::ModelTurn { .. } | ProgressEvent::Retrying { .. } => Stage::Model,
            ProgressEvent::Steered { .. }
            | ProgressEvent::Answered { .. }
            | ProgressEvent::Finished { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Failed { .. } => Stage::Processing,
            ProgressEvent::Started { .. }
            | ProgressEvent::RetryAnswered
            | ProgressEvent::ToolStarted { .. }
            | ProgressEvent::ToolFinished { .. }
            | ProgressEvent::StepStarted { .. }
            | ProgressEvent::StepFinished { .. }
            | ProgressEvent::Note { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::Attachment { .. }
            | ProgressEvent::KeepAlive { .. } => return,
        };
        self.set(stage);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINK: &str = "https://example.slack.com/archives/C1/p1700000000000001";

    #[test]
    fn lookup_uses_the_workspace_channel_and_message_in_the_path() {
        let history = Arc::new(History::default());
        let tracking = history.receive("example.slack.com", "C1", "1700000000.000001");
        tracking.set(Stage::Finished(MessageOutcome::ReplyFailed));
        drop(tracking);
        for link in [
            LINK.replace("example.", "other."),
            LINK.replace("C1", "C2"),
            LINK.replace("000001", "000002"),
        ] {
            assert!(
                history
                    .answer(&Message::from_link(&link).unwrap())
                    .starts_with("no record")
            );
        }
        let reply = format!("{LINK}?thread_ts=1700000000.000002&cid=C2");
        assert!(
            history
                .answer(&Message::from_link(&reply).unwrap())
                .starts_with("finished (reply-failed) since ")
        );
        for link in [
            LINK.replace("https", "http"),
            LINK.replace("slack.com", "slack.com.invalid"),
            LINK.replace("C1", ""),
            LINK.replace("/p", "/"),
            LINK.replace("000001", "00000x"),
            format!("{LINK}/extra"),
        ] {
            assert!(
                matches!(Message::from_link(&link), Err(LookupError::Link)),
                "{link}"
            );
        }
    }

    #[test]
    fn a_message_being_answered_says_so_until_it_is_done() {
        let history = Arc::new(History::default());
        let tracking = history.receive("example.slack.com", "C1", "1700000000.000001");
        let key = Message::from_link(LINK).unwrap();
        tracking.set(Stage::Answering);
        tracking.set(Stage::Processing);
        tracking.progress(&ProgressEvent::Steered { turn: 1 });
        assert!(history.answer(&key).starts_with("sending the reply since "));
        tracking.set(Stage::Finished(MessageOutcome::ReplyFailed));
        assert!(
            history
                .answer(&key)
                .starts_with("finished (reply-failed) since ")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn recent_eviction_spares_active_work_and_restart_forgets_it() {
        let history = Arc::new(History::default());
        let active = history.receive("example.slack.com", "C1", "1700000000.000001");
        let key = Message::from_link(LINK).unwrap();
        active.set(Stage::Model);
        for id in 2..=RECENT + 2 {
            drop(history.receive("example.slack.com", "C1", &format!("1700000000.{id:06}")));
        }
        let expired = Message::from_link(&LINK.replace("000001", "000002")).unwrap();
        assert!(history.answer(&expired).starts_with("no record"));
        tokio::time::advance(Duration::from_secs(12)).await;
        active.progress(&ProgressEvent::Retrying {
            deadline: Instant::now(),
        });
        assert!(history.answer(&key).ends_with("(12s elapsed)"));
        drop(active);
        assert!(history.answer(&key).starts_with("finished (abandoned)"));
        let fresh = History::default();
        assert_eq!(
            fresh.answer(&key),
            format!(
                "no record of this message (gateway started {})",
                humantime::format_rfc3339_millis(fresh.started)
            )
        );
    }
}
