use std::{sync::Arc, time::SystemTime};

use crate::transport::marks;

use dekopon_agent::CancelSource;
use dekopon_concurrency::Mutex;
use tokio::sync::oneshot;

use crate::{session::MessageOutcome, transport::local::Owed};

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
    turn: Option<TurnWatch>,
    owed: Vec<Owed>,
    line: Option<Arc<marks::Line>>,
    joined: Vec<Arc<marks::Line>>,
    missed: Option<marks::Missed>,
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
        f.debug_struct("Tracking").finish_non_exhaustive()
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
            turn: None,
            owed: owed.into_iter().collect(),
            ..Watchers::default()
        })
    }

    pub(crate) fn mark_line(&self, line: Arc<marks::Line>) {
        self.0.lock().line = Some(line);
    }

    pub(crate) fn line(&self) -> Option<Arc<marks::Line>> {
        self.0.lock().line.clone()
    }

    pub(crate) fn waits_for_catchup(&self) -> bool {
        self.line().is_some_and(|line| line.waits_for_catchup())
    }

    pub(crate) fn leave_for_readback(&self) -> bool {
        for line in &self.0.lock().joined {
            line.leave_for_readback();
        }
        self.line().is_some_and(|line| line.leave_for_readback())
    }

    pub(crate) fn taken(&self) {
        for line in self.lines() {
            line.taken();
        }
    }

    fn lines(&self) -> Vec<Arc<marks::Line>> {
        let watchers = self.0.lock();
        watchers
            .line
            .iter()
            .chain(&watchers.joined)
            .cloned()
            .collect()
    }

    pub(crate) fn posts(&self) -> Vec<marks::Post> {
        self.lines()
            .iter()
            .filter_map(|line| line.slack_post())
            .collect()
    }

    pub(crate) async fn checkpoint(&self) -> Result<(), crate::store::StoreFailed> {
        // One write saves every mark.
        if let Some(line) = self.lines().first() {
            line.checkpoint().await?;
        }
        Ok(())
    }

    pub(crate) fn missed_at(&self, service: marks::Service, opened: SystemTime) {
        self.0.lock().missed = Some(marks::Missed::new(service, opened));
    }

    pub(crate) fn missed(&self) -> Option<marks::Missed> {
        self.0.lock().missed
    }

    pub(crate) fn time_line(&self, text: String) -> String {
        match self.line().filter(|_| self.missed().is_some()) {
            Some(line) => line.time_line(text),
            None => text,
        }
    }

    pub(crate) fn absorb(&self, other: Self) {
        let incoming = std::mem::take(&mut *other.0.lock());
        let mut watchers = self.0.lock();
        watchers.owed.extend(incoming.owed);
        watchers.joined.extend(incoming.line);
        watchers.joined.extend(incoming.joined);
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
        self.taken();
        let end = end.into();
        let (turn, owed) = {
            let mut watchers = self.0.lock();
            (watchers.turn.take(), std::mem::take(&mut watchers.owed))
        };
        if let Some(turn) = turn {
            turn.end(end);
        }
        drop(owed);
    }
}
