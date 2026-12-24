use std::{sync::Arc, time::SystemTime};

use dekopon_agent::wake::WakeId;
use dekopon_concurrency::Mutex;
use dekopon_process::JobId;

use super::{Anchor, Fired, WakeStore};
use crate::{
    collection::Dispositions,
    jobs::{FinishedJob, Withdrawal},
    pr_subscription::Words,
    store::{ConversationKey, JobRow, StoreFailed},
    transport::CancelRequest,
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Delivered {
    Wake(WakeId),
    Job(JobId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TurnState {
    Waiting,
    Started,
    Cancelled,
}

struct Place {
    state: TurnState,
    retold: Option<Words>,
}

#[derive(Clone)]
pub(crate) struct WakeTurn(Arc<Mutex<Place>>);

impl Default for WakeTurn {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(
            "wake.turn",
            Place {
                state: TurnState::Waiting,
                retold: None,
            },
        )))
    }
}

impl std::fmt::Debug for WakeTurn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("WakeTurn")
            .field(&self.state())
            .finish()
    }
}

impl PartialEq for WakeTurn {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for WakeTurn {}

impl WakeTurn {
    pub(super) fn state(&self) -> TurnState {
        self.0.lock().state
    }

    // A start and a cancel can race; the first one stands and the other reads it.
    fn leave_the_line(&self, by: TurnState) -> TurnState {
        let mut place = self.0.lock();
        match place.state {
            TurnState::Waiting => place.state = by,
            TurnState::Started | TurnState::Cancelled => {}
        }
        place.state
    }

    pub(super) fn retell(&self, words: &Words) -> bool {
        let mut place = self.0.lock();
        match place.state {
            TurnState::Waiting => {
                place.retold = Some(words.clone());
                true
            }
            TurnState::Started | TurnState::Cancelled => false,
        }
    }

    // Taken with the start, so news either reaches this turn's text or stays for the next one.
    pub(crate) fn start_retold(&self) -> Option<Words> {
        self.starts().then(|| self.0.lock().retold.take()).flatten()
    }

    pub(super) fn cancel(&self) -> TurnState {
        self.leave_the_line(TurnState::Cancelled)
    }

    pub(crate) fn starts(&self) -> bool {
        match self.leave_the_line(TurnState::Started) {
            TurnState::Started => true,
            TurnState::Waiting | TurnState::Cancelled => false,
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        match self.state() {
            TurnState::Cancelled => true,
            TurnState::Waiting | TurnState::Started => false,
        }
    }
}

#[must_use = "a delivery stays pending and replays at boot until its ticket is settled"]
pub(crate) struct DeliveryTicket {
    conversation: ConversationKey,
    delivered: Delivered,
    store: Option<Arc<WakeStore>>,
}

impl std::fmt::Debug for DeliveryTicket {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeliveryTicket")
            .field("conversation", &self.conversation)
            .field("delivered", &self.delivered)
            .finish_non_exhaustive()
    }
}

#[must_use = "a fired wake is delivered by admitting its turn with the ticket in its dispositions"]
pub(crate) struct Delivery {
    pub(crate) fired: Fired,
    pub(crate) ticket: DeliveryTicket,
}

#[must_use = "an ended job is reported by admitting its notice with the ticket in its dispositions"]
pub(crate) struct JobNotice {
    pub(crate) report: JobReport,
    pub(crate) ticket: DeliveryTicket,
}

#[derive(Clone)]
pub(crate) enum JobReport {
    Restored(Box<RestoredJob>),
    Finished(Box<FinishedJob>),
}

#[derive(Clone)]
pub(crate) struct RestoredJob {
    pub(crate) row: JobRow,
    pub(crate) anchor: Option<Anchor>,
    pub(crate) withdrawal: Withdrawal,
}

impl From<JobRow> for RestoredJob {
    fn from(row: JobRow) -> Self {
        Self {
            anchor: Anchor::restored(row.anchor.clone()),
            row,
            withdrawal: Withdrawal::default(),
        }
    }
}

impl JobReport {
    pub(crate) fn id(&self) -> JobId {
        match self {
            Self::Restored(job) => job.row.id,
            Self::Finished(job) => job.id(),
        }
    }

    pub(crate) fn anchor(&self) -> Option<&Anchor> {
        match self {
            Self::Restored(job) => job.anchor.as_ref(),
            Self::Finished(job) => Some(job.anchor()),
        }
    }

    pub(crate) fn withdrawal(&self) -> &Withdrawal {
        match self {
            Self::Restored(job) => &job.withdrawal,
            Self::Finished(job) => job.withdrawal(),
        }
    }

    pub(super) fn durable(&self) -> bool {
        match self {
            Self::Restored(_) => true,
            Self::Finished(job) => job.durable(),
        }
    }

    pub(crate) fn is_stopped_by(&self, request: &CancelRequest) -> bool {
        self.anchor()
            .is_some_and(|anchor| anchor.is_stopped_by(request))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DeliveryDisposition {
    Handled,
    Orphaned,
    Refused,
    Rejected,
    // Running this turn again could repeat its work or pay for its answers twice, so only this text is owed.
    Unposted(String),
}

pub(crate) struct TickEnd {
    pub(crate) wake: WakeId,
    pub(crate) result: TickResult,
}

pub(crate) enum TickResult {
    Rearmed,
    Skipped,
    Fired(Box<Delivery>),
    Gone,
    Panicked,
}

#[must_use = "restored deliveries are admitted when serving starts"]
pub(crate) struct Replay {
    pub(crate) wakes: Vec<Delivery>,
    pub(crate) jobs: Vec<JobNotice>,
}

impl DeliveryTicket {
    pub(super) const fn issue(
        conversation: ConversationKey,
        delivered: Delivered,
        store: Option<Arc<WakeStore>>,
    ) -> Self {
        Self {
            conversation,
            delivered,
            store,
        }
    }

    pub(super) fn settled(mut self) -> (ConversationKey, Delivered) {
        self.store = None;
        (self.conversation.clone(), self.delivered)
    }

    pub(crate) fn settle(
        mut self,
        disposition: DeliveryDisposition,
    ) -> Result<Option<String>, StoreFailed> {
        match self.store.take() {
            Some(store) => store.settle(self, disposition),
            None => Ok(None),
        }
    }
}

impl Drop for DeliveryTicket {
    fn drop(&mut self) {
        if let Some(store) = self.store.take() {
            store.reoffer(self.delivered, SystemTime::now());
        }
    }
}

impl Dispositions {
    pub(crate) fn with_delivery(mut self, ticket: Option<DeliveryTicket>) -> Self {
        self.deliveries.extend(ticket);
        self
    }

    pub(crate) async fn settle(&mut self, disposition: DeliveryDisposition) -> Vec<String> {
        let mut removals = Vec::new();
        for ticket in self.deliveries.drain(..) {
            let disposition = disposition.clone();
            if let Ok(Ok(Some(removal))) =
                dekopon_concurrency::offload(move || ticket.settle(disposition)).await
            {
                removals.push(removal);
            }
        }
        removals
    }
}
