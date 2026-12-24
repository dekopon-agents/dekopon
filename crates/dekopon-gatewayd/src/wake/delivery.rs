use std::{sync::Arc, time::SystemTime};

use dekopon_agent::wake::WakeId;
use dekopon_process::JobId;

use super::{Anchor, Fired, WakeStore};
use crate::{
    collection::Dispositions,
    jobs::{FinishedJob, Withdrawal},
    store::{ConversationKey, JobRow, StoreFailed},
    transport::CancelRequest,
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Delivered {
    Wake(WakeId),
    Job(JobId),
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

    pub(crate) fn settle(mut self, disposition: DeliveryDisposition) -> Result<(), StoreFailed> {
        match self.store.take() {
            Some(store) => store.settle(self, disposition),
            None => Ok(()),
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

    pub(crate) async fn settle(&mut self, disposition: DeliveryDisposition) {
        for ticket in self.deliveries.drain(..) {
            let disposition = disposition.clone();
            drop(dekopon_concurrency::offload(move || ticket.settle(disposition)).await);
        }
    }
}
