use std::{sync::Arc, time::SystemTime};

use dekopon_agent::wake::WakeId;
use dekopon_concurrency::Mutex;
use dekopon_model_token_governor::Refusal;
use dekopon_process::JobId;

use super::{Anchor, Fired, WakeOperation, WakeStore, store::WakeTrace};
use crate::{
    collection::Dispositions,
    jobs::{FinishedJob, Withdrawal},
    pr_subscription::CommentKey,
    store::{CameDue, ConversationKey, JobPhase, JobRow, Owed, StoreFailed, WaitLine},
    transport::{CancelRequest, MAX_OUTBOUND_TEXT_BYTES, ReplyTarget},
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

#[derive(Clone)]
pub(crate) struct WakeTurn(Arc<Turn>, Option<Arc<WakeTrace>>);

struct Turn {
    place: Mutex<TurnState>,
    admission: std::sync::OnceLock<Result<Vec<CommentKey>, StoreFailed>>,
}

impl Default for WakeTurn {
    fn default() -> Self {
        Self(
            Arc::new(Turn {
                place: Mutex::new("wake.turn", TurnState::Waiting),
                admission: Default::default(),
            }),
            None,
        )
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
    pub(super) fn with_trace(self, trace: Option<WakeTrace>) -> Self {
        Self(self.0, trace.map(Arc::new))
    }

    pub(super) fn admit(
        &self,
        save: impl FnOnce() -> Result<Vec<CommentKey>, StoreFailed>,
    ) -> Result<(), StoreFailed> {
        self.0
            .admission
            .get_or_init(save)
            .as_ref()
            .map(|_| ())
            .map_err(|error| *error)
    }

    pub(super) fn consumed(&self) -> Option<&[CommentKey]> {
        match self.0.admission.get()? {
            Ok(keys) => Some(keys),
            Err(StoreFailed) => None,
        }
    }

    pub(crate) fn admitted(&self) -> bool {
        self.consumed().is_some()
    }

    pub(super) fn state(&self) -> TurnState {
        *self.0.place.lock()
    }

    fn leave_the_line(&self, by: TurnState) -> TurnState {
        let mut place = self.0.place.lock();
        match *place {
            TurnState::Waiting => *place = by,
            TurnState::Started | TurnState::Cancelled => return *place,
        }
        drop(place);
        if by == TurnState::Started
            && let Some(trace) = &self.1
        {
            trace.record(WakeOperation::Started);
        }
        by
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
    pub(super) files: Vec<Arc<crate::jobs::JobFile>>,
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
    pub(crate) due: CameDue,
    pub(crate) owed: Owed,
    pub(crate) ticket: DeliveryTicket,
}

impl JobNotice {
    pub(crate) fn into_note(self) -> Option<(String, DeliveryTicket)> {
        let late = super::late_note(Some(self.due), SystemTime::now());
        match self.report {
            JobReport::Finished(job) => Some((job.message(&late).text, self.ticket)),
            JobReport::Restored(_) => None,
        }
    }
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

impl JobReport {
    pub(super) fn restored(room: Option<super::SlackRoom>, row: JobRow) -> Self {
        let mut anchor = Anchor::restored(row.anchor.clone());
        if let Some(room) = room {
            anchor = anchor.map(|anchor| anchor.in_room(room, None));
        }
        Self::Restored(Box::new(RestoredJob {
            anchor,
            row,
            withdrawal: Withdrawal::default(),
        }))
    }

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

    pub(super) fn files(&self) -> &[Arc<crate::jobs::JobFile>] {
        match self {
            Self::Restored(_) => &[],
            Self::Finished(job) => job.files(),
        }
    }

    pub(super) fn promised(&self) -> Option<Promised> {
        let single = match self {
            Self::Restored(job) => Some((job.row.id, job.row.phase == JobPhase::Running)),
            Self::Finished(job) => job.files().is_empty().then_some((job.id(), false)),
        };
        let files = self
            .files()
            .iter()
            .map(|file| (file.id, file.interrupted()));
        Some(Promised::jobs(
            &self.anchor()?.reply,
            single.into_iter().chain(files),
        ))
    }

    pub(crate) fn is_stopped_by(&self, request: &CancelRequest) -> bool {
        self.anchor()
            .is_some_and(|anchor| anchor.is_stopped_by(request))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DeliveryDisposition {
    Handled,
    Unread,
    Orphaned,
    Refused,
    Rejected,
    // Running this turn again could repeat its work or pay for its answers twice, so only this text is owed.
    Unposted(String),
    OverBudget { until: SystemTime, line: WaitLine },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Announced {
    InChat,
    Silent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Promised {
    Reminder {
        note: String,
        announced: Announced,
    },
    Job {
        reply: ReplyTarget,
        list: String,
        ended: usize,
        interrupted: usize,
    },
}

impl Promised {
    fn jobs(reply: &ReplyTarget, jobs: impl Iterator<Item = (JobId, bool)>) -> Self {
        let mut list = String::new();
        let (mut ended, mut interrupted) = (0, 0);
        for (id, cut) in jobs {
            interrupted += usize::from(cut);
            ended += usize::from(!cut);
            if list.len() >= MAX_OUTBOUND_TEXT_BYTES {
                continue;
            }
            if !list.is_empty() {
                list.push(' ');
            }
            if cut {
                list.push_str(&format!("The restart interrupted job {id}."));
            } else {
                list.push_str(&format!("Job {id} ended."));
            }
        }
        Self::Job {
            reply: reply.clone(),
            list,
            ended,
            interrupted,
        }
    }

    pub(crate) const fn announced(&self) -> Announced {
        match self {
            Self::Reminder { announced, .. } => *announced,
            Self::Job { .. } => Announced::InChat,
        }
    }

    pub(crate) fn waits(&self, refusal: &Refusal) -> String {
        let refusal = refusal.for_waiting_work();
        self.line(&match self {
            Self::Reminder { .. } => format!("{refusal} I'll work on it then."),
            Self::Job { .. } => format!("{refusal} I'll look at it then."),
        })
    }

    pub(crate) fn ends(&self, refusal: &Refusal) -> String {
        self.line(&refusal.for_waiting_work().to_string())
    }

    fn line(&self, reason: &str) -> String {
        match self {
            Self::Reminder { note, .. } => super::reminder_text(note, reason),
            Self::Job {
                reply,
                list,
                ended,
                interrupted,
            } => {
                let line = format!("{list}\n\n{reason}");
                if line.len() <= MAX_OUTBOUND_TEXT_BYTES && reply.fits_one_message()(&line) {
                    return line;
                }
                reply.bound_to_one_message(&format!(
                    "Of {} jobs, {ended} finished and the restart interrupted {interrupted}. See `jobs` for details.\n\n{reason}",
                    ended + interrupted
                ))
            }
        }
    }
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
            files: Vec::new(),
        }
    }

    pub(crate) fn reports_jobs(&self) -> bool {
        !self.files.is_empty()
    }

    pub(crate) fn files(&self) -> &[Arc<crate::jobs::JobFile>] {
        &self.files
    }

    pub(crate) fn wait_for_agent(mut self) -> Result<(), StoreFailed> {
        match (self.store.take(), self.delivered) {
            (Some(store), Delivered::Wake(id)) => store.wait_for_agent(id),
            (Some(_), Delivered::Job(_)) | (None, _) => Ok(()),
        }
    }

    pub(crate) fn park(mut self) {
        self.store = None;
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

    pub(crate) async fn promised(&self) -> Option<(Promised, Option<WaitLine>)> {
        let (store, delivered) = (Arc::clone(self.store.as_ref()?), self.delivered);
        match dekopon_concurrency::offload(move || store.promised(delivered)).await {
            Ok(promised) => promised,
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_wake_unread",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
                None
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_list_that_leaves_no_room_for_the_reason_becomes_counts() {
        let chat = ReplyTarget::Telegram {
            chat_id: 1,
            reply_to: None,
            message_thread_id: None,
        };
        let reason = "It resets in 1 hour. I'll look at it then.";
        for (target, total) in [(chat, 200), (ReplyTarget::Check, 900)] {
            let jobs = (1..=total).map(|id| (JobId::new(id), id % 3 == 0));
            let line = Promised::jobs(&target, jobs).line(reason);
            assert_eq!(
                line,
                format!(
                    "Of {total} jobs, {} finished and the restart interrupted {}. See `jobs` for details.\n\n{reason}",
                    total - total / 3,
                    total / 3
                )
            );
        }
    }
}
