use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use dekopon_agent::arrival::{
    AnswerBy, Arrival as _, Cause, Opening, ResultFor, RunsAs, Shown, StoppedJob as ToldJob,
};
use dekopon_agent::attachment::{AttachmentLimit, ChatAssetInputs, ReplyAttachments};
use dekopon_agent::receipt::Sent;
use dekopon_agent::{BrokerLeg, IdSequence, current_trace_parent};
use dekopon_broker_protocol::{DeliveryIdentity, TraceParent, Trigger};
use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore, Sender, TryAcquireError};
use dekopon_core::{
    AgentId, SpanOutcome,
    spool::{CopyStatus, Receipt},
};
use dekopon_process::{
    CallBudget, CancelHandle, CancelSignal, ExitCode, JobId, JobOutcome, JobState, JobSummary,
    Limits as ShellLimits, SubagentId, SubagentReport, TreeContext,
};
use dekopon_shell::{
    FINISHED_JOBS, Interpreter, JobControl, JobOutput, JobProgress, JobRead, JobRefusal, JobResult,
    JobRoom, JobSeed, JobWait, StartedSeed,
};
use tokio::sync::oneshot;

use crate::{
    asset::{AssetAccess, SessionAssets},
    calls::{Caller, TurnCalls},
    children::{HelperId, HelperTurn, Refused, Subagent},
    config::ResolvedBroker,
    conversation::{ConversationKey, StateOwner},
    follow::BidTime,
    gateway::{
        quiet::Activity,
        stop::{StoppedChildren, prefix},
    },
    routes::BoundRoute,
    spools::Live,
    transport::{
        CancelRequest, InboundMessage, MAX_INBOUND_TEXT_BYTES, MessageId, OwnerStop, floor_boundary,
    },
    wake::{Anchor, JobReport},
};

mod files;
pub(crate) use files::JobFile;

const WAIT_SLICE: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobOwner {
    transport: String,
    conversation: String,
    pub(crate) subject: StateOwner,
    keeper: Keeper,
}

#[derive(
    Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize,
)]
struct RunId(u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
enum Keeper {
    Conversation,
    Run(RunId),
}

impl Keeper {
    fn holds_a_stop(self) -> bool {
        match self {
            Self::Conversation => true,
            Self::Run(_) => false,
        }
    }

    fn has_ended(self, runs: &BTreeMap<RunId, Option<HelperId>>) -> bool {
        match self {
            Self::Conversation => false,
            Self::Run(run) => !runs.contains_key(&run),
        }
    }
}

impl JobOwner {
    pub(crate) fn from_claim(claim: &dekopon_broker_protocol::Attestation) -> Option<Self> {
        let scope = claim.scope.as_ref()?;
        Some(Self {
            transport: scope.transport.to_string(),
            conversation: scope.conversation.key(),
            subject: StateOwner::new(
                crate::wake::state_subject(&claim.subjects),
                claim.comment.as_ref().map(|origin| &origin.principal),
            ),
            keeper: Keeper::Conversation,
        })
    }

    pub(crate) fn bytes(&self) -> usize {
        self.transport.len() + self.conversation.len() + self.subject.bytes()
    }

    pub(crate) fn of(message: &InboundMessage) -> Self {
        Self {
            transport: message.transport.clone(),
            conversation: message.conversation.key(),
            subject: message.state_owner(),
            keeper: Keeper::Conversation,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stop {
    Killed,
    Cancelled,
    Shutdown,
}

#[derive(Clone)]
pub(crate) enum MayAsk {
    Granted(CallBudget),
    Ungranted,
}

impl MayAsk {
    fn answers(&self) -> AnswerBy {
        match self {
            Self::Granted(calls) if !calls.is_spent() => AnswerBy::Message,
            Self::Granted(_) | Self::Ungranted => AnswerBy::FinalAnswer,
        }
    }
}

struct Attached {
    note: Arc<Mutex<dekopon_process::SubagentSummary>>,
    id: Option<SubagentId>,
    child: Weak<Subagent>,
    may_ask: MayAsk,
}

enum RowState {
    Running {
        subagents: Vec<Attached>,
        progress: JobProgress,
    },
    Finished {
        result: Arc<JobResult>,
        scope: Option<Arc<AssetAccess>>,
        ended: Instant,
    },
}

#[derive(Clone)]
pub(crate) struct History {
    pub key: ConversationKey,
    pub access: AssetAccess,
}

pub(crate) struct Starter<'a> {
    pub trace: Option<TraceParent>,
    pub tree: &'a TreeContext,
    pub job: Option<JobId>,
    pub invitation: Option<&'a crate::follow::RunningInvitation>,
    pub history: Option<History>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Report {
    NotOwed,
    Foreground,
    Owed,
    WithScript,
    WithModel,
    WithTurn,
}

impl Report {
    const fn is_owed(self) -> bool {
        match self {
            Self::Owed => true,
            Self::NotOwed
            | Self::Foreground
            | Self::WithScript
            | Self::WithModel
            | Self::WithTurn => false,
        }
    }

    const fn awaiting_collection(self) -> bool {
        match self {
            Self::Owed | Self::Foreground => true,
            Self::NotOwed | Self::WithScript | Self::WithModel | Self::WithTurn => false,
        }
    }
}

pub(crate) enum ScriptDelivery {
    Admitted,
    Refused,
    Done,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Caught {
    Running,
    Unreported,
}

pub(crate) struct StoppedJob {
    pub(crate) id: JobId,
    pub(crate) script: String,
    pub(crate) children: StoppedChildren,
    pub(crate) was_ending: bool,
    anchor: Anchor,
}

impl StoppedJob {
    pub(crate) fn into_message(self) -> InboundMessage {
        self.anchor.job_inbound(self.id, String::new(), None)
    }
}

#[derive(Clone)]
enum TellTo {
    Conversation(ConversationKey),
    Chat(String),
}

struct Untold {
    to: TellTo,
    caught: Caught,
    owner: JobOwner,
    text: Arc<str>,
    started_in: AssetAccess,
}

#[derive(Default)]
pub(crate) struct UntoldStops {
    jobs: BTreeMap<JobId, Untold>,
    retired: Retire,
}

#[derive(Default)]
pub(crate) struct Retire {
    files: BTreeMap<JobId, Arc<JobFile>>,
}

impl Retire {
    pub(crate) fn append(&mut self, mut other: Self) {
        self.files.append(&mut other.files);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }
}

impl Drop for Retire {
    fn drop(&mut self) {
        for file in self.files.values() {
            file.remove();
        }
    }
}

impl UntoldStops {
    // The conversation's key outlives a change of speaker or grants, so a job's script goes only to
    // a turn that shares the history it was started in.
    pub(crate) fn told_to(
        &self,
        access: &AssetAccess,
        speaker: &JobOwner,
    ) -> impl Iterator<Item = Opening> {
        let (mut stopped, mut readable, mut kept) = (Vec::new(), Vec::new(), Vec::new());
        for (&id, job) in &self.jobs {
            let named = match job.caught {
                Caught::Running => &mut stopped,
                Caught::Unreported if job.owner == *speaker => &mut readable,
                Caught::Unreported => &mut kept,
            };
            named.push(ToldJob {
                id,
                script: job
                    .started_in
                    .shares_history_with(access)
                    .then(|| job.text.to_string()),
            });
        }
        let dropped = |jobs, result| Opening::ReportsDropped { jobs, result };
        [
            (!stopped.is_empty()).then_some(Opening::JobsStopped(stopped)),
            (!readable.is_empty()).then(|| dropped(readable, ResultFor::Speaker)),
            (!kept.is_empty()).then(|| dropped(kept, ResultFor::Starter)),
        ]
        .into_iter()
        .flatten()
    }
}

struct Row {
    id: JobId,
    starter: Option<JobId>,
    history: Option<History>,
    owner: JobOwner,
    anchor: Anchor,
    text: Arc<str>,
    state: RowState,
    started: Instant,
    turn_received_at: BidTime,
    invitation: Option<crate::follow::RunningInvitation>,
    ended_by_invitation: Option<Retire>,
    cancel: Option<CancelHandle>,
    stop: Option<Stop>,
    waiters: usize,
    pending_spool: Option<Live>,
    report: Report,
    file: Option<Arc<JobFile>>,
    recovered: Option<Duration>,
}

impl Row {
    fn is_stopped_by(&self, request: &CancelRequest) -> bool {
        self.owner.transport == request.transport
            && self.owner.subject.drn() == request.subject
            && request.place.is(self.anchor.conversation())
    }

    fn untold(&self, caught: Caught, chat: Option<&str>) -> Option<(JobId, Untold)> {
        let History { key, access } = self.history.clone()?;
        let untold = Untold {
            to: chat.map_or(TellTo::Conversation(key), |chat| {
                TellTo::Chat(chat.to_owned())
            }),
            caught,
            owner: self.owner.clone(),
            text: Arc::clone(&self.text),
            started_in: access,
        };
        Some((self.id, untold))
    }

    fn is_running(&self) -> bool {
        match self.state {
            RowState::Running { .. } => true,
            RowState::Finished { .. } => false,
        }
    }

    fn caught_by_stop(
        &mut self,
        children: Option<&mut StoppedChildren>,
        retired: &mut Retire,
    ) -> Option<Caught> {
        if self.stop_running(Stop::Cancelled, children, retired) {
            return Some(Caught::Running);
        }
        self.report.is_owed().then(|| {
            self.report = Report::NotOwed;
            if let Some(file) = self.file.take() {
                retired.files.insert(file.id, file);
            }
            Caught::Unreported
        })
    }

    fn stop_running(
        &mut self,
        stop: Stop,
        children: Option<&mut StoppedChildren>,
        retired: &mut Retire,
    ) -> bool {
        match self.state {
            RowState::Running { .. } => {
                if let Some(children) = children {
                    children.stop(self.live());
                } else {
                    for child in self.live() {
                        child.stop();
                    }
                }
                if *self.stop.get_or_insert(stop) != Stop::Shutdown
                    && let Some(file) = self.file.take()
                {
                    retired.files.insert(file.id, file);
                }
                if let Some(handle) = &self.cancel {
                    handle.cancel();
                }
                true
            }
            RowState::Finished { .. } => false,
        }
    }

    fn attached(&self) -> impl DoubleEndedIterator<Item = (Arc<Subagent>, &Attached)> {
        let children = match &self.state {
            RowState::Running { subagents, .. } => subagents.as_slice(),
            RowState::Finished { .. } => &[],
        };
        children
            .iter()
            .filter_map(|entry| Some((entry.child.upgrade()?, entry)))
    }

    fn live(&self) -> impl DoubleEndedIterator<Item = Arc<Subagent>> {
        self.attached().map(|(child, _)| child)
    }

    fn invitation_ended(&self) -> bool {
        self.invitation
            .as_ref()
            .is_some_and(|invitation| invitation.signal.is_cancelled())
    }

    fn takes_questions(&self) -> Result<(), MessageRefusal> {
        if let Keeper::Run(_) = self.owner.keeper {
            return Err(MessageRefusal::ParentBusy);
        }
        if self.invitation_ended() {
            return Err(MessageRefusal::InvitationEnded);
        }
        match self.state {
            RowState::Running { .. } if self.stop.is_none() => {}
            RowState::Running { .. } | RowState::Finished { .. } => {
                return Err(MessageRefusal::ParentBusy);
            }
        }
        if self.waiters > 0 {
            return Err(MessageRefusal::ParentWaiting);
        }
        Ok(())
    }

    fn answers(&self, may_ask: &MayAsk) -> AnswerBy {
        match self.takes_questions() {
            Ok(()) => may_ask.answers(),
            Err(_not_now) => AnswerBy::FinalAnswer,
        }
    }

    fn subagents(
        &self,
        now: Instant,
        include: impl Fn(&Attached) -> bool,
    ) -> Vec<dekopon_process::SubagentSummary> {
        match &self.state {
            RowState::Running { subagents, .. } => {
                let mut notes = dekopon_process::SubagentNotes::default();
                for entry in subagents.iter().filter(|entry| include(entry)) {
                    let mut summary = entry.note.lock().clone();
                    summary.details.remaining =
                        entry.child.upgrade().and_then(|child| child.remaining(now));
                    notes.update(summary);
                }
                notes.snapshot()
            }
            RowState::Finished { result, .. } => result.subagents.clone(),
        }
    }

    fn summary(&self, now: Instant) -> JobSummary {
        JobSummary {
            id: self.id,
            subagents: self.subagents(now, |_| true),
            state: match &self.state {
                RowState::Running { .. } => JobState::Running {
                    elapsed: now.saturating_duration_since(self.started),
                },
                RowState::Finished { result, ended, .. } => JobState::Finished {
                    outcome: result.outcome,
                    exit: result.exit,
                    after: self
                        .recovered
                        .unwrap_or_else(|| ended.saturating_duration_since(self.started)),
                },
            },
            text: Arc::clone(&self.text),
        }
    }
}

struct Table {
    rows: VecDeque<Row>,
    next: u64,
    runs: BTreeMap<RunId, Option<HelperId>>,
    next_run: u64,
    sealed: bool,
    last_ended: Option<tokio::time::Instant>,
}

impl Table {
    fn allocate(&mut self) -> Result<JobId, JobRefusal> {
        let id = JobId::new(self.next);
        self.next = self.next.checked_add(1).ok_or(JobRefusal::Unserved)?;
        Ok(id)
    }

    fn insert(
        &mut self,
        (id, text): (JobId, Arc<str>),
        (owner, turn_received_at): (JobOwner, BidTime),
        anchor: &Anchor,
        started: Instant,
        state: RowState,
    ) -> &mut Row {
        self.rows.push_back_mut(Row {
            id,
            starter: None,
            history: None,
            owner,
            anchor: anchor.clone(),
            text,
            state,
            started,
            turn_received_at,
            invitation: None,
            ended_by_invitation: None,
            cancel: None,
            stop: None,
            waiters: 0,
            pending_spool: None,
            report: Report::NotOwed,
            file: None,
            recovered: None,
        })
    }

    fn trim_results(&mut self) {
        let runs = &self.runs;
        let held = |row: &Row| row.waiters > 0 || row.ended_by_invitation.is_some();
        self.rows.retain(|row| match row.state {
            RowState::Running { .. } => true,
            RowState::Finished { .. } => held(row) || !row.owner.keeper.has_ended(runs),
        });
        while self.rows.len() > FINISHED_JOBS {
            let finished =
                self.rows
                    .iter()
                    .enumerate()
                    .filter_map(|(index, row)| match row.state {
                        RowState::Running { .. } => None,
                        RowState::Finished { ended, .. } => Some((index, ended, held(row))),
                    });
            if finished.clone().count() <= FINISHED_JOBS {
                break;
            }
            let Some((index, ..)) = finished
                .filter(|(_, _, held)| !held)
                .min_by_key(|(_, ended, _)| *ended)
            else {
                break;
            };
            self.rows.remove(index);
        }
    }

    fn no_longer_owes(&self, id: JobId) -> bool {
        self.rows
            .iter()
            .any(|row| row.id == id && !row.report.is_owed())
    }

    fn owned(&mut self, owner: &JobOwner, id: JobId) -> Result<&mut Row, JobRefusal> {
        self.rows
            .iter_mut()
            .find(|row| row.id == id && row.owner == *owner)
            .ok_or(JobRefusal::NotYours(id))
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "owner: Jobs; the condvar needs its raw mutex; bound: every wait is wait_for a WAIT_SLICE, re-checking cancellation and the deadline"
)]
pub(crate) struct Jobs {
    table: parking_lot::Mutex<Table>,
    ended: parking_lot::Condvar,
    permits: Semaphore<Refuse>,
    maximum: usize,
    pub(crate) thread_owner: Arc<crate::threads::Owner>,
    notices: Sender<Arrived, Refuse>,
    notice_receiver: Mutex<Option<dekopon_concurrency::Receiver<Arrived>>>,
    folder: Arc<crate::session::Folder>,
    ended_jobs: Option<Arc<crate::wake::WakeStore>>,
    untold_stops: Mutex<BTreeMap<JobId, Untold>>,
}

enum Execution {
    Background,
    Foreground,
}

fn record_finish(
    anchor: &Anchor,
    id: JobId,
    result: &JobResult,
    after: Duration,
    execution: Execution,
) {
    let foreground = match execution {
        Execution::Background => false,
        Execution::Foreground => true,
    };
    tracing::info!(name: "job.finished", target: "job", {
        job.id = %id,
        job.foreground = foreground,
        job.outcome = result.outcome.as_str(),
        job.exit_code = result.exit.get(),
        agent = %anchor.agent(),
        conversation.id = %anchor.conversation().key(),
        subject = %anchor.subject().canonical(),
        duration_ms = after.as_millis() as u64,
    }, "job.finished");
}

impl Jobs {
    #[expect(
        clippy::disallowed_types,
        reason = "owner: Jobs; the condvar needs its raw mutex; bound: every wait is wait_for a WAIT_SLICE, re-checking cancellation and the deadline"
    )]
    pub(crate) fn new(maximum: usize, thread_owner: Arc<crate::threads::Owner>) -> Self {
        let (notices, receiver) =
            dekopon_concurrency::Queue::refusing("jobs.notices", maximum.saturating_mul(2));
        Self {
            table: parking_lot::Mutex::new(Table {
                rows: VecDeque::with_capacity(maximum),
                next: 1,
                runs: BTreeMap::new(),
                next_run: 0,
                sealed: false,
                last_ended: None,
            }),
            ended: parking_lot::Condvar::new(),
            permits: Semaphore::refusing("jobs.slots", maximum),
            maximum,
            thread_owner,
            notices,
            notice_receiver: Mutex::new("jobs.notice_receiver", Some(receiver)),
            folder: crate::session::Folder::new(None),
            ended_jobs: None,
            untold_stops: Mutex::new("jobs.untold_stops", BTreeMap::new()),
        }
    }

    pub(crate) fn with_folder(
        mut self,
        folder: Arc<crate::session::Folder>,
        after: Option<JobId>,
    ) -> Self {
        let reserved = folder.store.as_ref().map_or(0, |store| store.reserved_job);
        self.table.get_mut().next = reserved.max(after.map_or(0, JobId::get)).saturating_add(1);
        self.folder = folder;
        self
    }

    pub(crate) fn with_ended_jobs(mut self, store: Arc<crate::wake::WakeStore>) -> Self {
        self.ended_jobs = Some(store);
        self
    }

    pub(crate) const fn ended_jobs(&self) -> Option<&Arc<crate::wake::WakeStore>> {
        self.ended_jobs.as_ref()
    }

    #[expect(
        clippy::expect_used,
        reason = "the only consumer is serve, which consumes the gateway and takes this receiver once"
    )]
    pub(crate) fn take_arrivals(&self) -> dekopon_concurrency::Receiver<Arrived> {
        self.notice_receiver
            .lock()
            .take()
            .expect("one serve loop owns job notices")
    }

    #[cfg(test)]
    pub(crate) fn take_notices(&self) -> tests::Notices {
        tests::Notices(self.take_arrivals())
    }

    #[cfg(test)]
    pub(crate) fn admit(
        self: &Arc<Self>,
        (owner, turn_received_at): (JobOwner, Instant),
        anchor: Anchor,
        trace: Option<TraceParent>,
        text: Arc<str>,
        threads: &dekopon_process::ShellThreads,
    ) -> Result<Admitted, JobRefusal> {
        let starter = Starter {
            trace,
            tree: &TreeContext::new(ShellLimits::default(), CallBudget::new(1), threads.clone()),
            job: None,
            invitation: None,
            history: None,
        };
        self.admit_from(
            starter,
            (owner, turn_received_at),
            anchor,
            (text, JobProgress::default()),
        )
    }

    fn refusal(table: &Table, starter: &Starter<'_>, owner: &JobOwner) -> Option<JobRefusal> {
        let invitation_ended = starter
            .invitation
            .is_some_and(|invitation| invitation.signal.is_cancelled());
        if starter.tree.is_cancelled() || invitation_ended || owner.keeper.has_ended(&table.runs) {
            return Some(JobRefusal::Limit(dekopon_process::LimitExceeded::Cancelled));
        }
        table.sealed.then_some(JobRefusal::Off)
    }

    fn reserve(&self, starter: &Starter<'_>, owner: &JobOwner) -> Result<Slot, JobRefusal> {
        if let Some(refusal) = Self::refusal(&self.table.lock(), starter, owner) {
            return Err(refusal);
        }
        let permit = match self.permits.try_acquire() {
            Ok(permit) => permit,
            Err(TryAcquireError::Refused(_) | TryAcquireError::Closed(_)) => {
                return Err(JobRefusal::Full {
                    maximum: self.maximum,
                });
            }
        };
        let thread = self
            .thread_owner
            .reserve(starter.tree.shell_threads())
            .map_err(JobRefusal::Limit)?;
        Ok(Slot {
            permit,
            thread,
            started: Instant::now(),
        })
    }

    #[cfg(test)]
    pub(crate) fn admit_from(
        self: &Arc<Self>,
        starter: Starter<'_>,
        (owner, received): (JobOwner, Instant),
        anchor: Anchor,
        printed: (Arc<str>, JobProgress),
    ) -> Result<Admitted, JobRefusal> {
        let slot = self.reserve(&starter, &owner)?;
        self.admit_to(
            (slot, starter.tree.remaining()),
            (starter, Arc::default()),
            (owner, BidTime::Live(received.into())),
            anchor,
            printed,
        )
    }

    fn admit_to(
        self: &Arc<Self>,
        (
            Slot {
                permit,
                thread,
                started,
            },
            limit,
        ): (Slot, Duration),
        (starter, tally): (Starter<'_>, Arc<crate::progress::Tally>),
        (owner, turn_received_at): (JobOwner, BidTime),
        anchor: Anchor,
        (text, progress): (Arc<str>, JobProgress),
    ) -> Result<Admitted, JobRefusal> {
        let id = self.table.lock().allocate()?;
        let (handle, signal) = CancelSignal::pair();
        let file = JobFile::start(&self.folder, id, &anchor, (&text, &progress), limit)?;
        let mut table = self.table.lock();
        // A stop cancels the starter before it takes this lock, so a job it doesn't find is refused here.
        if let Some(refusal) = Self::refusal(&table, &starter, &owner) {
            drop(table);
            if let Some(file) = file {
                file.remove();
            }
            return Err(refusal);
        }
        let Starter {
            trace,
            tree: _,
            job,
            invitation,
            history,
        } = starter;
        let keeper = owner.keeper;
        let row = table.insert(
            (id, text),
            (owner, turn_received_at),
            &anchor,
            started,
            RowState::Running {
                subagents: Vec::new(),
                progress,
            },
        );
        row.file.clone_from(&file);
        row.starter = job;
        row.history = history;
        row.invitation = invitation.cloned();
        row.cancel = Some(handle);
        drop(table);
        Ok(Admitted {
            run: JobRun {
                tally,
                jobs: Arc::clone(self),
                id,
                keeper,
                anchor,
                file,
                completion: None,
                permit: Some(permit),
                trace: None,
                span: tracing::Span::none(),
            },
            starter: trace,
            signal,
            thread,
        })
    }

    fn finish(&self, run: &JobRun, ended: Ended, permit: Permit) {
        let activity = run.tally.summary();
        let id = run.id;
        let mut table = self.table.lock();
        let finished = (|| {
            let row = table.rows.iter_mut().find(|row| row.id == id)?;
            if row.stop.is_none() && row.invitation_ended() {
                // The Stop must own the removal even if the job sees the suspension before cancel_invitation.
                let mut retired = Retire::default();
                row.stop_running(Stop::Cancelled, None, &mut retired);
                row.ended_by_invitation = Some(retired);
            }
            let outcome = |row: &Row| match (row.stop, ended.ending) {
                (Some(Stop::Killed), _) => JobOutcome::Killed,
                (Some(Stop::Cancelled), _) => JobOutcome::Cancelled,
                (Some(Stop::Shutdown), _) if row.file.is_none() => JobOutcome::Cancelled,
                (Some(Stop::Shutdown), Ending::Abandoned) => JobOutcome::Interrupted,
                (Some(Stop::Shutdown), Ending::Ran { .. }) if ended.exit == ExitCode::CANCELLED => {
                    JobOutcome::Interrupted
                }
                (None, Ending::Abandoned) => JobOutcome::Failed,
                (None | Some(Stop::Shutdown), Ending::Ran { .. })
                    if ended.exit == ExitCode::SUCCESS =>
                {
                    JobOutcome::Succeeded
                }
                (None | Some(Stop::Shutdown), Ending::Ran { expired: true, .. })
                    if ended.exit == ExitCode::TIMEOUT =>
                {
                    JobOutcome::Deadline
                }
                (None | Some(Stop::Shutdown), Ending::Ran { .. }) => JobOutcome::Failed,
            };
            let now = Instant::now();
            let (scope, assets) = ended.assets.unzip();
            let mut subagents = dekopon_process::SubagentNotes::default();
            subagents.collect(&row.subagents(now, |entry| entry.id.is_some()));
            subagents.collect(&ended.subagents);
            let mut result = JobResult {
                failed_commands: ended.failed_commands,
                subagents: subagents.snapshot(),
                outcome: outcome(row),
                exit: ended.exit,
                output: ended.output,
                assets: assets.unwrap_or_default(),
                asset_errors: Vec::new(),
            };
            let after = now.saturating_duration_since(row.started);
            if let Some(file) = &run.file {
                parking_lot::MutexGuard::unlocked(&mut table, || file.end(&result, after));
            }
            let row = table.rows.iter_mut().find(|row| row.id == id)?;
            result.outcome = outcome(row);
            let result = Arc::new(result);
            if let Some(completion) = &run.completion {
                completion.publish(&result);
            }
            row.state = RowState::Finished {
                result: Arc::clone(&result),
                scope,
                ended: now,
            };
            row.cancel = None;
            let waited = row.waiters > 0;
            row.report = match (run.keeper, result.outcome) {
                (
                    Keeper::Conversation,
                    JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Deadline,
                ) => {
                    if waited {
                        row.report
                    } else {
                        Report::Owed
                    }
                }
                (
                    Keeper::Conversation,
                    JobOutcome::Cancelled | JobOutcome::Killed | JobOutcome::Interrupted,
                )
                | (Keeper::Run(_), _) => Report::NotOwed,
            };
            if waited || row.report.is_owed() {
                row.pending_spool = ended.spool;
            }
            Some((
                result,
                (waited, row.report.is_owed()),
                Arc::clone(&row.text),
                after,
                (row.turn_received_at, row.invitation.clone()),
            ))
        })();
        if run.keeper.holds_a_stop() {
            table.last_ended = Some(tokio::time::Instant::now());
        }
        table.trim_results();
        drop(permit);
        drop(table);
        let noticed = finished
            .as_ref()
            .is_some_and(|(_, (_, noticed), ..)| *noticed);
        self.ended.notify_all();
        if let Some((result, (waited, _), text, after, (turn_received_at, invitation))) = finished {
            let outcome = result.outcome;
            let ending = ended.ending.span_outcome(outcome);
            ending.record(&run.span);
            run.span.in_scope(|| {
                record_finish(&run.anchor, id, &result, after, Execution::Background);
                crate::summary::job(&text, result.output.last_line(), ending, activity);
            });
            tracing::debug!(
                name: "gateway.job.finished",
                { job.id = id.get(),
                agent = %run.anchor.agent(),
                job.outcome = outcome.as_str(),
                job.exit_code = result.exit.get(),
                job.waited = waited,
                job.output.bytes = result.output.receipt.bytes },
                "gateway.job.finished"
            );
            if noticed {
                let header = notice_header(id, result.exit, after.as_secs());
                let (body, metadata) = notice_body(header, &text, &result);
                self.announce(FinishedJob {
                    id,
                    anchor: run.anchor.clone(),
                    announcement: Announcement::Live {
                        script: prefix(&text),
                        body,
                        receipt: JobNotice { result, metadata },
                    },
                    trace: run.trace,
                    ended: std::time::SystemTime::now(),
                    withdrawal: Withdrawal::default(),
                    turn_received_at,
                    invitation,
                    files: run.file.iter().cloned().collect(),
                });
            }
        }
    }

    fn announce(&self, job: FinishedJob) {
        let message = job.message("");
        let id = job.id;
        let ticket = self.ended_jobs.as_ref().map(|store| store.hold_job(job));
        // A wait or a stop can come after the row finished and before the store held its notice.
        if self.table.lock().no_longer_owes(id) {
            self.collected(&[id]);
        }
        let notice = Notice::of(&message);
        if let Err(error) = self.notices.try_send(Arrived::Finished(message, ticket))
            && let Some(notice) = notice
        {
            tracing::debug!(name: "gateway.job.notice.unsent", %error, job.id = %id, "gateway.job.notice.unsent");
            notice.record(self.unheard());
        }
    }

    fn collected(&self, ids: &[JobId]) {
        let Some(store) = &self.ended_jobs else {
            return;
        };
        for id in ids {
            if let Err(crate::store::StoreFailed) = store.collected_job(*id) {
                dekopon_core::warn_event!(event: "gateway_job_record_failed", class: "store-failed");
            }
        }
    }

    pub(crate) const fn unheard(&self) -> &'static str {
        match self.ended_jobs {
            Some(_) => "reoffered",
            None => "dropped",
        }
    }

    #[cfg(test)]
    pub(crate) fn free_permits(&self) -> usize {
        self.permits.available_permits()
    }

    pub(crate) fn activity(&self) -> Activity {
        let table = self.table.lock();
        let running = table
            .rows
            .iter()
            .filter(|row| row.is_running() && row.owner.keeper.holds_a_stop())
            .count();
        Activity {
            running,
            last_ended: table.last_ended,
        }
    }

    pub(crate) fn list(&self, owner: &JobOwner) -> Vec<JobSummary> {
        let now = Instant::now();
        self.table
            .lock()
            .rows
            .iter()
            .filter(|row| row.owner == *owner)
            .map(|row| row.summary(now))
            .collect()
    }

    pub(crate) fn result(
        &self,
        owner: &JobOwner,
        id: JobId,
        reader: Option<&SessionAssets>,
    ) -> Result<JobRead, JobRefusal> {
        let mut table = self.table.lock();
        let row = table.owned(owner, id)?;
        let script = row.recovered.map(|_| Arc::clone(&row.text));
        let (mut result, scope) = match &row.state {
            RowState::Running { progress, .. } => {
                let progress = progress.clone();
                drop(table);
                return Ok(JobRead::Running(Box::new(progress.snapshot())));
            }
            RowState::Finished { result, scope, .. } => (Arc::clone(result), scope.clone()),
        };
        drop(table);
        if let Some(scope) = scope {
            let answer = Arc::make_mut(&mut result);
            answer.assets.retain_mut(|number| {
                let imported = reader
                    .ok_or(dekopon_model::asset::BlobError::Unauthorized)
                    .and_then(|assets| assets.job_asset(&scope, *number));
                match imported {
                    Ok(id) => {
                        *number = id;
                        true
                    }
                    Err(error) => {
                        answer
                            .asset_errors
                            .push(format!("job asset {number}: {error}"));
                        false
                    }
                }
            });
        }
        Ok(match script {
            Some(script) => JobRead::Recovered { script, result },
            None => JobRead::Finished(result),
        })
    }

    #[cfg(test)]
    pub(crate) fn wait(
        &self,
        owner: &JobOwner,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        self.wait_in(owner, ids, keep_waiting, None)
    }

    fn wait_in(
        &self,
        owner: &JobOwner,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
        context: Option<&JobContext>,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        let recording = context.map_or(&Recording::None, |ctx| &ctx.recording);
        let mut answers = Vec::with_capacity(ids.len());
        let mut held = Vec::with_capacity(ids.len());
        let mut table = self.table.lock();
        for &id in ids {
            match table.owned(owner, id) {
                Ok(row) => {
                    row.waiters += 1;
                    // Stop can see the finished row while the waiter has the table unlocked.
                    if let Recording::Turn(turn) = recording
                        && (row.is_running() || row.report.awaiting_collection())
                        && turn.waiting_for(id)
                    {
                        row.report = Report::WithScript;
                    }
                    held.push(id);
                    answers.push(None);
                }
                Err(refusal) => answers.push(Some(Err(refusal))),
            }
        }
        let mut waiters = Waiters {
            table,
            owner,
            ids: held,
        };
        let mut interrupted = false;
        let mut collected = Vec::new();
        let mut files = Vec::new();
        loop {
            let mut pending = false;
            for (answer, &id) in answers.iter_mut().zip(ids) {
                if answer.is_some() {
                    continue;
                }
                match waiters.table.owned(owner, id) {
                    Ok(row) => match &row.state {
                        RowState::Finished { result, scope, .. } => {
                            if let Recording::Turn(turn) = recording
                                && let Some((id, _)) = result.output.receipt.spool()
                            {
                                turn.spools.protect(id);
                            }
                            row.pending_spool = None;
                            if row.report != Report::WithTurn
                                && let Some(file) = row.file.take()
                            {
                                files.push(file);
                            }
                            if row.report != Report::WithTurn {
                                collected.push(id);
                                if row.report.awaiting_collection() {
                                    row.report = Report::NotOwed;
                                }
                            }
                            *answer = Some(Ok((Arc::clone(result), scope.clone())));
                        }
                        RowState::Running { .. } => pending = true,
                    },
                    Err(refusal) => *answer = Some(Err(refusal)),
                }
            }
            if !files.is_empty() {
                parking_lot::MutexGuard::unlocked(&mut waiters.table, || match recording {
                    Recording::Turn(turn) => turn.told_jobs(&files),
                    Recording::Job(parent) => files.iter().for_each(|file| parent.waited_for(file)),
                    Recording::None => files.iter().for_each(|file| file.remove()),
                });
                files.clear();
            }
            if !pending || interrupted {
                break;
            }
            if parking_lot::MutexGuard::unlocked(&mut waiters.table, keep_waiting) {
                self.ended.wait_for(&mut waiters.table, WAIT_SLICE);
            } else {
                // A job can finish with its notice suppressed while the callback has the table unlocked.
                interrupted = true;
            }
        }
        drop(waiters);
        self.collected(&collected);
        answers
            .into_iter()
            .zip(ids)
            .map(|(answer, &id)| match answer {
                None => Ok(JobWait::Interrupted),
                Some(Err(error)) => Err(error),
                Some(Ok((result, scope))) => {
                    if let Some(context) = context {
                        context.waited(id, &result, scope.as_deref());
                    }
                    Ok(JobWait::Exited(result))
                }
            })
            .collect()
    }

    pub(crate) fn cancel_invitation(
        &self,
        key: &str,
        invitation: u64,
        stop: &CancelRequest,
    ) -> UntoldStops {
        let mut table = self.table.lock();
        let mut untold = UntoldStops::default();
        let mut invited = BTreeSet::new();
        for row in &mut table.rows {
            if !row
                .invitation
                .as_ref()
                .is_some_and(|current| current.key == key && current.id == invitation)
            {
                continue;
            }
            invited.insert(row.id);
            let caught = if let Some(retired) = row.ended_by_invitation.take() {
                untold.retired.append(retired);
                Caught::Running
            } else if let Some(caught) = row.caught_by_stop(None, &mut untold.retired) {
                caught
            } else {
                continue;
            };
            match caught {
                Caught::Running => {
                    tracing::info!(name: "gateway.follow", { audit.event = "gateway.follow", operation = "job-stopped", stopper = %stop.subject, turn.owner = %row.owner.subject.drn(), invitation, job.id = %row.id }, "gateway.follow");
                }
                Caught::Unreported => {}
            }
            untold.jobs.extend(row.untold(caught, Some(key)));
        }
        drop(table);
        for (id, job) in self.untold_stops.lock().iter_mut() {
            if invited.contains(id) {
                job.to = TellTo::Chat(key.to_owned());
            }
        }
        if let Some(store) = &self.ended_jobs {
            store.withdraw_jobs(&mut untold.retired.files, |report| match report {
                JobReport::Finished(job) => job
                    .invitation
                    .as_ref()
                    .is_some_and(|under| under.key == key && under.id == invitation),
                JobReport::Restored(_) => false,
            });
        }
        untold
    }

    pub(crate) fn cancel_owner_work(
        &self,
        request: &CancelRequest,
        scope: OwnerStop,
    ) -> (Vec<StoppedJob>, UntoldStops) {
        let mut table = self.table.lock();
        let mut stopped = Vec::new();
        let mut untold = UntoldStops::default();
        for row in &mut table.rows {
            if !scope.includes_turn(row.turn_received_at, row.invitation.is_some())
                || !row.is_stopped_by(request)
            {
                continue;
            }
            let was_ending = row.stop.is_some();
            let mut children = StoppedChildren::default();
            let show = !was_ending && request.via == dekopon_agent::CancelVia::MainBox;
            let caught = row
                .caught_by_stop(show.then_some(&mut children), &mut untold.retired)
                .or_else(|| {
                    (row.report == Report::WithScript).then(|| {
                        row.report = Report::NotOwed;
                        Caught::Unreported
                    })
                });
            let Some(caught) = caught else {
                continue;
            };
            match caught {
                Caught::Running => stopped.push(StoppedJob {
                    id: row.id,
                    script: prefix(&row.text),
                    children,
                    was_ending,
                    anchor: row.anchor.clone(),
                }),
                Caught::Unreported => {}
            }
            untold.jobs.extend(row.untold(caught, None));
        }
        drop(table);
        if let Some(store) = &self.ended_jobs {
            let withdrawn = store.withdraw_jobs(&mut untold.retired.files, |report| {
                let in_scope = match report {
                    JobReport::Finished(job) => {
                        scope.includes_turn(job.turn_received_at, job.invitation.is_some())
                    }
                    // Its turn came before this start, and its stored row names no invitation.
                    JobReport::Restored(_) => true,
                };
                in_scope && report.is_stopped_by(request)
            });
            for report in withdrawn {
                let Some(anchor) = report.anchor() else {
                    continue;
                };
                let mut record = |id, script| {
                    stopped.push(StoppedJob {
                        id,
                        script,
                        children: StoppedChildren::default(),
                        was_ending: false,
                        anchor: anchor.clone(),
                    })
                };
                match &report {
                    JobReport::Finished(job) => {
                        for (id, script) in job.scripts() {
                            record(id, script.to_owned());
                            if request.via != dekopon_agent::CancelVia::MainBox {
                                break;
                            }
                        }
                    }
                    JobReport::Restored(job) => record(job.row.id, prefix(&job.row.script_head)),
                }
            }
        }
        (stopped, untold)
    }

    pub(crate) fn script_delivery(&self, ids: &BTreeSet<JobId>, delivery: ScriptDelivery) {
        if ids.is_empty() {
            return;
        }
        for row in &mut self.table.lock().rows {
            if ids.contains(&row.id) {
                match row.report {
                    Report::WithScript | Report::WithModel => {
                        row.report = match delivery {
                            ScriptDelivery::Admitted => Report::WithModel,
                            ScriptDelivery::Refused => Report::WithScript,
                            ScriptDelivery::Done => Report::NotOwed,
                        };
                    }
                    Report::NotOwed | Report::Foreground | Report::Owed | Report::WithTurn => {}
                }
            }
        }
    }

    pub(crate) fn report_taken(&self, id: JobId) {
        self.move_report(id, Report::Owed, Report::WithTurn);
    }

    pub(crate) fn report_refused(&self, id: JobId) {
        self.move_report(id, Report::WithTurn, Report::Owed);
    }

    fn move_report(&self, id: JobId, from: Report, to: Report) {
        let mut table = self.table.lock();
        if let Some(row) = table.rows.iter_mut().find(|row| row.id == id)
            && row.report == from
        {
            row.report = to;
            row.pending_spool = None;
        }
    }

    pub(crate) fn take_untold_stops(
        &self,
        key: &ConversationKey,
        chat: &str,
    ) -> Option<UntoldStops> {
        let stops: BTreeMap<_, _> = self
            .untold_stops
            .lock()
            .extract_if(.., |_, job| match &job.to {
                TellTo::Conversation(told) => told == key,
                TellTo::Chat(told) => told == chat,
            })
            .collect();
        (!stops.is_empty()).then_some(UntoldStops {
            jobs: stops,
            ..Default::default()
        })
    }

    pub(crate) fn keep_untold_stops(&self, stops: UntoldStops) -> Retire {
        self.untold_stops.lock().extend(stops.jobs);
        stops.retired
    }

    pub(crate) fn seal(&self) {
        let mut retired = Retire::default();
        let mut table = self.table.lock();
        table.sealed = true;
        for row in &mut table.rows {
            row.stop_running(Stop::Shutdown, None, &mut retired);
        }
    }

    pub(crate) fn kill(&self, owner: &JobOwner, id: JobId) -> Result<(), JobRefusal> {
        let mut retired = Retire::default();
        let mut table = self.table.lock();
        if !table
            .owned(owner, id)?
            .stop_running(Stop::Killed, None, &mut retired)
        {
            return Err(JobRefusal::Finished(id));
        }
        let mut group = BTreeSet::from([id]);
        // A job's row always comes after its starter's, so one pass reaches every descendant.
        for row in &mut table.rows {
            if row.starter.is_some_and(|starter| group.contains(&starter)) {
                group.insert(row.id);
                row.stop_running(Stop::Killed, None, &mut retired);
            }
        }
        Ok(())
    }

    fn kill_subagent(&self, owner: &JobOwner, id: HelperId) -> Result<(), JobRefusal> {
        let table = self.table.lock();
        let mut refusal = JobRefusal::NotYourSubagent(id);
        let address = id.to_string();
        for row in table.rows.iter().rev().filter(|row| row.owner == *owner) {
            match &row.state {
                RowState::Running { subagents, .. } => {
                    for entry in subagents.iter().rev() {
                        if entry.note.lock().details.id != address {
                            continue;
                        }
                        if entry.child.upgrade().is_some_and(|child| child.stop()) {
                            return Ok(());
                        }
                        refusal = JobRefusal::SubagentEnded(id);
                    }
                }
                RowState::Finished { result, .. } => {
                    if result
                        .subagents
                        .iter()
                        .any(|child| child.details.id == address)
                    {
                        refusal = JobRefusal::SubagentEnded(id);
                    }
                }
            }
        }
        Err(refusal)
    }

    pub(crate) fn answers(&self, job: Option<JobId>, child: &Arc<Subagent>) -> AnswerBy {
        let Some(id) = job else {
            return AnswerBy::FinalAnswer;
        };
        let table = self.table.lock();
        let Some(row) = table.rows.iter().find(|row| row.id == id) else {
            return AnswerBy::FinalAnswer;
        };
        row.attached()
            .find(|(live, _)| Arc::ptr_eq(child, live))
            .map_or(AnswerBy::FinalAnswer, |(_, entry)| {
                row.answers(&entry.may_ask)
            })
    }

    pub(crate) fn attach(
        &self,
        caller: Caller,
        turn: &HelperTurn,
        child: &Arc<Subagent>,
        may_ask: &MayAsk,
    ) -> AnswerBy {
        let Some(id) = caller.job() else {
            turn.foreground.attach(child);
            return AnswerBy::FinalAnswer;
        };
        let mut table = self.table.lock();
        let Some(row) = table.rows.iter_mut().find(|row| row.id == id) else {
            child.stop();
            return AnswerBy::FinalAnswer;
        };
        match row {
            Row {
                state: RowState::Running { subagents, .. },
                stop: None,
                ..
            } => {
                subagents.push(Attached {
                    note: Arc::clone(&child.note),
                    id: caller.subagent(),
                    child: Arc::downgrade(child),
                    may_ask: may_ask.clone(),
                });
            }
            Row { .. } => {
                child.stop();
            }
        }
        row.answers(may_ask)
    }

    #[cfg(test)]
    pub(crate) fn waiting_for(&self, id: JobId) -> bool {
        self.table
            .lock()
            .rows
            .iter()
            .any(|row| row.id == id && row.waiters > 0)
    }

    pub(crate) fn ask(
        &self,
        asker: SubagentId,
        text: String,
        asked_in: Option<TraceParent>,
        sent: Option<Sent>,
    ) -> Result<oneshot::Receiver<Landed>, MessageRefusal> {
        if text.trim().is_empty() {
            return Err(MessageRefusal::MissingText);
        }
        let id = asker.job();
        let (anchor, ended) = {
            let table = self.table.lock();
            let row = table
                .rows
                .iter()
                .find(|row| row.id == id)
                .ok_or(MessageRefusal::ParentBusy)?;
            row.takes_questions()?;
            let (child, _) = row
                .attached()
                .find(|(_, entry)| entry.id == Some(asker))
                .ok_or(MessageRefusal::ParentBusy)?;
            (row.anchor.clone(), child.ended())
        };
        let (landed, answer) = oneshot::channel();
        let question = Question {
            message: anchor.question_inbound(asker, text, asked_in, sent, ended),
            landed,
        };
        self.notices
            .try_send(Arrived::Asked(question))
            .map_err(|error| {
                tracing::debug!(name: "gateway.question.unsent", %error, job.id = %id, "gateway.question.unsent");
                MessageRefusal::ParentBusy
            })?;
        Ok(answer)
    }

    pub(crate) fn job_hint(
        &self,
        mut owner: JobOwner,
        parent: Option<HelperId>,
        id: JobId,
    ) -> String {
        let children = {
            let table = self.table.lock();
            table.rows.iter().find(|row| row.id == id).and_then(|row| {
                let helper = match row.owner.keeper {
                    Keeper::Conversation => None,
                    Keeper::Run(run) => Some((*table.runs.get(&run)?)?),
                };
                if helper != parent {
                    return None;
                }
                owner.keeper = row.owner.keeper;
                (row.owner == owner)
                    .then(|| row.subagents(Instant::now(), |entry| entry.id.is_some()))
            })
        };
        let describe = |child: &dekopon_process::SubagentSummary| {
            format!("{} {:?}", child.details.id, child.details.task)
        };
        let choices = match children.as_deref() {
            Some([one]) => describe(one),
            Some([one, two]) => format!("{} and {}", describe(one), describe(two)),
            Some([one, two, more @ ..]) => format!("{}, {} and {} more in `jobs`", describe(one), describe(two), more.len()),
            Some([]) | None => return "use `dekopon agent message s7 \"...\"` with a subagent ID from `jobs` or the question".to_owned(),
        };
        format!("job {id} has {choices}; message one by its ID")
    }

    fn asker(&self, id: SubagentId) -> Option<(Arc<Subagent>, RunsAs)> {
        let table = self.table.lock();
        let row = table.rows.iter().find(|row| row.id == id.job())?;
        let (child, _) = row.attached().find(|(_, entry)| entry.id == Some(id))?;
        let who = RunsAs {
            person: row.anchor.subject().clone(),
            agent: row.anchor.agent().clone(),
            cause: Cause::Asked,
        };
        Some((child, who))
    }
}

struct ReadQuestion {
    child: Weak<Subagent>,
    who: RunsAs,
    answers: u32,
}

pub(crate) struct TurnQuestions {
    jobs: Arc<Jobs>,
    read: Mutex<BTreeMap<SubagentId, ReadQuestion>>,
}

impl TurnQuestions {
    pub(crate) fn new(jobs: Arc<Jobs>) -> Self {
        Self {
            jobs,
            read: Mutex::new("turn.questions", BTreeMap::new()),
        }
    }

    pub(crate) fn read(&self, message: &InboundMessage) {
        if let MessageId::Subagent { asker, .. } = &message.message_id
            && let Some((child, who)) = self.jobs.asker(*asker)
        {
            let question = ReadQuestion {
                child: Arc::downgrade(&child),
                who,
                answers: child.answers(),
            };
            self.read.lock().insert(*asker, question);
        }
    }

    pub(crate) fn tell_unanswered(&self) {
        for (asker, question) in std::mem::take(&mut *self.read.lock()) {
            let Some(child) = question.child.upgrade() else {
                continue;
            };
            if child.answers() != question.answers {
                continue;
            }
            let fact = crate::session::Unanswered { who: question.who };
            let lands = fact.lands();
            let Some(shown) = fact.words().at_arrival() else {
                continue;
            };
            let told = match child.arrive(&lands, &Shown::new(shown), None) {
                Ok(()) => "told",
                Err(Refused::Full) => "full",
                Err(Refused::Finished) => "finished",
            };
            tracing::info!(name: "job.question.unanswered", target: "job", {
                job.id = %asker.job(),
                job.question.asker = %asker,
                job.question.unanswered = told,
            }, "job.question.unanswered");
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MessageRefusal {
    #[error("the message is empty; include text after the target")]
    MissingText,
    #[error("no agent started you; use a subagent ID from jobs")]
    NoParent,
    #[error("--steer reaches only a subagent; send this to parent without it")]
    SteeredParent,
    #[error(
        "the script that started you is waiting for you to finish; put this in your final answer"
    )]
    ParentWaiting,
    #[error("your parent agent is not taking messages now; put this in your final answer")]
    ParentBusy,
    #[error(
        "the invitation your parent agent worked under has ended; put this in your final answer"
    )]
    InvitationEnded,
}

impl MessageRefusal {
    pub(crate) const fn name(&self) -> &'static str {
        match self {
            Self::MissingText => "missing-text",
            Self::NoParent => "no-parent",
            Self::SteeredParent => "steered-parent",
            Self::ParentWaiting => "parent-waiting",
            Self::ParentBusy => "parent-busy",
            Self::InvitationEnded => "invitation-ended",
        }
    }
}

pub(crate) enum Arrived {
    Finished(InboundMessage, Option<crate::wake::DeliveryTicket>),
    Asked(Question),
}

pub(crate) struct Question {
    pub(crate) message: InboundMessage,
    pub(crate) landed: oneshot::Sender<Landed>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Landed {
    NextStep,
    NextTurn,
    NewTurn,
}

impl Landed {
    pub(crate) const fn report(self) -> &'static str {
        match self {
            Self::NextStep => {
                "question queued for your parent agent's next step (after any running script ends). If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer."
            }
            Self::NextTurn => {
                "question queued for your parent agent's next turn. If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer."
            }
            Self::NewTurn => "your parent agent is starting a turn with this",
        }
    }

    pub(crate) const fn delivery(self) -> &'static str {
        match self {
            Self::NextStep => "steered",
            Self::NextTurn => "queued",
            Self::NewTurn => "new-turn",
        }
    }
}

struct Slot {
    permit: Permit,
    thread: crate::threads::Ticket,
    started: Instant,
}

pub(crate) struct Admitted {
    pub(crate) run: JobRun,
    starter: Option<TraceParent>,
    pub(crate) signal: CancelSignal,
    pub(crate) thread: crate::threads::Ticket,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobNotice {
    pub result: Arc<JobResult>,
    pub metadata: usize,
}

#[derive(Clone)]
pub(crate) struct Withdrawal {
    handle: CancelHandle,
    signal: CancelSignal,
}

impl Default for Withdrawal {
    fn default() -> Self {
        let (handle, signal) = CancelSignal::pair();
        Self { handle, signal }
    }
}

impl Withdrawal {
    pub(crate) fn withdraw(&self) {
        self.handle.cancel();
    }

    pub(crate) fn is_withdrawn(&self) -> bool {
        self.signal.is_cancelled()
    }

    pub(crate) fn covers(&self, message: &mut InboundMessage) {
        if let MessageId::Job { withdrawn, .. } = &mut message.message_id {
            withdrawn.clone_from(&self.signal);
        }
    }
}

#[derive(Clone)]
enum Announcement {
    Live {
        body: String,
        receipt: JobNotice,
        script: String,
    },
    Restart(std::time::SystemTime, crate::children::Histories),
}

#[derive(Clone)]
pub(crate) struct FinishedJob {
    id: JobId,
    anchor: Anchor,
    announcement: Announcement,
    trace: Option<TraceParent>,
    ended: std::time::SystemTime,
    withdrawal: Withdrawal,
    turn_received_at: BidTime,
    invitation: Option<crate::follow::RunningInvitation>,
    files: Vec<Arc<JobFile>>,
}

impl FinishedJob {
    pub(crate) const fn id(&self) -> JobId {
        self.id
    }

    pub(crate) fn key(&self) -> crate::store::ConversationKey {
        self.anchor.key()
    }

    pub(crate) fn files(&self) -> &[Arc<JobFile>] {
        &self.files
    }

    pub(crate) const fn withdrawal(&self) -> &Withdrawal {
        &self.withdrawal
    }

    pub(crate) fn invitation_ended(&self) -> bool {
        self.invitation
            .as_ref()
            .is_some_and(|invitation| invitation.signal.is_cancelled())
    }

    pub(crate) const fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    pub(crate) const fn ended(&self) -> std::time::SystemTime {
        self.ended
    }

    pub(crate) fn collect(&mut self, id: JobId) {
        self.files.retain(|file| file.id != id);
    }

    pub(crate) fn next_report(&mut self) {
        if let Some(first) = self.files.first() {
            self.id = first.id;
        }
    }

    fn scripts(&self) -> impl Iterator<Item = (JobId, &str)> {
        let (live, files) = match &self.announcement {
            Announcement::Live { script, .. } => (Some((self.id, script.as_str())), &[][..]),
            Announcement::Restart(..) => (None, self.files()),
        };
        live.into_iter().chain(
            files
                .iter()
                .map(|file| (file.id, file.script_head.as_str())),
        )
    }

    pub(crate) fn message(&self, late: &str) -> InboundMessage {
        let (mut body, mut notice) = match &self.announcement {
            Announcement::Live { body, receipt, .. } => (body.clone(), Some(receipt.clone())),
            Announcement::Restart(at, histories) => {
                (files::notice(*at, &self.files, histories), None)
            }
        };
        if !late.is_empty() {
            if let Some(notice) = &mut notice {
                body.truncate(notice.metadata);
                body.insert_str(0, late);
                notice.metadata = fit_notice(&mut body, &notice.result);
            } else {
                body.insert_str(0, late);
            }
        }
        let mut message = self.anchor.job_inbound(self.id, body, self.trace);
        message.request_name = self
            .scripts()
            .next()
            .map(|(id, script)| crate::gateway::stop::job_name(id, script));
        if let MessageId::Job { receipt, ended, .. } = &mut message.message_id {
            *receipt = notice;
            *ended = self.ended;
        }
        self.withdrawal.covers(&mut message);
        message
    }
}

fn notice_header(id: JobId, exit: ExitCode, seconds: u64) -> String {
    format!("[gateway: job {id} finished, exit {exit}, after {seconds}s]\n")
}

pub(crate) fn notice_text_room() -> usize {
    let header = notice_header(JobId::new(u64::MAX), u8::MAX.into(), u64::MAX);
    let receipt = Receipt {
        bytes: u64::MAX,
        lines: u64::MAX,
        copy: CopyStatus::Prefix {
            id: crate::spools::spool_id(u128::MAX),
            bytes: dekopon_core::MAX_SPOOLED_OUTPUT_BYTES,
        },
    };
    MAX_INBOUND_TEXT_BYTES.saturating_sub(format!("{header}\n\n{receipt}").len())
}

fn notice_body(mut body: String, source: &str, result: &JobResult) -> (String, usize) {
    body.push_str(&source[..floor_boundary(source, MAX_INBOUND_TEXT_BYTES)]);
    body.push('\n');
    let metadata = fit_notice(&mut body, result);
    (body, metadata)
}

pub(crate) fn fit_notice(body: &mut String, result: &JobResult) -> usize {
    fit_notice_for(body, result, None, None)
}

pub(crate) fn fit_notice_for(
    body: &mut String,
    result: &JobResult,
    notes: Option<&Mutex<dekopon_agent::prompt::ScriptNotes>>,
    limit: Option<dekopon_process::SubagentLimit>,
) -> usize {
    let (turn, warning) = notes.map_or((None, ""), |notes| {
        let mut notes = notes.lock();
        (Some(notes.turn), notes.take_call_warning(limit))
    });
    let mut reports = String::new();
    let mut omitted = false;
    for run in &result.subagents {
        let line = run.for_parent(turn, limit).to_string();
        if reports.len() + line.len() + 1 >= MAX_INBOUND_TEXT_BYTES {
            omitted = true;
            break;
        }
        reports.push('\n');
        reports.push_str(&line);
    }
    let mut window = String::new();
    if let Some(line) = result.failed_commands.line() {
        if !body.ends_with('\n') {
            body.push('\n');
        }
        window = line;
        window.push('\n');
    }
    let header = body.lines().next().map_or(0, str::len);
    let room = MAX_INBOUND_TEXT_BYTES.saturating_sub(header + 1 + window.len() + warning.len());
    let output = match result.output.fit(|text| {
        body.len() + window.len() + text.len() + warning.len() + reports.len()
            <= MAX_INBOUND_TEXT_BYTES
    }) {
        Ok((text, _)) => text,
        Err(error) if error.minimum.len() <= room => error.minimum,
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_job_notice_too_large", class: "size", error: &error, job.notice.bytes = error.minimum.len());
            "[gateway: job result cannot fit in this notice. Use jobs --result to read it.]"
                .to_owned()
        }
    };
    window.push_str(&output);
    window.push_str(warning);
    let room = room.saturating_sub(output.len());
    if omitted || reports.len() > room {
        const HINT: &str =
            "\n[gateway: more subagent results omitted. Use wait with this job ID to read them.]";
        let end = reports.floor_char_boundary(room.saturating_sub(HINT.len()));
        reports.truncate(reports[..end].rfind('\n').unwrap_or(0));
        if HINT.len() <= room {
            reports.push_str(HINT);
        }
    }
    window.push_str(&reports);
    push_window(body, &window, MAX_INBOUND_TEXT_BYTES)
}

pub(crate) fn push_window(body: &mut String, window: &str, limit: usize) -> usize {
    if body.len() + window.len() > limit {
        body.truncate(floor_boundary(body, limit.saturating_sub(window.len() + 1)));
        if !body.ends_with('\n') {
            body.push('\n');
        }
    }
    let metadata = body.len();
    body.push_str(window);
    metadata
}

pub(crate) struct Notice {
    id: JobId,
    agent: AgentId,
    owner: JobOwner,
}

impl Notice {
    pub(crate) fn of(message: &InboundMessage) -> Option<Self> {
        match &message.message_id {
            MessageId::Job { id, agent, .. } => Some(Self {
                id: *id,
                agent: agent.clone(),
                owner: JobOwner::of(message),
            }),
            MessageId::Github(_)
            | MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Subagent { .. }
            | MessageId::Wake { .. }
            | MessageId::Resumed(_) => None,
        }
    }

    pub(crate) fn record(&self, delivery: &'static str) {
        tracing::info!(name: "job.notice", target: "job", {
            job.id = %self.id,
            job.notice.delivery = delivery,
            agent = %self.agent,
            conversation.id = %self.owner.conversation,
            subject = %self.owner.subject.drn(),
        }, "job.notice");
    }
}

struct Waiters<'a> {
    table: parking_lot::MutexGuard<'a, Table>,
    owner: &'a JobOwner,
    ids: Vec<JobId>,
}

impl Drop for Waiters<'_> {
    fn drop(&mut self) {
        for &id in &self.ids {
            if let Ok(row) = self.table.owned(self.owner, id) {
                row.waiters -= 1;
                if row.waiters == 0 && row.is_running() {
                    row.report = Report::NotOwed;
                }
            }
        }
        self.table.trim_results();
    }
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Ran { expired: bool, script: SpanOutcome },
    Abandoned,
}

impl Ending {
    fn span_outcome(self, outcome: JobOutcome) -> SpanOutcome {
        match outcome {
            JobOutcome::Succeeded => SpanOutcome::Succeeded,
            JobOutcome::Cancelled | JobOutcome::Interrupted | JobOutcome::Killed => {
                SpanOutcome::Cancelled
            }
            JobOutcome::Deadline => SpanOutcome::TimedOut,
            JobOutcome::Failed => match self {
                Self::Ran { script, .. } => script,
                Self::Abandoned => SpanOutcome::Failed,
            },
        }
    }
}

struct Ended {
    failed_commands: dekopon_shell::FailedCommands,
    subagents: Vec<dekopon_process::SubagentSummary>,
    exit: ExitCode,
    output: JobOutput,
    spool: Option<Live>,
    assets: Option<(Arc<AssetAccess>, Vec<u64>)>,
    ending: Ending,
}

impl Ended {
    fn abandoned(message: &str) -> Self {
        Self {
            failed_commands: Default::default(),
            subagents: Vec::new(),
            exit: ExitCode::FAILURE,
            output: JobOutput::inline(
                message.to_owned(),
                Receipt {
                    bytes: message.len() as u64,
                    lines: 1,
                    copy: CopyStatus::NotKept {
                        reason: "job abandoned".into(),
                    },
                },
                None,
            ),
            spool: None,
            assets: None,
            ending: Ending::Abandoned,
        }
    }
}

pub(crate) struct JobRun {
    tally: Arc<crate::progress::Tally>,
    jobs: Arc<Jobs>,
    id: JobId,
    keeper: Keeper,
    anchor: Anchor,
    file: Option<Arc<JobFile>>,
    completion: Option<dekopon_shell::JobCompletion>,
    permit: Option<Permit>,
    trace: Option<TraceParent>,
    span: tracing::Span,
}

impl JobRun {
    fn finish(mut self, ended: Ended) {
        if let Some(permit) = self.permit.take() {
            self.jobs.finish(&self, ended, permit);
        }
    }
}

impl Drop for JobRun {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            Arc::clone(&self.jobs).finish(
                self,
                Ended::abandoned("[gateway: the job stopped before it could finish]"),
                permit,
            );
        }
    }
}

#[must_use = "dropping it stops the jobs its run started"]
pub(crate) struct ScopedRun {
    jobs: Arc<Jobs>,
    id: RunId,
}

impl ScopedRun {
    pub(crate) fn begin(jobs: Arc<Jobs>) -> Self {
        Self::new(jobs, None)
    }

    pub(crate) fn new(jobs: Arc<Jobs>, helper: Option<HelperId>) -> Self {
        let mut table = jobs.table.lock();
        let id = RunId(table.next_run);
        table.next_run += 1;
        table.runs.insert(id, helper);
        drop(table);
        Self { jobs, id }
    }

    pub(crate) fn of_turn(jobs: &Arc<Jobs>, message: &InboundMessage) -> Option<Self> {
        match message.message_id.trigger() {
            Trigger::Probe => Some(Self::begin(Arc::clone(jobs))),
            Trigger::Message | Trigger::Wake | Trigger::Job => None,
        }
    }
}

impl Drop for ScopedRun {
    fn drop(&mut self) {
        let mut retired = Retire::default();
        let mut table = self.jobs.table.lock();
        table.runs.remove(&self.id);
        for row in &mut table.rows {
            if row.owner.keeper == Keeper::Run(self.id) {
                row.stop_running(Stop::Cancelled, None, &mut retired);
            }
        }
        table.trim_results();
    }
}

#[derive(Clone, Copy, Debug)]
enum Origin {
    Turn(Trigger),
    Tree(Trigger),
}

#[derive(Clone)]
enum Recording {
    None,
    Turn(Arc<crate::session::TurnFile>),
    Job(Arc<JobFile>),
}

struct Helper {
    files: dekopon_process::JobArtifacts,
    claim: dekopon_broker_protocol::Attestation,
    stop: CancelSignal,
    notes: Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>,
}

#[derive(Clone)]
pub(crate) struct JobContext {
    tally: Arc<crate::progress::Tally>,
    turn_received_at: BidTime,
    job: Option<JobId>,
    recording: Recording,
    history: Option<History>,
    jobs: Arc<Jobs>,
    owner: JobOwner,
    anchor: Anchor,
    broker: ResolvedBroker,
    runtime: tokio::runtime::Handle,
    limits: ShellLimits,
    origin: Origin,
    helper: Option<Arc<Helper>>,
    participant: Option<String>,
    participant_delivery: Option<DeliveryIdentity>,
    assets: Option<Arc<SessionAssets>>,
    thread_asset_import: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
    invitation: Option<crate::follow::RunningInvitation>,
    calls: Option<(TurnCalls, BoundRoute)>,
    required: Option<crate::memory::record::GrantDigest>,
}

impl JobContext {
    pub(crate) fn for_turn(
        jobs: Arc<Jobs>,
        message: &InboundMessage,
        anchor: Anchor,
        broker: ResolvedBroker,
        limits: ShellLimits,
    ) -> Self {
        let participant_delivery = message.message_id.native_id().map(DeliveryIdentity::new);
        Self {
            jobs,
            tally: crate::summary::tally(),
            owner: JobOwner::of(message),
            turn_received_at: message.asked_at(),
            job: None,
            recording: Recording::None,
            history: None,
            anchor,
            broker,
            runtime: tokio::runtime::Handle::current(),
            limits,
            origin: Origin::Turn(Trigger::Job),
            helper: None,
            participant: None,
            participant_delivery,
            assets: None,
            thread_asset_import: None,
            invitation: None,
            calls: None,
            required: None,
        }
    }

    pub(crate) fn bind(mut self, leg: BrokerLeg) -> BrokerLeg {
        self.required = crate::children::required_grant(&leg);
        leg.with_job_control(Arc::new(self))
    }

    fn viewer(&self) -> Option<(&crate::children::Histories, crate::children::Viewer<'_>)> {
        let (calls, route) = self.calls.as_ref()?;
        if let Keeper::Run(_) = self.owner.keeper {
            return None;
        }
        Some((
            &calls.live.histories,
            crate::children::Viewer {
                owner: std::borrow::Cow::Borrowed(&self.owner),
                turn: &calls.turn,
                agent: &route.agent,
                memory: route.memory,
                parent: None,
            },
        ))
    }

    pub(crate) fn with_assets(
        mut self,
        assets: Arc<SessionAssets>,
        import: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
    ) -> Self {
        self.assets = Some(assets);
        self.thread_asset_import = import;
        self
    }

    pub(crate) fn with_history(
        mut self,
        history: History,
        turn: Arc<crate::session::TurnFile>,
    ) -> Self {
        self.recording = Recording::Turn(turn);
        self.history = Some(history);
        self
    }

    pub(crate) fn with_invitation(
        mut self,
        invitation: Option<crate::follow::RunningInvitation>,
    ) -> Self {
        self.invitation = invitation;
        self
    }

    pub(crate) fn with_participant(mut self, handle: Option<&str>) -> Self {
        self.participant = handle.map(str::to_owned);
        self
    }

    pub(crate) fn with_calls(mut self, calls: Option<(TurnCalls, BoundRoute)>) -> Self {
        if let Some((calls, _)) = &calls {
            self.tally = calls.tally();
        }
        self.calls = calls;
        self
    }

    pub(crate) fn within(mut self, run: Option<&ScopedRun>) -> Self {
        if let Some(run) = run {
            self.owner.keeper = Keeper::Run(run.id);
            self.anchor = self.anchor.unstored();
            self.history = None;
            self.origin = Origin::Turn(Trigger::Probe);
        }
        self
    }

    pub(crate) fn from_probe(
        run: &ScopedRun,
        anchor: Anchor,
        broker: ResolvedBroker,
        runtime: tokio::runtime::Handle,
        limits: ShellLimits,
        turn_received_at: BidTime,
    ) -> Self {
        let owner = JobOwner {
            transport: anchor.transport().to_string(),
            conversation: anchor.conversation().key(),
            subject: anchor.state_owner(),
            keeper: Keeper::Run(run.id),
        };
        Self {
            jobs: Arc::clone(&run.jobs),
            tally: Arc::default(),
            owner,
            turn_received_at,
            job: None,
            recording: Recording::None,
            history: None,
            anchor: anchor.unstored(),
            broker,
            runtime,
            limits,
            origin: Origin::Tree(Trigger::Probe),
            helper: None,
            participant: None,
            participant_delivery: None,
            assets: None,
            thread_asset_import: None,
            invitation: None,
            calls: None,
            required: None,
        }
    }

    pub(crate) fn for_helper(
        run: &ScopedRun,
        parent: &crate::calls::ParentCall,
        broker: ResolvedBroker,
        calls: TurnCalls,
        stop: CancelSignal,
        files: dekopon_process::JobArtifacts,
    ) -> Option<Self> {
        let route = &parent.origin.route;
        let mut claim = parent.claim.clone()?;
        let anchor = Anchor::for_helper(&claim)?;
        let scope = claim.scope.as_mut()?;
        let mut context = Self::from_probe(
            run,
            anchor,
            broker,
            tokio::runtime::Handle::current(),
            route.job_limits(),
            BidTime::now(),
        );
        scope.trigger = match scope.trigger {
            Trigger::Probe => Trigger::Probe,
            Trigger::Message | Trigger::Wake | Trigger::Job => Trigger::Job,
        };
        context.origin = Origin::Turn(scope.trigger);
        context.helper = Some(Arc::new(Helper {
            files,
            claim,
            stop,
            notes: Arc::clone(&calls.notes),
        }));
        context.job = parent.origin.caller.job();
        context.assets.clone_from(&calls.assets);
        Some(context.with_calls(Some((calls, route.clone()))))
    }

    const fn trigger(&self) -> Trigger {
        match self.origin {
            Origin::Turn(trigger) | Origin::Tree(trigger) => trigger,
        }
    }

    pub(crate) fn bind_worker(self, mut leg: BrokerLeg) -> BrokerLeg {
        if let Some(assets) = &self.assets {
            let registrar = Arc::<SessionAssets>::clone(assets);
            let transport = self.owner.transport.clone();
            let slot = match &self.helper {
                Some(helper) => {
                    ReplyAttachments::for_helper(registrar, transport, helper.files.clone())
                }
                None => ReplyAttachments::new(AttachmentLimit::NONE, registrar, transport),
            };
            leg = leg
                .with_provider_attachments(Arc::new(slot))
                .with_chat_asset_inputs(ChatAssetInputs::new(Arc::<SessionAssets>::clone(assets)));
        }
        self.bind(leg)
    }

    fn connect(&self, signal: CancelSignal, identifiers: IdSequence) -> Option<BrokerLeg> {
        let client = self
            .broker
            .leg_client()
            .inspect_err(|error| {
                dekopon_core::warn_event!(
                    event: "gateway_job_leg_unavailable",
                    class: "broker-client",
                    error: error
                );
            })
            .ok()?;
        let claim = match &self.helper {
            Some(helper) => helper.claim.clone(),
            None => {
                let mut claim = self.anchor.claim(self.trigger());
                if let Some(scope) = &mut claim.scope {
                    scope.participant = self.participant.clone();
                    if self.participant.is_some() {
                        scope.delivery = self.participant_delivery.clone();
                    }
                }
                claim
            }
        };
        let leg = self
            .runtime
            .block_on(BrokerLeg::connect(client, Some(claim)))
            .inspect_err(|error| {
                dekopon_core::warn_event!(
                    event: "gateway_job_leg_unavailable",
                    class: "broker-leg",
                    error: error
                );
            })
            .ok()?;
        let leg = match &self.calls {
            Some((calls, route)) => leg.with_call_watch(calls.bound(&identifiers, route, None)),
            None => leg,
        };
        let nested = Self {
            origin: Origin::Tree(self.trigger()),
            ..self.clone()
        };
        Some(
            nested.bind_worker(
                leg.with_identifiers(identifiers)
                    .with_role(dekopon_agent::AgentRole::Job)
                    .with_cancel_signal(signal)
                    .with_thread_asset_import(self.thread_asset_import.clone()),
            ),
        )
    }

    fn tree(&self, seed: &JobSeed) -> TreeContext {
        match self.origin {
            Origin::Turn(_) => {
                let mut tree = TreeContext::new(
                    self.limits,
                    seed.tree().calls().clone(),
                    seed.tree().shell_threads().clone(),
                )
                .with_usage(seed.tree().usage().clone());
                tree.tool_output = seed.tree().tool_output.clone();
                tree.records = seed.tree().records.clone();
                tree
            }
            Origin::Tree(_) => seed.tree().clone(),
        }
    }

    fn save_output(
        &self,
        spools: &Live,
        invoker: &dyn dekopon_shell::CapabilityInvoker,
        whole: &dekopon_shell::WholeOutput,
    ) -> dekopon_shell::Kept {
        match self.trigger() {
            Trigger::Probe => dekopon_shell::Kept::Failed {
                reason: "checks and digests don't keep full output".into(),
            },
            Trigger::Message | Trigger::Wake | Trigger::Job => spools.keep(invoker, whole),
        }
    }

    fn waited(&self, id: JobId, result: &JobResult, scope: Option<&AssetAccess>) {
        if let Some((calls, _)) = &self.calls {
            calls.notes.lock().runs.collect(&result.subagents);
            if !result.subagents.is_empty()
                && let Origin::Turn(_) = self.origin
                && self.helper.is_none()
                && let (Some(reader), Some(source)) = (&self.assets, scope)
            {
                let note = crate::children::file_notes(reader, source, &result.assets);
                calls.notes.lock().job_files.insert(id, note);
            }
        }
    }

    fn asset_scope(&self, ids: &[u64]) -> Option<Arc<AssetAccess>> {
        self.assets
            .as_ref()
            .filter(|_| !ids.is_empty())
            .map(|assets| Arc::new(assets.access().clone()))
    }

    fn run(
        &self,
        seed: StartedSeed,
        tree: &TreeContext,
        signal: CancelSignal,
        identifiers: IdSequence,
    ) -> Ended {
        let tree = if self.trigger() == Trigger::Probe && self.helper.is_none() {
            tree.clone().with_parent_cancel(signal.clone())
        } else {
            let mut signals = vec![signal.clone()];
            signals.extend(self.helper.iter().map(|helper| helper.stop.clone()));
            signals.extend(
                self.invitation
                    .iter()
                    .map(|invitation| invitation.signal.clone()),
            );
            tree.clone().with_cancel(signals).with_script_timer(None)
        };
        if tree.is_cancelled() {
            return Ended::abandoned("[gateway: the job was cancelled before it started]");
        }
        let Some(leg) = self.connect(signal, identifiers) else {
            return Ended::abandoned("[gateway: the broker could not be reached to run the job]");
        };
        let mut outcome = seed.run(&leg, &tree);
        if let Some(helper) = &self.helper {
            helper
                .notes
                .lock()
                .failures
                .collect(&mut outcome.failed_commands);
        }
        let expired = tree.expired();
        let script = outcome.span_outcome();
        self.tally
            .update(|activity| activity.commands.append(outcome.failed_commands.commands));
        let spool = Live::default();
        let output = outcome
            .output
            .settle_job(|whole| self.save_output(&spool, &leg, whole));
        Ended {
            failed_commands: outcome.failed_commands.continued,
            subagents: self
                .calls
                .as_ref()
                .map_or_else(Vec::new, |(calls, _)| calls.notes.lock().runs.snapshot()),
            exit: outcome.exit_code,
            spool: output.receipt.spool().map(|_| spool),
            output,
            assets: self
                .asset_scope(&outcome.assets)
                .map(|scope| (scope, outcome.assets)),
            ending: Ending::Ran { expired, script },
        }
    }
}

struct Started {
    context: JobContext,
    run: JobRun,
    seed: StartedSeed,
    tree: TreeContext,
    signal: CancelSignal,
}

impl Started {
    fn run(self) {
        let Self {
            context,
            run,
            seed,
            tree,
            signal,
        } = self;
        let ended = run
            .span
            .in_scope(|| context.run(seed, &tree, signal, IdSequence::for_session()));
        run.finish(ended);
    }
}

impl JobControl for JobContext {
    fn printed(&self, print: dekopon_shell::limits::JobPrint) {
        match &self.recording {
            Recording::Job(file) => file.print(print),
            Recording::None | Recording::Turn(_) => {}
        }
    }

    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let starter_tree = seed.tree().clone();
        let starter = Starter {
            trace: current_trace_parent(),
            tree: &starter_tree,
            job: self.job,
            invitation: self.invitation.as_ref(),
            history: self.history.clone(),
        };
        let slot = self.jobs.reserve(&starter, &self.owner)?;
        let tree = self.tree(&seed);
        let started =
            Interpreter::new(self.limits, tree.shell_threads().clone()).start_seed(seed, &tree)?;
        let text = started.seed().text();
        let Admitted {
            mut run,
            starter,
            signal,
            thread,
        } = self.jobs.admit_to(
            (slot, tree.remaining()),
            (starter, self.tally.job()),
            (self.owner.clone(), self.turn_received_at),
            self.anchor.clone(),
            (Arc::clone(text), started.seed().progress()),
        )?;
        run.completion = Some(started.seed().completion.clone());
        let id = run.id;
        let head = dekopon_core::bounded_attribute(text);
        let agent = run.anchor.agent();
        let conversation = run.anchor.conversation().key();
        let subject = run.anchor.subject().canonical();
        run.span = tracing::info_span!(
            target: "job",
            parent: None,
            "gateway.job",
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            job.id = id.get(),
            parent.trace_id = starter.map(|parent| tracing::field::display(parent.trace())),
            gen_ai.agent.name = %agent,
            conversation.id = %conversation,
            subject = %subject,
            job.script.head = head.as_ref(),
        );
        if let Some(parent) = starter {
            dekopon_telemetry::link_remote(
                &run.span,
                dekopon_telemetry::TraceContextParts {
                    trace_id: parent.trace_id(),
                    span_id: parent.parent_id(),
                    flags: parent.flags(),
                },
            );
        }
        if !run.span.is_disabled() {
            run.trace = run.span.in_scope(current_trace_parent);
        }
        tracing::info!(name: "job.started", target: "job", {
            job.id = %id,
            job.trace_id = run.trace.map(|job| tracing::field::display(job.trace())),
            job.deadline_ms = tree.remaining().as_millis() as u64,
            job.script.head = head.as_ref(),
            job.script.bytes = text.len(),
            agent = %agent,
            conversation.id = %conversation,
            subject = %subject,
        }, "job.started");
        let mut context = self.clone();
        if let Some(job) = run.trace {
            self.tally
                .update(|activity| activity.child_traces.push(job.trace().to_string()));
        }
        context.tally = Arc::clone(&run.tally);
        context.job = Some(id);
        if let Some(helper) = &self.helper {
            let starter = match self.origin {
                Origin::Turn(_) => None,
                Origin::Tree(_) => self.job,
            };
            helper.notes.lock().started_job(id, starter);
        }
        context.recording = run.file.clone().map_or(Recording::None, Recording::Job);
        if let Some((calls, _)) = &mut context.calls {
            calls.freeze_for_job(id, Arc::clone(&run.tally));
        }
        let work = crate::threads::Work::Job(run.span.clone());
        let started = Started {
            context,
            run,
            seed: started,
            tree,
            signal,
        };
        let _runtime = self.runtime.enter();
        match thread.spawn(work, move || started.run()) {
            Ok(result) => drop(result),
            Err(error) => dekopon_core::error_event!(
                event: "gateway_job_thread_failed",
                class: error.kind(),
                error: &error,
                job.id = %id
            ),
        }
        Ok(id)
    }

    fn keep_output(
        &self,
        invoker: &dyn dekopon_shell::CapabilityInvoker,
        whole: &dekopon_shell::WholeOutput,
    ) -> dekopon_shell::Kept {
        match &self.recording {
            Recording::Turn(turn) => self.save_output(&turn.spools, invoker, whole),
            Recording::None | Recording::Job(_) => {
                self.save_output(&Live::default(), invoker, whole)
            }
        }
    }

    fn showed_job_output(&self, receipt: &Receipt) {
        if let Recording::Turn(turn) = &self.recording {
            turn.spools.job(receipt);
        }
    }

    fn file(
        &self,
        text: Arc<str>,
        started: Instant,
        result: Arc<JobResult>,
    ) -> Result<JobId, JobRefusal> {
        let mut table = self.jobs.table.lock();
        let ended = Instant::now();
        let id = table.allocate()?;
        let row = table.insert(
            (id, text),
            (self.owner.clone(), self.turn_received_at),
            &self.anchor,
            started,
            RowState::Finished {
                result: Arc::clone(&result),
                scope: self.asset_scope(&result.assets),
                ended,
            },
        );
        row.history.clone_from(&self.history);
        row.starter = self.job;
        row.report = Report::Foreground;
        table.trim_results();
        drop(table);
        record_finish(
            &self.anchor,
            id,
            &result,
            ended.duration_since(started),
            Execution::Foreground,
        );
        Ok(id)
    }

    fn room(&self, tree: &TreeContext) -> JobRoom {
        let free = if self.jobs.table.lock().sealed {
            0
        } else {
            self.jobs.permits.available_permits()
        };
        let runtime = match self.origin {
            Origin::Turn(_)
                if free > 0 && self.jobs.thread_owner.has_capacity(tree.shell_threads()) =>
            {
                self.limits.timeout
            }
            Origin::Turn(_) | Origin::Tree(_) => tree.remaining(),
        };
        let mut helpers = self
            .viewer()
            .filter(|(_, viewer)| viewer.turn.shared)
            .map(|(histories, viewer)| histories.summaries(&viewer, self.required.as_ref()))
            .unwrap_or_default();
        let table = self.jobs.table.lock();
        let mut visible = BTreeSet::new();
        for row in &table.rows {
            if row.owner == self.owner {
                visible.insert(row.id);
            } else if let Keeper::Run(run) = row.owner.keeper
                && row.starter.is_some_and(|id| visible.contains(&id))
                && let Some(Some(helper)) = table.runs.get(&run)
            {
                visible.insert(row.id);
                if !helpers.is_empty() {
                    helpers.push('\n');
                }
                helpers.push_str(&format!(
                    "  {helper} · job {} · {} · {}",
                    row.id,
                    match &row.state {
                        RowState::Running { .. } => "running",
                        RowState::Finished { result, .. } => result.outcome.as_str(),
                    },
                    prefix(&row.text)
                ));
            }
        }
        JobRoom {
            helpers,
            free,
            maximum: self.jobs.maximum,
            runtime,
            calls_left: tree.calls().left(),
        }
    }

    fn list(&self) -> Vec<JobSummary> {
        self.jobs.list(&self.owner)
    }

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        if let Some((calls, _)) = &self.calls
            && let Origin::Turn(_) = self.origin
            && let Some(parent) = calls.parent
        {
            calls.live.histories.wait_for_jobs(parent, ids);
        }
        self.jobs
            .wait_in(&self.owner, ids, keep_waiting, Some(self))
    }

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        let read = self.jobs.result(&self.owner, id, self.assets.as_deref())?;
        if let Some((calls, _)) = &self.calls {
            match &read {
                JobRead::Running(_) => {}
                JobRead::Finished(result) => {
                    let mut notes = calls.notes.lock();
                    for run in &result.subagents {
                        if let Some(SubagentReport::ModelLimited(_)) = run.report {
                            notes.runs.collect(std::slice::from_ref(run));
                        }
                    }
                }
                JobRead::Recovered { result, .. } => {
                    calls.notes.lock().runs.collect(&result.subagents);
                }
            }
        }
        Ok(read)
    }

    fn kill_subagent(&self, id: HelperId) -> Result<(), JobRefusal> {
        if let Some((histories, viewer)) = self.viewer()
            && let Some(result) = histories.stop(id, &viewer, self.required.as_ref())
        {
            return result;
        }
        self.jobs.kill_subagent(&self.owner, id)
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.jobs.kill(&self.owner, id)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use dekopon_broker_protocol::{Attestation, ChatTransportKind, FrameLimits};
    use dekopon_core::InvocationId;
    use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, CommandProposal, Streams};
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::{
        calls::ParentCall,
        children::{
            ChildRefusal,
            tests::{Broker, Fixture, SUBJECT, direct, route, routes, scope_of, settled, task},
        },
    };

    const WAIT: Duration = Duration::from_secs(10);

    pub(super) fn failed_search() -> dekopon_shell::FailedCommands {
        serde_json::from_value(serde_json::json!({
            "entries": [{"word":"gh","status":3,"count":1}], "more":0
        }))
        .unwrap()
    }

    fn crowded_result() -> JobResult {
        JobResult {
            failed_commands: Default::default(),
            output: JobOutput::inline(
                "result".repeat(4000),
                Receipt {
                    bytes: 24000,
                    lines: 1,
                    copy: CopyStatus::NotKept {
                        reason: "no workspace".into(),
                    },
                },
                Some(Arc::default()),
            ),
            outcome: JobOutcome::Succeeded,
            exit: ExitCode::SUCCESS,
            assets: Vec::new(),
            asset_errors: Vec::new(),
            subagents: (1..=500)
                .map(|id| dekopon_process::SubagentSummary {
                    details: dekopon_process::SubagentDetails {
                        id: format!("s{id}"),
                        model: "reviewer".into(),
                        task: "review".into(),
                        remaining: None,
                        unread: 0,
                        unavailable: None,
                    },
                    run: 1,
                    one_shot: None,
                    report: Some(dekopon_process::SubagentReport::Completed(
                        "completed · reviewer high · 20 s · 10 tokens".into(),
                    )),
                })
                .collect(),
        }
    }

    #[test]
    fn fitting_a_full_notice_twice_keeps_the_failure_line_once_even_with_reports() {
        let mut result = crowded_result();
        result.failed_commands = failed_search();
        for reports in [500, 0] {
            result.subagents.truncate(reports);
            let header = notice_header(JobId::new(3), ExitCode::SUCCESS, 12);
            let (mut body, metadata) = notice_body(header, "gh search | jq .", &result);
            let first = body.clone();
            body.truncate(metadata);
            let notes = Mutex::new("test.notes", Default::default());
            fit_notice_for(&mut body, &result, Some(&notes), None);
            for text in [first, body] {
                assert!(text.len() <= MAX_INBOUND_TEXT_BYTES);
                assert!(text.starts_with("[gateway: job 3 finished, exit 0, after 12s]\n"));
                assert_eq!(
                    text.lines()
                        .filter(|line| *line == "[failed, script continued: gh exit 3]")
                        .count(),
                    1
                );
                assert!(text.contains(&result.output.receipt.to_string()));
                assert_eq!(text.contains("Use wait with this job ID"), reports > 0);
            }
        }
    }

    #[test]
    fn a_crowded_notice_keeps_whole_reports_and_points_to_wait_for_the_rest() {
        let mut body = notice_header(JobId::new(1), ExitCode::SUCCESS, 1);
        let result = crowded_result();
        fit_notice(&mut body, &result);
        assert!(body.len() <= MAX_INBOUND_TEXT_BYTES);
        assert!(body.starts_with("[gateway: job 1 finished, exit 0, after 1s]\n"));
        assert!(body.contains(&result.output.receipt.to_string()));
        assert!(body.contains("[s1 completed"));
        assert!(!body.contains("[s500 completed"));
        assert!(
            body.lines()
                .filter(|line| line.starts_with("[s"))
                .all(|line| line.ends_with("10 tokens]"))
        );
        assert!(body.ends_with("Use wait with this job ID to read them.]"));
    }

    #[test]
    fn a_notice_preserves_the_receipt_or_reports_an_impossible_fit() {
        for reason in [
            "no workspace".to_owned(),
            "x".repeat(MAX_INBOUND_TEXT_BYTES),
        ] {
            let output = JobOutput::inline(
                "result".repeat(4000),
                Receipt {
                    bytes: 24000,
                    lines: 1,
                    copy: CopyStatus::NotKept { reason },
                },
                Some(Arc::default()),
            );
            let mut body = notice_header(JobId::new(1), ExitCode::SUCCESS, 1);
            body.push_str(&"🌱".repeat(5000));
            let result = JobResult {
                failed_commands: Default::default(),
                subagents: Vec::new(),
                output,
                outcome: JobOutcome::Succeeded,
                exit: ExitCode::SUCCESS,
                assets: Vec::new(),
                asset_errors: Vec::new(),
            };
            let metadata = fit_notice(&mut body, &result);
            assert!(body.starts_with("[gateway: job 1 finished, exit 0, after 1s]\n"));
            assert!(body.len() <= MAX_INBOUND_TEXT_BYTES);
            let receipt = result.output.receipt.to_string();
            if receipt.len() < MAX_INBOUND_TEXT_BYTES {
                assert!(body[metadata..].ends_with(&receipt));
                assert!(body[metadata..].starts_with("Warning: truncated output"));
            } else {
                assert!(body[metadata..].contains("jobs --result"));
            }
        }
    }

    pub(crate) fn resolved(broker: &Broker) -> ResolvedBroker {
        ResolvedBroker {
            socket_path: broker.socket.clone(),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        }
    }

    pub(crate) fn asked(subject: &str) -> (Anchor, InboundMessage) {
        let anchor = Anchor::restored(crate::store::AnchorRow {
            comment: None,
            transport: "dev".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            subject: subject.parse().unwrap(),
            subject_id: None,
            conversation: direct("second"),
            reply: crate::transport::ReplyTarget::Slack {
                channel: "d0123".to_owned(),
                thread_ts: None,
            },
            agent: "writer".parse().unwrap(),
            scheduled_in: None,
            level: None,
            private_channel: false,
        })
        .unwrap();
        let mut message = anchor.job_inbound(JobId::new(1), "probe &".to_owned(), None);
        message.message_id = MessageId::Native("1700000000.000200".to_owned());
        (anchor, message)
    }

    struct Starter(JobContext);

    impl CapabilityInvoker for Starter {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }

        fn job_control(&self) -> Option<&dyn JobControl> {
            Some(&self.0)
        }

        fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
            CapabilityCallResult::Succeeded
        }
    }

    pub(crate) struct Notices(pub(crate) dekopon_concurrency::Receiver<Arrived>);

    impl Notices {
        pub(crate) async fn question(&mut self) -> Question {
            match self.0.recv().await.expect("a question") {
                Arrived::Asked(question) => question,
                Arrived::Finished(notice, _) => panic!("a result: {}", notice.text),
            }
        }

        fn finished(arrived: Arrived) -> InboundMessage {
            match arrived {
                Arrived::Finished(notice, _) => notice,
                Arrived::Asked(question) => panic!("a question: {}", question.message.text),
            }
        }

        pub(crate) async fn recv(&mut self) -> Option<InboundMessage> {
            self.0.recv().await.map(Self::finished)
        }

        pub(crate) fn try_recv(
            &mut self,
        ) -> Result<InboundMessage, tokio::sync::mpsc::error::TryRecvError> {
            self.0.try_recv().map(Self::finished)
        }
    }

    pub(crate) struct Job {
        pub(crate) fixture: Fixture,
        broker: Broker,
        jobs: Arc<Jobs>,
        owner: JobOwner,
        turn: IdSequence,
        _directory: tempfile::TempDir,
    }

    impl Job {
        pub(crate) async fn with_call() -> (Self, dekopon_broker_protocol::gateway_control::Scope) {
            Self::with_slots(8).await
        }

        pub(crate) async fn with_slots(
            maximum: usize,
        ) -> (Self, dekopon_broker_protocol::gateway_control::Scope) {
            let job = Self::with_budget(
                quiet(),
                |context| context,
                crate::session::Folder::new(None),
                Vec::new(),
                maximum,
            )
            .await;
            let (claim, invocation) = job.run();
            (job, scope_of(&claim, "alice", &invocation))
        }

        pub(crate) async fn invited() -> (
            Self,
            dekopon_broker_protocol::gateway_control::Scope,
            dekopon_process::CancelHandle,
        ) {
            let (withdraw, signal) = CancelSignal::pair();
            let invitation = crate::follow::RunningInvitation {
                key: "follow".to_owned(),
                id: 1,
                signal,
            };
            let job = Self::start(quiet(), |context| context.with_invitation(Some(invitation)));
            let job = job.await;
            let (claim, invocation) = job.run();
            (job, scope_of(&claim, "alice", &invocation), withdraw)
        }

        pub(crate) async fn while_waited_for<T>(&self, during: impl Future<Output = T>) -> T {
            let release = Arc::new(AtomicBool::new(false));
            let (waiting, entered) = oneshot::channel();
            let waiter = tokio::task::spawn_blocking({
                let (jobs, owner) = (Arc::clone(&self.jobs), self.owner.clone());
                let release = Arc::clone(&release);
                let waiting = std::cell::Cell::new(Some(waiting));
                move || {
                    let id = jobs.list(&owner)[0].id;
                    jobs.wait(&owner, &[id], &|| {
                        if let Some(waiting) = waiting.take() {
                            waiting.send(()).unwrap();
                        }
                        !release.load(Ordering::SeqCst)
                    })
                    .len()
                }
            });
            entered.await.unwrap();
            let result = during.await;
            release.store(true, Ordering::SeqCst);
            assert_eq!(waiter.await.unwrap(), 1);
            result
        }

        async fn start(
            dispatch: tracing::Dispatch,
            context: impl FnOnce(JobContext) -> JobContext,
        ) -> Self {
            Self::start_in(dispatch, context, crate::session::Folder::new(None)).await
        }

        async fn start_in(
            dispatch: tracing::Dispatch,
            context: impl FnOnce(JobContext) -> JobContext,
            folder: Arc<crate::session::Folder>,
        ) -> Self {
            Self::with_budget(dispatch, context, folder, Vec::new(), 8).await
        }

        pub(crate) async fn budgeted(
            budget: dekopon_model_token_governor::Budget,
        ) -> (Self, dekopon_broker_protocol::gateway_control::Scope) {
            let job = Self::with_budget(
                quiet(),
                |context| context,
                crate::session::Folder::new(None),
                vec![budget],
                8,
            )
            .await;
            let (claim, invocation) = job.run();
            (job, scope_of(&claim, "alice", &invocation))
        }

        async fn with_budget(
            dispatch: tracing::Dispatch,
            context: impl FnOnce(JobContext) -> JobContext,
            folder: Arc<crate::session::Folder>,
            budgets: Vec<dekopon_model_token_governor::Budget>,
            maximum: usize,
        ) -> Self {
            let mut fixture = Fixture::new(false, budgets, 2).await;
            let children = Arc::get_mut(&mut fixture.children).unwrap();
            children.jobs = Arc::new(
                Jobs::new(maximum, crate::threads::Owner::new(8)).with_folder(folder, None),
            );
            let directory = crate::tests::temporary();
            let broker = Broker::serve(directory.path(), true);
            let jobs = Arc::clone(&fixture.children.jobs);
            let routes = routes().await;
            let route = route(&routes, "writer");
            let (anchor, message) = asked(SUBJECT);
            let limits = ShellLimits {
                timeout: Duration::from_secs(60),
                ..ShellLimits::default()
            };
            let context = context(
                JobContext::for_turn(
                    Arc::clone(&jobs),
                    &message,
                    anchor,
                    resolved(&broker),
                    limits,
                )
                .with_calls(Some((
                    TurnCalls::new(Arc::clone(&fixture.live), routes),
                    route,
                ))),
            );
            dekopon_test_support::supply_worker();
            let threads = dekopon_process::ShellThreads::new(8, tokio::runtime::Handle::current());
            let turn = tokio::task::spawn_blocking(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    tracing::info_span!("gateway.turn").in_scope(|| {
                        let turn = IdSequence::for_session();
                        let started =
                            Interpreter::new(limits, threads).run("probe &", &Starter(context));
                        assert_eq!(started.exit_code, ExitCode::SUCCESS);
                        turn
                    })
                })
            })
            .await
            .unwrap();
            broker.held().await;
            Self {
                fixture,
                broker,
                jobs,
                owner: JobOwner::of(&message),
                turn,
                _directory: directory,
            }
        }

        fn run(&self) -> (Attestation, InvocationId) {
            let (attestation, invocation, _) = self.broker.runs().remove(0);
            (attestation.unwrap(), invocation)
        }

        fn parent(&self, attestation: &Attestation, invocation: &InvocationId) -> Arc<ParentCall> {
            self.fixture
                .live
                .parent(&scope_of(attestation, "alice", invocation))
                .unwrap()
        }

        pub(crate) async fn stop(self) {
            for row in self.jobs.list(&self.owner) {
                assert!(matches!(
                    self.jobs.kill(&self.owner, row.id),
                    Ok(()) | Err(JobRefusal::Finished(_))
                ));
            }
            let ended = settled(|| {
                self.jobs
                    .list(&self.owner)
                    .iter()
                    .all(|row| matches!(row.state, JobState::Finished { .. }))
            })
            .await;
            assert!(ended);
            self.jobs.thread_owner.shutdown().await;
        }
    }

    fn quiet() -> tracing::Dispatch {
        tracing::dispatcher::get_default(Clone::clone)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cut_helpers_steps_are_readable_only_by_its_job_owner() {
        let directory = crate::tests::temporary();
        let folder =
            crate::session::Folder::new(Some(crate::tests::durable_store(directory.path())));
        let job = Job::start_in(quiet(), |context| context, Arc::clone(&folder)).await;
        let (claim, invocation) = job.run();
        let parent = job.parent(&claim, &invocation);
        let children = Arc::clone(&job.fixture.children);
        let child = tokio::spawn(async move {
            children
                .run(parent, "local-qwen", task("[two steps] [wait]"))
                .await
        });
        job.fixture.script.entered().await;
        job.jobs.seal();
        assert!(matches!(child.await.unwrap(), Err(ChildRefusal::Cancelled)));
        job.fixture.drain().await;
        job.jobs.thread_owner.shutdown().await;

        let mut document = crate::tests::document(directory.path());
        document["routes"]["/fauxlack/dev/dm"]["agent"] = serde_json::json!("writer");
        document["routes"]["/fauxlack/dev/dm"]["memory"] =
            serde_json::json!({"mode": "persistent", "summaries": "off"});
        document["sessions"] = serde_json::json!({"memory":{"path":directory.path().join("journal")},"assets":{"path":directory.path().join("assets")}});
        let config = crate::tests::resolved(directory.path(), &document).await;
        let catalog = crate::tests::catalog_text(true, Some("reasoning"))
            .replace("name: reviewer", "name: writer");
        let catalog =
            dekopon_config::LocalCatalog::from_str(std::path::Path::new("catalog.yaml"), &catalog)
                .unwrap();
        let routes = crate::routes::RoutingTable::bind(&config, &catalog).unwrap();
        let jobs = Jobs::new(1, crate::threads::Owner::new(1))
            .with_folder(folder, None)
            .with_ended_jobs(crate::wake::WakeStore::in_memory(
                crate::config::WakeBounds::default(),
            ));
        let reports = jobs.read_files(
            &routes,
            std::time::SystemTime::now(),
            &BTreeMap::new(),
            &crate::children::Histories::default(),
        );
        assert_eq!(reports.len(), 1);
        let id = JobId::new(1);
        let JobRead::Recovered { result, .. } = jobs.result(&job.owner, id, None).unwrap() else {
            panic!("missing helper")
        };
        assert_eq!(result.outcome, JobOutcome::Interrupted);
        let (text, _) = result.output.fit(|_| true).unwrap();
        let mut remaining = text.as_str();
        for part in [
            "checking part 1",
            "echo part-$((1 + 40))",
            "part-41",
            "checking part 2",
            "echo part-$((2 + 40))",
            "part-42",
        ] {
            remaining = remaining
                .split_once(part)
                .unwrap_or_else(|| panic!("{part} missing in {text}"))
                .1;
        }
        for other in [
            JobOwner {
                subject: StateOwner::Subject("another".into()),
                ..job.owner.clone()
            },
            JobOwner {
                conversation: "another".into(),
                ..job.owner.clone()
            },
        ] {
            assert!(jobs.list(&other).is_empty());
            assert_eq!(jobs.result(&other, id, None), Err(JobRefusal::NotYours(id)));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_jobs_call_registers_the_jobs_claim() {
        let job = Job::start(quiet(), |context| context.with_participant(Some("p2"))).await;
        let (attestation, invocation) = job.run();
        let parent = job.parent(&attestation, &invocation);

        assert_eq!(parent.model.name(), "second-model");
        let claim = parent.claim.as_ref().unwrap();
        assert!(attestation == claim.bound_to(invocation.clone()));
        let chat = claim.scope.as_ref().unwrap();
        assert_eq!(chat.trigger, Trigger::Job);
        assert_eq!(chat.participant.as_deref(), Some("p2"));
        assert_eq!(
            chat.delivery,
            Some(DeliveryIdentity::new("1700000000.000200"))
        );
        let answer = job
            .fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("[probe]"))
            .await;
        assert_eq!(answer.unwrap(), "child answer");
        job.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_keeps_the_model_at_launch_across_later_failovers() {
        let routes = routes().await;
        let mut turn = None;
        let job = Job::start(quiet(), |mut context| {
            let (calls, route) = context.calls.as_mut().unwrap();
            let current = calls.track(&route.model);
            current.send_replace(Arc::clone(&routes.models["local-qwen"]));
            turn = Some(current);
            context
        })
        .await;
        let (attestation, invocation) = job.run();
        let parent = job.parent(&attestation, &invocation);
        assert_eq!(parent.model.name(), "local-qwen");
        assert!(turn.unwrap().is_closed(), "the job still follows the turn");
        job.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_stop_wins_over_a_pending_steer() {
        let (job, scope) = Job::with_call().await;
        let parent = job.fixture.live.parent(&scope).unwrap();
        let children = Arc::clone(&job.fixture.children);
        let child = tokio::spawn(async move {
            children
                .run(parent, "local-qwen", task("[wait] [hold cancellation]"))
                .await
        });
        job.fixture.script.entered().await;
        let id = job.jobs.list(&job.owner)[0].id;
        let live = job.jobs.table.lock().rows[0].live().next().unwrap();
        let steer = dekopon_agent::arrival::Lands::Interrupt(RunsAs {
            person: scope.subject,
            agent: scope.agent,
            cause: Cause::Asked,
        });
        assert!(
            live.arrive(&steer, &Shown::new("redirect".into()), None)
                .is_ok()
        );
        assert!(settled(|| job.fixture.script.stopped()).await);
        job.jobs.kill(&job.owner, id).unwrap();
        job.fixture.script.release.notify_one();
        assert!(matches!(
            tokio::time::timeout(WAIT, child).await.unwrap().unwrap(),
            Err(ChildRefusal::Cancelled)
        ));
        job.fixture.drain().await;
        assert_eq!(job.fixture.script.prompts.lock().len(), 1);
        job.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_jobs_cancel_cancels_the_child_of_its_call() {
        let job = Job::start(quiet(), |context| context).await;
        let (attestation, invocation) = job.run();
        let parent = job.parent(&attestation, &invocation);
        let children = Arc::clone(&job.fixture.children);
        let child =
            tokio::spawn(async move { children.run(parent, "local-qwen", task("[wait]")).await });
        job.fixture.script.entered().await;

        let rows = job.jobs.list(&job.owner);
        job.jobs.kill(&job.owner, rows[0].id).unwrap();

        let outcome = tokio::time::timeout(WAIT, child).await.unwrap().unwrap();
        assert!(matches!(outcome, Err(ChildRefusal::Cancelled)));
        assert!(settled(|| job.fixture.script.stopped()).await);
        job.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_jobs_invocations_and_its_turns_never_share_an_id() {
        let (provider, spans) = crate::tests::exporting_provider();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("job-ids"))),
        );
        let job = Job::start(dispatch, |context| context).await;
        let (attestation, invocation) = job.run();
        let parent = job.parent(&attestation, &invocation);
        let sequence = &parent.origin.identifiers;

        assert_eq!(invocation.as_str(), format!("{}-1", sequence.trace()));
        assert_eq!(
            sequence.next_invocation().as_str(),
            format!("{}-2", sequence.trace())
        );
        assert_ne!(invocation.as_str(), job.turn.next_invocation().as_str());
        let turn = job.turn.trace().to_string();
        job.stop().await;
        provider.force_flush().unwrap();
        let session = spans
            .0
            .lock()
            .iter()
            .find(|span| span.name == "gateway.turn")
            .map(|span| span.span_context.trace_id().to_string())
            .unwrap();
        assert_eq!(session, turn);
        provider.shutdown().unwrap();
    }
}
