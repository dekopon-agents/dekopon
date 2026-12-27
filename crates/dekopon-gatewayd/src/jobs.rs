use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    hash::{BuildHasher as _, RandomState},
    ops::Range,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use dekopon_agent::arrival::{
    AnswerBy, Arrival as _, Cause, Opening, ResultFor, RunsAs, Shown, StoppedJob as ToldJob,
};
use dekopon_agent::attachment::{AttachmentLimit, ChatAssetInputs, ReplyAttachments};
use dekopon_agent::prompt::{HelperRun, ScriptNotes};
use dekopon_agent::receipt::Sent;
use dekopon_agent::{BrokerLeg, IdSequence, current_trace_parent};
use dekopon_broker_protocol::{DeliveryIdentity, TraceParent, Trigger};
use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore, Sender, TryAcquireError};
use dekopon_core::{
    AgentId,
    spool::{CopyStatus, Receipt},
};
use dekopon_process::{
    CallBudget, CancelHandle, CancelSignal, ExitCode, JobId, JobOutcome, JobState, JobSummary,
    Limits as ShellLimits, SubagentId, TreeContext,
};
use dekopon_shell::{
    FINISHED_JOBS, Interpreter, JobControl, JobOutput, JobProgress, JobRead, JobRefusal, JobResult,
    JobRoom, JobSeed, JobWait, StartedSeed,
};
use tokio::sync::oneshot;

use crate::{
    asset::{AssetAccess, SessionAssets},
    calls::{Caller, TurnCalls},
    children::{Refused, Subagent},
    config::ResolvedBroker,
    conversation::ConversationKey,
    gateway::quiet::Activity,
    routes::BoundRoute,
    transport::{
        CancelRequest, InboundMessage, MAX_INBOUND_TEXT_BYTES, MessageId, OwnerStop, floor_boundary,
    },
    wake::{Anchor, JobReport},
};

mod files;
pub(crate) use files::JobFile;

const WAIT_SLICE: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobOwner {
    transport: String,
    conversation: String,
    subject: String,
    keeper: Keeper,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct RunId(u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Keeper {
    Conversation,
    Run(RunId),
}

impl Keeper {
    // A watch's check keeps its jobs under a run; the next start checks again, so a stop needn't wait.
    fn holds_a_stop(self) -> bool {
        match self {
            Self::Conversation => true,
            Self::Run(_) => false,
        }
    }

    fn has_ended(self, runs: &BTreeSet<RunId>) -> bool {
        match self {
            Self::Conversation => false,
            Self::Run(run) => !runs.contains(&run),
        }
    }
}

impl JobOwner {
    pub(crate) fn of(message: &InboundMessage) -> Self {
        Self {
            transport: message.transport.clone(),
            conversation: message.conversation.key(),
            subject: message.subject.name().canonical(),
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
    Owed,
    // That turn can still be refused, and then the report is owed again.
    WithTurn,
}

impl Report {
    const fn is_owed(self) -> bool {
        match self {
            Self::Owed => true,
            Self::NotOwed | Self::WithTurn => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Caught {
    Running,
    Unreported,
}

pub(crate) struct StoppedJob {
    id: JobId,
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
    // Anyone may stop a followed chat, so whoever speaks there next hears of it.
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
pub(crate) struct UntoldStops(BTreeMap<JobId, Untold>);

impl UntoldStops {
    // The conversation's key outlives a change of speaker or grants, so a job's script goes only to
    // a turn that shares the history it was started in.
    pub(crate) fn told_to(
        &self,
        access: &AssetAccess,
        speaker: &JobOwner,
    ) -> impl Iterator<Item = Opening> {
        let (mut stopped, mut readable, mut kept) = (Vec::new(), Vec::new(), Vec::new());
        for (&id, job) in &self.0 {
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
    notes: Option<Arc<dekopon_concurrency::Mutex<ScriptNotes>>>,
    id: JobId,
    starter: Option<JobId>,
    history: Option<History>,
    owner: JobOwner,
    anchor: Anchor,
    text: Arc<str>,
    state: RowState,
    started: Instant,
    turn_received_at: Instant,
    invitation: Option<crate::follow::RunningInvitation>,
    ended_by_invitation: bool,
    cancel: Option<CancelHandle>,
    numbered: Range<u64>,
    stop: Option<Stop>,
    waiters: usize,
    report: Report,
    file: Option<Arc<JobFile>>,
    recovered: Option<Duration>,
}

impl Row {
    fn report_helpers(&self, calls: Option<&TurnCalls>) -> Result<(), JobRefusal> {
        if let Some(notes) = &self.notes {
            let notes = notes.lock().clone();
            if notes.private.is_some() || !notes.helpers.is_empty() {
                let reader = calls
                    .filter(|calls| {
                        let reads = notes.private.iter().flat_map(BTreeMap::values);
                        calls.permits(notes.helpers.iter().chain(reads))
                    })
                    .ok_or(JobRefusal::NotYours(self.id))?;
                let mut report = reader.notes.lock();
                if let Some(read) = notes.private {
                    report.private.get_or_insert_default().extend(read);
                }
                for run in notes.helpers {
                    if !report.helpers.contains(&run) {
                        report.helpers.push(run);
                    }
                }
            }
        }
        Ok(())
    }

    fn is_stopped_by(&self, request: &CancelRequest) -> bool {
        self.owner.transport == request.transport
            && self.owner.subject == request.subject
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

    fn caught_by_stop(&mut self) -> Option<Caught> {
        if self.stop_running(Stop::Cancelled) {
            return Some(Caught::Running);
        }
        // The store may not hold this job's notice yet, so `announce` reads the stop here.
        self.report.is_owed().then(|| {
            self.report = Report::NotOwed;
            if let Some(file) = &self.file {
                file.remove();
            }
            Caught::Unreported
        })
    }

    fn stop_running(&mut self, stop: Stop) -> bool {
        match self.state {
            RowState::Running { .. } => {
                for child in self.live() {
                    child.stop();
                }
                if *self.stop.get_or_insert(stop) != Stop::Shutdown
                    && let Some(file) = &self.file
                {
                    file.remove();
                }
                if let Some(handle) = &self.cancel {
                    handle.cancel();
                }
                true
            }
            RowState::Finished { .. } => false,
        }
    }

    fn attached(&self) -> impl Iterator<Item = (Arc<Subagent>, &Attached)> {
        let children = match &self.state {
            RowState::Running { subagents, .. } => subagents.as_slice(),
            RowState::Finished { .. } => &[],
        };
        children
            .iter()
            .filter_map(|entry| Some((entry.child.upgrade()?, entry)))
    }

    fn live(&self) -> impl Iterator<Item = Arc<Subagent>> {
        self.attached().map(|(child, _)| child)
    }

    fn invitation_ended(&self) -> bool {
        self.invitation
            .as_ref()
            .is_some_and(|invitation| invitation.signal.is_cancelled())
    }

    fn takes_questions(&self) -> Result<(), MessageRefusal> {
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

    fn summary(&self, now: Instant) -> JobSummary {
        JobSummary {
            id: self.id,
            subagents: self.live().filter_map(|child| child.summary(now)).collect(),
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
    first_subagent: u64,
    runs: BTreeSet<RunId>,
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
        (owner, turn_received_at): (JobOwner, Instant),
        anchor: &Anchor,
        started: Instant,
        state: RowState,
    ) -> &mut Row {
        self.rows.push_back_mut(Row {
            notes: None,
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
            ended_by_invitation: false,
            cancel: None,
            numbered: self.first_subagent..self.first_subagent,
            stop: None,
            waiters: 0,
            report: Report::NotOwed,
            file: None,
            recovered: None,
        })
    }

    fn trim_results(&mut self) {
        let runs = &self.runs;
        self.rows.retain(|row| match row.state {
            RowState::Running { .. } => true,
            RowState::Finished { .. } => row.waiters > 0 || !row.owner.keeper.has_ended(runs),
        });
        while self.rows.len() > FINISHED_JOBS {
            let finished =
                self.rows
                    .iter()
                    .enumerate()
                    .filter_map(|(index, row)| match row.state {
                        RowState::Running { .. } => None,
                        RowState::Finished { ended, .. } => Some((index, ended, row.waiters)),
                    });
            if finished.clone().count() <= FINISHED_JOBS {
                break;
            }
            let Some((index, ..)) = finished
                .filter(|(_, _, waiters)| *waiters == 0)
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
        // Every running job can have a question and then its result waiting.
        let (notices, receiver) =
            dekopon_concurrency::Queue::refusing("jobs.notices", maximum.saturating_mul(2));
        Self {
            table: parking_lot::Mutex::new(Table {
                rows: VecDeque::with_capacity(maximum),
                next: 1,
                // Job numbers can start over at a restart, so a random start keeps an old answer from a new subagent.
                first_subagent: 100_000 + RandomState::new().hash_one(()) % 900_000,
                runs: BTreeSet::new(),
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
        self.folder = folder;
        if let Some(after) = after {
            self.table.get_mut().next = after.get().saturating_add(1);
        }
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

    // Held while the job's process starts, which is before anyone can see the job.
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
        owner: (JobOwner, Instant),
        anchor: Anchor,
        printed: (Arc<str>, JobProgress),
    ) -> Result<Admitted, JobRefusal> {
        let slot = self.reserve(&starter, &owner.0)?;
        self.admit_to(
            (slot, starter.tree.remaining()),
            (starter, None),
            owner,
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
        (starter, calls): (Starter<'_>, Option<&mut TurnCalls>),
        (owner, turn_received_at): (JobOwner, Instant),
        anchor: Anchor,
        (text, progress): (Arc<str>, JobProgress),
    ) -> Result<Admitted, JobRefusal> {
        let id = self.table.lock().allocate()?;
        let notes = calls.map(|calls| {
            calls.freeze_for_job(id);
            Arc::clone(&calls.notes)
        });
        let text = job_label(text, notes.as_deref());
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
        row.notes = notes;
        row.file.clone_from(&file);
        row.starter = job;
        row.history = history;
        row.invitation = invitation.cloned();
        row.cancel = Some(handle);
        drop(table);
        Ok(Admitted {
            run: JobRun {
                jobs: Arc::clone(self),
                id,
                keeper,
                anchor,
                starter: trace,
                file,
                completion: None,
                permit: Some(permit),
                completed_trace: None,
                completed_span: None,
            },
            signal,
            thread,
        })
    }

    fn finish(&self, run: &JobRun, ended: Ended, permit: Permit) {
        let id = run.id;
        let mut table = self.table.lock();
        let finished = table.rows.iter_mut().find(|row| row.id == id).map(|row| {
            if row.stop.is_none() && row.invitation_ended() {
                row.stop_running(Stop::Cancelled);
                row.ended_by_invitation = true;
            }
            let outcome = match (row.stop, ended.ending) {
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
            let result = Arc::new(JobResult {
                outcome,
                exit: ended.exit,
                output: ended.output,
                assets: assets.unwrap_or_default(),
                asset_errors: Vec::new(),
            });
            row.state = RowState::Finished {
                result: Arc::clone(&result),
                scope,
                ended: now,
            };
            row.cancel = None;
            let waited = row.waiters > 0;
            row.report = match (run.keeper, outcome) {
                (
                    Keeper::Conversation,
                    JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Deadline,
                ) if !waited => Report::Owed,
                (
                    Keeper::Conversation,
                    JobOutcome::Succeeded
                    | JobOutcome::Failed
                    | JobOutcome::Deadline
                    | JobOutcome::Cancelled
                    | JobOutcome::Killed
                    | JobOutcome::Interrupted,
                )
                | (Keeper::Run(_), _) => Report::NotOwed,
            };
            let notes = row
                .notes
                .as_ref()
                .map(|notes| notes.lock().clone())
                .unwrap_or_default();
            let result = for_notice(id, result, &notes);
            if let Some(completion) = &run.completion {
                completion.publish(&result);
            }
            (
                result,
                (waited, row.report.is_owed(), notes.helpers),
                Arc::clone(&row.text),
                now.saturating_duration_since(row.started),
                (row.turn_received_at, row.invitation.clone()),
            )
        });
        if run.keeper.holds_a_stop() {
            table.last_ended = Some(tokio::time::Instant::now());
        }
        table.trim_results();
        drop(permit);
        drop(table);
        let noticed = finished
            .as_ref()
            .is_some_and(|(_, (_, noticed, _), ..)| *noticed);
        if let (Some(file), Some((result, _, _, after, _))) = (&run.file, &finished) {
            file.end(result, *after);
        }
        self.ended.notify_all();
        if let Some((result, (waited, _, helpers), text, after, (turn_received_at, invitation))) =
            finished
        {
            let outcome = result.outcome;
            let record = || record_finish(&run.anchor, id, &result, after, Execution::Background);
            if let Some(span) = &run.completed_span {
                span.in_scope(record);
            } else {
                record();
            }
            tracing::debug!(
                event = "gateway_job_finished",
                job.id = id.get(),
                agent = %run.anchor.agent(),
                job.outcome = outcome.as_str(),
                job.exit_code = result.exit.get(),
                job.waited = waited,
                job.output.bytes = result.output.receipt.bytes,
                "gateway.job.finished"
            );
            if noticed {
                let mut header = notice_header(id, result.exit, after.as_secs());
                for helper in &helpers {
                    header.push_str(&format!("[gateway: {helper}]\n"));
                }
                let (body, metadata) = notice_body(header, &text, &result);
                self.announce(FinishedJob {
                    id,
                    anchor: run.anchor.clone(),
                    announcement: Announcement::Live {
                        body,
                        receipt: JobNotice {
                            result,
                            metadata,
                            helpers,
                        },
                    },
                    trace: run.completed_trace,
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
            tracing::debug!(%error, job.id = %id, "gateway.job.notice.unsent");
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
            .filter(|row| match row.state {
                RowState::Running { .. } => row.owner.keeper.holds_a_stop(),
                RowState::Finished { .. } => false,
            })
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

    #[cfg(test)]
    pub(crate) fn result(
        &self,
        owner: &JobOwner,
        id: JobId,
        reader: Option<&SessionAssets>,
    ) -> Result<JobRead, JobRefusal> {
        self.result_in(owner, id, reader, None)
    }

    fn result_in(
        &self,
        owner: &JobOwner,
        id: JobId,
        reader: Option<&SessionAssets>,
        calls: Option<&TurnCalls>,
    ) -> Result<JobRead, JobRefusal> {
        let mut table = self.table.lock();
        let row = table.owned(owner, id)?;
        let script = row.recovered.map(|_| Arc::clone(&row.text));
        let (mut result, scope) = match &row.state {
            RowState::Running { progress, .. } => {
                let progress = progress.clone();
                drop(table);
                // A job marks its notes before it prints a private page.
                let output = progress.snapshot();
                self.table.lock().owned(owner, id)?.report_helpers(calls)?;
                return Ok(JobRead::Running(Box::new(output)));
            }
            RowState::Finished { result, scope, .. } => (Arc::clone(result), scope.clone()),
        };
        row.report_helpers(calls)?;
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
        self.wait_in(owner, ids, keep_waiting, &Recording::None, None)
    }

    fn wait_in(
        &self,
        owner: &JobOwner,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
        recording: &Recording,
        calls: Option<&TurnCalls>,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        let mut answers = Vec::with_capacity(ids.len());
        let mut held = Vec::with_capacity(ids.len());
        let mut table = self.table.lock();
        for &id in ids {
            match table.owned(owner, id) {
                Ok(row) => {
                    row.waiters += 1;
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
        loop {
            let mut pending = false;
            for (answer, &id) in answers.iter_mut().zip(ids) {
                if answer.is_some() {
                    continue;
                }
                match waiters.table.owned(owner, id) {
                    Ok(row) => match &row.state {
                        RowState::Finished { result, .. } => {
                            if let Err(error) = row.report_helpers(calls) {
                                *answer = Some(Err(error));
                                continue;
                            }
                            if row.report != Report::WithTurn
                                && let Some(file) = row.file.take()
                            {
                                match recording {
                                    Recording::Turn(turn) => turn.told_jobs(&[file]),
                                    Recording::Job(parent) => parent.waited_for(&file),
                                    Recording::None => file.remove(),
                                }
                            }
                            if row.report != Report::WithTurn {
                                collected.push(id);
                                row.report = Report::NotOwed;
                            }
                            *answer = Some(Ok(JobWait::Exited(Arc::clone(result))));
                        }
                        RowState::Running { .. } => pending = true,
                    },
                    Err(refusal) => *answer = Some(Err(refusal)),
                }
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
            .map(|answer| answer.unwrap_or(Ok(JobWait::Interrupted)))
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
            let ended_by_invitation = std::mem::take(&mut row.ended_by_invitation);
            let Some(caught) = row
                .caught_by_stop()
                .or(ended_by_invitation.then_some(Caught::Running))
            else {
                continue;
            };
            match caught {
                Caught::Running => {
                    tracing::info!(audit.event = "gateway.follow", operation = "job-stopped", stopper = %stop.subject, turn.owner = %row.owner.subject, invitation, job.id = %row.id, "gateway.follow");
                }
                Caught::Unreported => {}
            }
            untold.0.extend(row.untold(caught, Some(key)));
        }
        drop(table);
        // The person's own stop runs first and names a finished job to their next turn only.
        for (id, job) in self.untold_stops.lock().iter_mut() {
            if invited.contains(id) {
                job.to = TellTo::Chat(key.to_owned());
            }
        }
        if let Some(store) = &self.ended_jobs {
            store.withdraw_jobs(|report| match report {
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
            if !scope.includes(row.turn_received_at, row.invitation.is_some())
                || !row.is_stopped_by(request)
            {
                continue;
            }
            let was_ending = row.stop.is_some();
            let Some(caught) = row.caught_by_stop() else {
                continue;
            };
            match caught {
                Caught::Running => stopped.push(StoppedJob {
                    id: row.id,
                    was_ending,
                    anchor: row.anchor.clone(),
                }),
                // The person's line counts it only if the store holds its notice.
                Caught::Unreported => {}
            }
            untold.0.extend(row.untold(caught, None));
        }
        drop(table);
        if let Some(store) = &self.ended_jobs {
            let withdrawn = store.withdraw_jobs(|report| {
                let in_scope = match report {
                    JobReport::Finished(job) => {
                        scope.includes(job.turn_received_at, job.invitation.is_some())
                    }
                    // Its turn came before this start, and its stored row names no invitation.
                    JobReport::Restored(_) => true,
                };
                in_scope && report.is_stopped_by(request)
            });
            stopped.extend(withdrawn.into_iter().filter_map(|report| {
                Some(StoppedJob {
                    id: report.id(),
                    was_ending: false,
                    anchor: report.anchor()?.clone(),
                })
            }));
        }
        (stopped, untold)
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
        (!stops.is_empty()).then_some(UntoldStops(stops))
    }

    pub(crate) fn keep_untold_stops(&self, stops: UntoldStops) {
        self.untold_stops.lock().extend(stops.0);
    }

    pub(crate) fn seal(&self) {
        let mut table = self.table.lock();
        table.sealed = true;
        for row in &mut table.rows {
            row.stop_running(Stop::Shutdown);
        }
    }

    pub(crate) fn kill(&self, owner: &JobOwner, id: JobId) -> Result<(), JobRefusal> {
        let mut table = self.table.lock();
        if !table.owned(owner, id)?.stop_running(Stop::Killed) {
            return Err(JobRefusal::Finished(id));
        }
        let mut group = BTreeSet::from([id]);
        // A job's row always comes after its starter's, so one pass reaches every descendant.
        for row in &mut table.rows {
            if row.starter.is_some_and(|starter| group.contains(&starter)) {
                group.insert(row.id);
                row.stop_running(Stop::Killed);
            }
        }
        Ok(())
    }

    pub(crate) fn number_subagent(&self, job: JobId) -> Option<SubagentId> {
        let mut table = self.table.lock();
        let row = table.rows.iter_mut().find(|row| row.id == job)?;
        let number = row.numbered.end;
        row.numbered.end += 1;
        Some(SubagentId::new(job, number))
    }

    pub(crate) fn attach(
        &self,
        caller: Caller,
        child: &Arc<Subagent>,
        may_ask: &MayAsk,
    ) -> AnswerBy {
        let Some(id) = caller.job() else {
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
                subagents.retain(|entry| entry.child.strong_count() != 0);
                subagents.push(Attached {
                    id: caller.subagent(),
                    child: Arc::downgrade(child),
                    may_ask: may_ask.clone(),
                });
            }
            Row { .. } => child.stop(),
        }
        row.answers(may_ask)
    }

    pub(crate) fn only_the_parent(&self, id: JobId, calls: &CallBudget) -> MessageRefusal {
        let table = self.table.lock();
        let row = table.rows.iter().find(|row| row.id == id);
        match row.map(Row::takes_questions) {
            Some(Ok(())) if !calls.is_spent() => MessageRefusal::ParentOnly,
            Some(Ok(()) | Err(_)) | None => MessageRefusal::NoJobs,
        }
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
                tracing::debug!(%error, job.id = %id, "gateway.question.unsent");
                MessageRefusal::ParentBusy
            })?;
        Ok(answer)
    }

    pub(crate) fn message(
        &self,
        scope: &dekopon_broker_protocol::gateway_control::Scope,
        to: To,
        text: &str,
        when: crate::session::When,
        sent: Option<&Sent>,
    ) -> Result<Reached, MessageRefusal> {
        if text.trim().is_empty() {
            return Err(MessageRefusal::MissingText);
        }
        let id = to.job();
        let owner = JobOwner {
            transport: scope.transport.to_string(),
            conversation: scope.conversation.key(),
            subject: scope.subject.canonical(),
            keeper: Keeper::Conversation,
        };
        let children: Vec<_> = {
            let mut table = self.table.lock();
            let Ok(row) = table.owned(&owner, id) else {
                let now = Instant::now();
                let mut ids: Vec<_> = table
                    .rows
                    .iter()
                    .filter(|row| {
                        row.owner == owner && row.live().any(|child| child.summary(now).is_some())
                    })
                    .map(|row| row.id.to_string())
                    .collect();
                let hint = match ids.pop() {
                    None => "no subagents are running; check jobs".to_owned(),
                    Some(last) if ids.is_empty() => format!("a subagent is running in job {last}"),
                    Some(last) => format!(
                        "subagents are running in jobs {} and {last}",
                        ids.join(", ")
                    ),
                };
                return Err(MessageRefusal::NotYours(id, hint));
            };
            if let To::One(one) = to
                && !row.numbered.contains(&one.number())
            {
                return Err(MessageRefusal::NoSubagent(one));
            }
            match &row.state {
                RowState::Finished { .. } => return Err(MessageRefusal::JobEnded(id)),
                RowState::Running { subagents, .. } if subagents.is_empty() => {
                    return Err(MessageRefusal::NotStarted(id));
                }
                RowState::Running { .. } => row
                    .attached()
                    .filter(|(_, entry)| match to {
                        To::All(_) => true,
                        To::One(one) => entry.id == Some(one),
                    })
                    .map(|(child, entry)| (child, row.answers(&entry.may_ask)))
                    .collect(),
            }
        };
        let who = RunsAs {
            person: scope.subject.clone(),
            agent: scope.agent.clone(),
            cause: Cause::Asked,
        };
        let mut accepted = 0;
        let mut full = 0;
        for (child, answers) in children {
            let message = crate::session::FromParent {
                who: who.clone(),
                text: text.to_owned(),
                when,
                answers,
            };
            let lands = message.lands();
            let shown = message
                .words()
                .at_arrival()
                .ok_or(MessageRefusal::MissingText)?;
            match child.arrive(&lands, &Shown::new(shown), sent) {
                Ok(()) => {
                    child.answered();
                    accepted += 1;
                }
                Err(Refused::Full) => full += 1,
                Err(Refused::Finished) => {}
            }
        }
        match (accepted, full) {
            (0, 0) => Err(MessageRefusal::SubagentEnded(to)),
            (0, _) => Err(MessageRefusal::Full(to)),
            _ => Ok(Reached { accepted, full }),
        }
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

#[derive(Clone, Copy, Debug)]
pub(crate) enum To {
    All(JobId),
    One(SubagentId),
}

impl To {
    const fn job(self) -> JobId {
        match self {
            Self::All(job) => job,
            Self::One(id) => id.job(),
        }
    }
}

impl std::fmt::Display for To {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::All(job) => write!(formatter, "the subagent in job {job}"),
            Self::One(id) => write!(formatter, "subagent {id}"),
        }
    }
}

pub(crate) struct Reached {
    pub(crate) accepted: usize,
    pub(crate) full: usize,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MessageRefusal {
    #[error("job {0} is not one of this conversation's jobs; {1}")]
    NotYours(JobId, String),
    #[error("job {0} has finished; read it with jobs --result {0}")]
    JobEnded(JobId),
    #[error("job {0} has not started a subagent yet; send this again in a moment")]
    NotStarted(JobId),
    #[error("job {job} has no subagent {0}; if a question showed that number, the subagent that asked has ended, and `jobs` lists what runs now", job = .0.job())]
    NoSubagent(SubagentId),
    #[error("{0} has finished or is writing its last reply; job {job} is still running", job = .0.job())]
    SubagentEnded(To),
    #[error("{0} has too many messages waiting; send this again in a moment")]
    Full(To),
    #[error("the message is empty; include text after the job number")]
    MissingText,
    #[error("no agent started you, so 0 reaches nobody; use a job number from jobs")]
    NoParent,
    #[error("--steer reaches only a subagent; send this to 0 without it")]
    SteeredParent,
    #[error("a subagent has no jobs of its own; put this in your final answer")]
    NoJobs,
    #[error("a subagent has no jobs of its own; send this to 0, the agent that started you")]
    ParentOnly,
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
            Self::NotYours(..) => "not-yours",
            Self::JobEnded(_) => "job-ended",
            Self::NotStarted(_) => "not-started",
            Self::NoSubagent(_) => "no-subagent",
            Self::SubagentEnded(_) => "subagent-ended",
            Self::Full(_) => "full",
            Self::MissingText => "missing-text",
            Self::NoParent => "no-parent",
            Self::SteeredParent => "steered-parent",
            Self::NoJobs => "no-jobs",
            Self::ParentOnly => "parent-only",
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
    pub(crate) signal: CancelSignal,
    pub(crate) thread: crate::threads::Ticket,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobNotice {
    pub(crate) helpers: Vec<Arc<HelperRun>>,
    pub result: Arc<JobResult>,
    pub metadata: usize,
}

impl JobNotice {
    pub(crate) fn permits(&self, calls: Option<&TurnCalls>) -> bool {
        self.helpers.is_empty() || calls.is_some_and(|calls| calls.permits(self.helpers.iter()))
    }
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
    Live { body: String, receipt: JobNotice },
    Restart(std::time::SystemTime),
}

#[derive(Clone)]
pub(crate) struct FinishedJob {
    id: JobId,
    anchor: Anchor,
    announcement: Announcement,
    trace: Option<TraceParent>,
    ended: std::time::SystemTime,
    withdrawal: Withdrawal,
    turn_received_at: Instant,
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

    pub(crate) fn message(&self, late: &str) -> InboundMessage {
        let (mut body, mut notice) = match &self.announcement {
            Announcement::Live { body, receipt } => (body.clone(), Some(receipt.clone())),
            Announcement::Restart(at) => (files::notice(*at, &self.files), None),
        };
        if !late.is_empty() {
            if let Some(notice) = &mut notice {
                body.truncate(notice.metadata);
                body.insert_str(0, late);
                notice.metadata = fit_notice(&mut body, &notice.result.output);
            } else {
                body.insert_str(0, late);
            }
        }
        let mut message = self.anchor.job_inbound(self.id, body, self.trace);
        if let MessageId::Job { receipt, ended, .. } = &mut message.message_id {
            *receipt = notice;
            // A room knows a notice offered again by this time.
            *ended = self.ended;
        }
        self.withdrawal.covers(&mut message);
        message
    }
}

fn job_label(text: Arc<str>, notes: Option<&Mutex<ScriptNotes>>) -> Arc<str> {
    notes
        .and_then(|notes| notes.lock().omission())
        .map_or(text, Arc::from)
}

fn for_notice(id: JobId, result: Arc<JobResult>, notes: &ScriptNotes) -> Arc<JobResult> {
    if notes.private.is_some() {
        let reference =
            format!("[gateway: private helper history omitted. Use jobs --result {id}]");
        let bytes = reference.len() as u64;
        Arc::new(JobResult {
            output: JobOutput::inline(
                reference,
                Receipt {
                    lines: 1,
                    bytes,
                    copy: CopyStatus::NotKept {
                        reason: "private history".into(),
                    },
                },
                None,
            ),
            ..(*result).clone()
        })
    } else {
        result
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
    let metadata = fit_notice(&mut body, &result.output);
    (body, metadata)
}

pub(crate) fn fit_notice(body: &mut String, output: &JobOutput) -> usize {
    let window = match output.fit(|text| body.len() + text.len() <= MAX_INBOUND_TEXT_BYTES) {
        Ok((text, _)) => text,
        Err(error) if error.minimum.len() < MAX_INBOUND_TEXT_BYTES => error.minimum,
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_job_notice_too_large", class: "size", error: &error, job.notice.bytes = error.minimum.len());
            "[gateway: job result cannot fit in this notice. Use jobs --result to read it.]"
                .to_owned()
        }
    };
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
            subject = %self.owner.subject,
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
            }
        }
        self.table.trim_results();
    }
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Ran { expired: bool },
    Abandoned,
}

struct Ended {
    exit: ExitCode,
    output: JobOutput,
    assets: Option<(Arc<AssetAccess>, Vec<u64>)>,
    ending: Ending,
}

impl Ended {
    fn abandoned(message: &str) -> Self {
        Self {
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
            assets: None,
            ending: Ending::Abandoned,
        }
    }
}

pub(crate) struct JobRun {
    jobs: Arc<Jobs>,
    id: JobId,
    keeper: Keeper,
    anchor: Anchor,
    starter: Option<TraceParent>,
    file: Option<Arc<JobFile>>,
    completion: Option<dekopon_shell::JobCompletion>,
    permit: Option<Permit>,
    completed_trace: Option<TraceParent>,
    completed_span: Option<tracing::Span>,
}

impl JobRun {
    fn finish_with_trace(mut self, ended: Ended, trace: Option<TraceParent>, span: tracing::Span) {
        self.completed_trace = trace;
        self.completed_span = Some(span);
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
pub(crate) struct ReadOnlyRun {
    jobs: Arc<Jobs>,
    id: RunId,
}

impl ReadOnlyRun {
    pub(crate) fn begin(jobs: Arc<Jobs>) -> Self {
        let mut table = jobs.table.lock();
        let id = RunId(table.next_run);
        table.next_run += 1;
        table.runs.insert(id);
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

impl Drop for ReadOnlyRun {
    fn drop(&mut self) {
        let mut table = self.jobs.table.lock();
        table.runs.remove(&self.id);
        for row in &mut table.rows {
            if row.owner.keeper == Keeper::Run(self.id) {
                row.stop_running(Stop::Cancelled);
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

#[derive(Clone)]
pub(crate) struct JobContext {
    turn_received_at: Instant,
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
    participant: Option<String>,
    participant_delivery: Option<DeliveryIdentity>,
    assets: Option<Arc<SessionAssets>>,
    thread_asset_import: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
    invitation: Option<crate::follow::RunningInvitation>,
    calls: Option<(TurnCalls, BoundRoute)>,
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
            owner: JobOwner::of(message),
            turn_received_at: message.asked_at().into_std(),
            job: None,
            recording: Recording::None,
            history: None,
            anchor,
            broker,
            runtime: tokio::runtime::Handle::current(),
            limits,
            origin: Origin::Turn(Trigger::Job),
            participant: None,
            participant_delivery,
            assets: None,
            thread_asset_import: None,
            invitation: None,
            calls: None,
        }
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
        self.calls = calls;
        self
    }

    pub(crate) fn within(mut self, run: Option<&ReadOnlyRun>) -> Self {
        if let Some(run) = run {
            self.owner.keeper = Keeper::Run(run.id);
            self.anchor = self.anchor.unstored();
            self.history = None;
            self.origin = Origin::Turn(Trigger::Probe);
        }
        self
    }

    pub(crate) fn from_probe(
        run: &ReadOnlyRun,
        anchor: Anchor,
        broker: ResolvedBroker,
        runtime: tokio::runtime::Handle,
        limits: ShellLimits,
        turn_received_at: Instant,
    ) -> Self {
        let owner = JobOwner {
            transport: anchor.transport().to_string(),
            conversation: anchor.conversation().key(),
            subject: anchor.subject().canonical(),
            keeper: Keeper::Run(run.id),
        };
        Self {
            jobs: Arc::clone(&run.jobs),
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
            participant: None,
            participant_delivery: None,
            assets: None,
            thread_asset_import: None,
            invitation: None,
            calls: None,
        }
    }

    const fn trigger(&self) -> Trigger {
        match self.origin {
            Origin::Turn(trigger) | Origin::Tree(trigger) => trigger,
        }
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
        let mut claim = self.anchor.claim(self.trigger());
        if let Some(scope) = &mut claim.scope {
            scope.participant = self.participant.clone();
            if self.participant.is_some() {
                scope.delivery = self.participant_delivery.clone();
            }
        }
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
            leg.with_identifiers(identifiers)
                .with_cancel_signal(signal)
                .with_thread_asset_import(self.thread_asset_import.clone())
                .with_job_control(Arc::new(nested)),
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
                tree
            }
            Origin::Tree(_) => seed.tree().clone(),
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
        let tree = if self.trigger() == Trigger::Probe {
            tree.clone().with_parent_cancel(signal.clone())
        } else {
            let mut signals = vec![signal.clone()];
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
        let Some(mut leg) = self.connect(signal, identifiers) else {
            return Ended::abandoned("[gateway: the broker could not be reached to run the job]");
        };
        if let Some(assets) = &self.assets {
            let slot = Arc::new(ReplyAttachments::new(
                AttachmentLimit::NONE,
                Arc::<SessionAssets>::clone(assets),
                self.owner.transport.clone(),
            ));
            leg = leg
                .with_provider_attachments(slot)
                .with_chat_asset_inputs(ChatAssetInputs::new(Arc::<SessionAssets>::clone(assets)));
        }
        let outcome = seed.run(&leg, &tree);
        let expired = tree.expired();
        Ended {
            exit: outcome.exit_code,
            output: outcome
                .output
                .settle_job(|whole| self.keep_output(&leg, whole)),
            assets: self
                .asset_scope(&outcome.assets)
                .map(|scope| (scope, outcome.assets)),
            ending: Ending::Ran { expired },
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
        let span = tracing::info_span!(
            target: "job",
            parent: None,
            "gateway.job",
            job.id = run.id.get(),
        );
        if let Some(parent) = run.starter {
            dekopon_telemetry::link_remote(
                &span,
                dekopon_telemetry::TraceContextParts {
                    trace_id: parent.trace_id(),
                    span_id: parent.parent_id(),
                    flags: parent.flags(),
                },
            );
        }
        let parent = span.in_scope(current_trace_parent);
        let identifiers = span.in_scope(IdSequence::for_session);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            span.in_scope(|| context.run(seed, &tree, signal, identifiers))
        }));
        match result {
            Ok(ended) => run.finish_with_trace(ended, parent, span),
            Err(panic) => {
                run.finish_with_trace(
                    Ended::abandoned("[gateway: the job stopped before it could finish]"),
                    parent,
                    span,
                );
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl JobControl for JobContext {
    fn printed(&self, print: dekopon_shell::limits::JobPrint) {
        if self
            .calls
            .as_ref()
            .is_some_and(|(calls, _)| calls.notes.lock().private.is_some())
        {
            return;
        }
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
        let mut context = self.clone();
        let Admitted {
            mut run,
            signal,
            thread,
        } = self.jobs.admit_to(
            (slot, tree.remaining()),
            (starter, context.calls.as_mut().map(|(calls, _)| calls)),
            (self.owner.clone(), self.turn_received_at),
            self.anchor.clone(),
            (Arc::clone(text), started.seed().progress()),
        )?;
        run.completion = Some(started.seed().completion.clone());
        let id = run.id;
        tracing::info!(name: "job.started", target: "job", {
            job.id = %id,
            job.deadline_ms = tree.remaining().as_millis() as u64,
            job.script.head = %dekopon_core::bounded_display(text).text(),
            job.script.bytes = text.len(),
            agent = %self.anchor.agent(),
            conversation.id = %self.anchor.conversation().key(),
            subject = %self.anchor.subject().canonical(),
        }, "job.started");
        context.job = Some(id);
        context.recording = run.file.clone().map_or(Recording::None, Recording::Job);
        let started = Started {
            context,
            run,
            seed: started,
            tree,
            signal,
        };
        let _runtime = self.runtime.enter();
        let subscriber = tracing::dispatcher::get_default(Clone::clone);
        match thread.spawn(crate::threads::Work::Job, move || {
            tracing::dispatcher::with_default(&subscriber, || started.run());
        }) {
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
        if self
            .calls
            .as_ref()
            .is_some_and(|(calls, _)| calls.notes.lock().private.is_some())
        {
            return dekopon_shell::Kept::Nowhere;
        }
        match self.trigger() {
            Trigger::Probe => dekopon_shell::Kept::Failed {
                reason: "checks and digests are read-only".into(),
            },
            Trigger::Message | Trigger::Wake | Trigger::Job => {
                crate::spools::Live::default().keep(invoker, whole)
            }
        }
    }

    fn file(
        &self,
        text: Arc<str>,
        started: Instant,
        result: Arc<JobResult>,
    ) -> Result<JobId, JobRefusal> {
        let notes = self
            .calls
            .as_ref()
            .map(|(calls, _)| Arc::new(Mutex::new("job.notes", calls.notes.lock().clone())));
        let text = job_label(text, notes.as_deref());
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
        row.notes = notes;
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
        JobRoom {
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
        self.jobs.wait_in(
            &self.owner,
            ids,
            keep_waiting,
            &self.recording,
            self.calls.as_ref().map(|(calls, _)| calls),
        )
    }

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        self.jobs.result_in(
            &self.owner,
            id,
            self.assets.as_deref(),
            self.calls.as_ref().map(|(calls, _)| calls),
        )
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

    pub(crate) async fn assert_helper_delivery(fixture: &Fixture, parent: &ParentCall) {
        let jobs = &fixture.children.jobs;
        let mut notices = jobs.take_notices();
        let (anchor, message) = asked(SUBJECT);
        let owner = JobOwner::of(&message);
        let leg = BrokerLeg::connect(fixture.children.client().unwrap(), parent.claim.clone())
            .await
            .unwrap();
        let mut reader =
            TurnCalls::new(Arc::clone(&fixture.live), Arc::clone(&parent.origin.routes));
        reader.authority = crate::children::Authority::of(&leg, None).map(Arc::new);
        let admitted = jobs
            .admit(
                (owner.clone(), Instant::now()),
                anchor,
                None,
                "review &".into(),
                parent.tree.shell_threads(),
            )
            .unwrap();
        let id = admitted.run.id;
        jobs.table.lock().owned(&owner, id).unwrap().notes = Some(Arc::clone(&parent.origin.notes));
        admitted.run.finish_with_trace(
            Ended::abandoned("other output"),
            None,
            tracing::Span::none(),
        );
        let notice = notices.try_recv().unwrap();
        let MessageId::Job {
            receipt: Some(receipt),
            ..
        } = notice.message_id
        else {
            panic!("missing job receipt");
        };
        assert!(notice.text.contains("other output"));
        assert!(receipt.permits(Some(&reader)));
        assert_eq!(
            jobs.result_in(&owner, id, None, Some(&reader)),
            Ok(JobRead::Finished(Arc::clone(&receipt.result)))
        );
        assert_eq!(
            jobs.wait_in(&owner, &[id], &|| true, &Recording::None, Some(&reader)),
            [Ok(JobWait::Exited(Arc::clone(&receipt.result)))]
        );
        fixture
            .live
            .histories
            .forget(parent.claim.as_ref().unwrap());
        assert!(!receipt.permits(Some(&reader)));
        assert_eq!(
            jobs.result_in(&owner, id, None, Some(&reader)),
            Err(JobRefusal::NotYours(id))
        );
        assert_eq!(
            jobs.wait_in(&owner, &[id], &|| true, &Recording::None, Some(&reader)),
            [Err(JobRefusal::NotYours(id))]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_queued_helper_notice_needs_the_same_person_and_current_access() {
        use crate::children::{Authority, tests::claim};
        let fixture = Fixture::new(false, Vec::new(), 2).await;
        let tree = fixture.tree(Duration::from_secs(60));
        fixture.broker.messaging.store(true, Ordering::Release);
        let original = claim("writer", ChatTransportKind::Local, direct("second"), None);
        let turn = fixture.register(&original, &tree);
        let parent = fixture.call(&turn);
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("read"))
            .await
            .unwrap();
        let notice = JobNotice {
            helpers: std::mem::take(&mut parent.origin.notes.lock().helpers),
            result: Arc::new(JobResult {
                outcome: JobOutcome::Failed,
                exit: ExitCode::FAILURE,
                output: Ended::abandoned("result").output,
                assets: Vec::new(),
                asset_errors: Vec::new(),
            }),
            metadata: 0,
        };
        let reader = async |claim: Attestation| {
            let leg = BrokerLeg::connect(fixture.children.client().unwrap(), Some(claim))
                .await
                .unwrap();
            let mut reader =
                TurnCalls::new(Arc::clone(&fixture.live), Arc::clone(&parent.origin.routes));
            reader.authority = Authority::of(&leg, None).map(Arc::new);
            reader
        };
        let owner = reader(original.clone()).await;
        let page = fixture
            .live
            .histories
            .page(
                &parent,
                owner.authority.as_ref().unwrap(),
                &serde_json::from_str("{}").unwrap(),
            )
            .unwrap();
        assert!(page.contains("run 1"));
        let jobs = &fixture.children.jobs;
        let (anchor, message) = asked(SUBJECT);
        let starter = JobOwner::of(&message);
        let admitted = jobs
            .admit(
                (starter.clone(), Instant::now()),
                anchor,
                None,
                "dekopon agent history &".into(),
                tree.shell_threads(),
            )
            .unwrap();
        let id = admitted.run.id;
        jobs.table.lock().owned(&starter, id).unwrap().notes =
            Some(Arc::clone(&parent.origin.notes));
        admitted
            .run
            .finish_with_trace(Ended::abandoned(&page), None, tracing::Span::none());
        let check = |reader: &TurnCalls, allowed| {
            assert_eq!(notice.permits(Some(reader)), allowed);
            let result = jobs.result_in(&starter, id, None, Some(reader));
            if allowed {
                assert!(matches!(result, Ok(JobRead::Finished(_))), "{result:?}");
            } else {
                assert_eq!(result, Err(JobRefusal::NotYours(id)));
            }
        };
        check(&owner, true);
        let mut other = original.clone();
        other.subjects =
            dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u8xyz".parse().unwrap())
                .unwrap();
        check(&reader(other).await, false);
        fixture.broker.workspace.store(true, Ordering::Release);
        let expanded = reader(original.clone()).await;
        fixture
            .live
            .histories
            .recheck(&original, expanded.authority.as_deref());
        check(&expanded, true);
        fixture.broker.messaging.store(false, Ordering::Release);
        let reduced = reader(original.clone()).await;
        check(&reduced, false);
        fixture
            .live
            .histories
            .recheck(&original, reduced.authority.as_deref());
        check(&owner, false);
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
            let metadata = fit_notice(&mut body, &output);
            assert!(body.starts_with("[gateway: job 1 finished, exit 0, after 1s]\n"));
            assert!(body.len() <= MAX_INBOUND_TEXT_BYTES);
            let receipt = output.receipt.to_string();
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
            let job = Self::start(quiet(), |context| context).await;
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
            let mut fixture = Fixture::new(false, Vec::new(), 2).await;
            let children = Arc::get_mut(&mut fixture.children).unwrap();
            Arc::get_mut(&mut children.jobs).unwrap().folder = folder;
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
                    tracing::info_span!("gateway.session").in_scope(|| {
                        let turn = IdSequence::for_session();
                        let started = Interpreter::new(limits, threads)
                            .with_tool_output(Arc::default())
                            .run("probe &", &Starter(context));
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
        let folder = crate::session::Folder::beside(&directory.path().join("state.sqlite"));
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
        document["routes"][0]["agent"] = serde_json::json!("writer");
        document["routes"][0]["memory"] =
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
        let reports = jobs.read_files(&routes, std::time::SystemTime::now(), &BTreeMap::new());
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
                subject: "another".into(),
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
    async fn running_output_is_snapshotted_before_its_privacy_check() {
        let (job, scope) = Job::with_call().await;
        let parent = job.fixture.live.parent(&scope).unwrap();
        let strategy = parent.tree.tool_output.as_ref().unwrap();
        let id = job.jobs.list(&job.owner)[0].id;
        let before = Arc::strong_count(strategy);
        let jobs = Arc::clone(&job.jobs);
        let owner = job.owner.clone();
        let read = {
            let mut notes = parent.origin.notes.lock();
            let read = tokio::task::spawn_blocking(move || jobs.result(&owner, id, None));
            // An inline snapshot holds the output strategy until the read returns.
            let until = Instant::now() + WAIT;
            while Arc::strong_count(strategy) <= before && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(Arc::strong_count(strategy) > before);
            notes.private = Some(BTreeMap::new());
            read
        };
        assert_eq!(read.await.unwrap(), Err(JobRefusal::NotYours(id)));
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
        let steer = crate::session::When::Interrupt;
        let reached = job
            .jobs
            .message(&scope, To::All(id), "redirect", steer, None)
            .unwrap();
        assert_eq!(reached.accepted, 1);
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
            .find(|span| span.name == "gateway.session")
            .map(|span| span.span_context.trace_id().to_string())
            .unwrap();
        assert_eq!(session, turn);
        provider.shutdown().unwrap();
    }
}
