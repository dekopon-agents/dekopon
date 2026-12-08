use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_agent::{BrokerLeg, current_trace_parent};
use dekopon_broker_protocol::{DeliveryIdentity, TraceParent, Trigger};
use dekopon_core::AgentId;
use dekopon_process::{
    CancelHandle, CancelSignal, ExitCode, JobId, JobOutcome, JobState, JobSummary, JobWait,
    Limits as ShellLimits, TreeContext,
};
use dekopon_shell::{Interpreter, JobControl, JobRefusal, JobSeed};
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc};

use crate::{
    config::ResolvedBroker,
    transport::{
        CancelRequest, InboundMessage, MAX_INBOUND_TEXT_BYTES, MessageId, OwnerStop, bound_inbound,
        floor_boundary,
    },
    wake::Anchor,
};

const WAIT_SLICE: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobOwner {
    transport: String,
    conversation: String,
    subject: String,
}

impl JobOwner {
    pub(crate) fn of(message: &InboundMessage) -> Self {
        Self {
            transport: message.transport.clone(),
            conversation: message.conversation.key(),
            subject: message.subject.name().canonical(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stop {
    Killed,
    Cancelled,
    Shutdown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RowState {
    Running,
    Finished {
        outcome: JobOutcome,
        exit: ExitCode,
        ended: Instant,
    },
}

struct Row {
    id: JobId,
    owner: JobOwner,
    text: Arc<str>,
    state: RowState,
    started: Instant,
    turn_received_at: Instant,
    invitation: Option<crate::follow::RunningInvitation>,
    ended_by_invitation: bool,
    cancel: Option<CancelHandle>,
    stop: Option<Stop>,
    waiters: usize,
    waited: bool,
}

impl Row {
    fn stop_running(&mut self, stop: Stop) -> bool {
        match self.state {
            RowState::Running => {
                self.stop.get_or_insert(stop);
                if let Some(handle) = &self.cancel {
                    handle.cancel();
                }
                true
            }
            RowState::Finished { .. } => false,
        }
    }

    fn summary(&self, now: Instant) -> JobSummary {
        JobSummary {
            id: self.id,
            state: match self.state {
                RowState::Running => JobState::Running {
                    elapsed: now.saturating_duration_since(self.started),
                },
                RowState::Finished {
                    outcome,
                    exit,
                    ended,
                } => JobState::Finished {
                    outcome,
                    exit,
                    after: ended.saturating_duration_since(self.started),
                },
            },
            text: Arc::clone(&self.text),
        }
    }
}

struct Table {
    rows: VecDeque<Row>,
    next: u64,
    sealed: bool,
}

impl Table {
    fn owned(&mut self, owner: &JobOwner, id: JobId) -> Result<&mut Row, JobRefusal> {
        self.rows
            .iter_mut()
            .find(|row| row.id == id && row.owner == *owner)
            .ok_or(JobRefusal::NotYours)
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "owner: Jobs; bound: every wait is wait_for a WAIT_SLICE, re-checking cancellation and the deadline"
)]
pub(crate) struct Jobs {
    table: Mutex<Table>,
    ended: parking_lot::Condvar,
    permits: Arc<Semaphore>,
    maximum: usize,
    pub(crate) thread_owner: Arc<crate::threads::Owner>,
    notices: mpsc::Sender<InboundMessage>,
    notice_receiver: Mutex<Option<mpsc::Receiver<InboundMessage>>>,
    durable: Option<Arc<crate::store::DurableStore>>,
}

impl Jobs {
    #[expect(
        clippy::disallowed_types,
        reason = "owner: Jobs; bound: every wait is wait_for a WAIT_SLICE, re-checking cancellation and the deadline"
    )]
    pub(crate) fn new(maximum: usize, thread_owner: Arc<crate::threads::Owner>) -> Self {
        let (notices, receiver) = mpsc::channel(maximum);
        Self {
            table: Mutex::new(Table {
                rows: VecDeque::with_capacity(maximum),
                next: 1,
                sealed: false,
            }),
            ended: parking_lot::Condvar::new(),
            permits: Arc::new(Semaphore::new(maximum)),
            maximum,
            thread_owner,
            notices,
            notice_receiver: Mutex::new(Some(receiver)),
            durable: None,
        }
    }

    pub(crate) fn with_durable(
        mut self,
        durable: Option<Arc<crate::store::DurableStore>>,
        after: Option<JobId>,
    ) -> Self {
        self.durable = durable;
        if let Some(after) = after {
            self.table.get_mut().next = after.get().saturating_add(1);
        }
        self
    }

    fn record(&self, anchor: &Anchor, change: impl FnOnce() -> crate::store::Change) {
        let durable = match anchor.durability() {
            crate::store::Durability::Durable => self.durable.as_ref(),
            crate::store::Durability::Memory => None,
        };
        if let Some(store) = durable
            && let Err(crate::store::StoreFailed) = store.commit(vec![(anchor.key(), change())])
        {
            tracing::warn!(
                event = "gateway_job_record_failed",
                "gateway.job.record.failed"
            );
        }
    }

    pub(crate) fn take_notices(&self) -> mpsc::Receiver<InboundMessage> {
        self.notice_receiver
            .lock()
            .take()
            .expect("one serve loop owns job notices")
    }

    #[cfg(test)]
    pub(crate) fn admit(
        self: &Arc<Self>,
        (owner, turn_received_at): (JobOwner, Instant),
        anchor: Anchor,
        starter: Option<TraceParent>,
        text: Arc<str>,
        threads: &dekopon_process::ShellThreads,
    ) -> Result<Admitted, JobRefusal> {
        self.admit_with_invitation(
            (owner, turn_received_at),
            anchor,
            starter,
            text,
            threads,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "admission binds one job and its originating invitation"
    )]
    pub(crate) fn admit_with_invitation(
        self: &Arc<Self>,
        (owner, turn_received_at): (JobOwner, Instant),
        anchor: Anchor,
        starter: Option<TraceParent>,
        text: Arc<str>,
        threads: &dekopon_process::ShellThreads,
        invitation: Option<&crate::follow::RunningInvitation>,
    ) -> Result<Admitted, JobRefusal> {
        let full = JobRefusal::Full {
            maximum: self.maximum,
        };
        let mut table = self.table.lock();
        if invitation.is_some_and(|invitation| invitation.signal.is_cancelled()) {
            return Err(JobRefusal::Limit(dekopon_process::LimitExceeded::Cancelled));
        }
        if table.sealed {
            return Err(JobRefusal::Off);
        }
        let permit = match Arc::clone(&self.permits).try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits | TryAcquireError::Closed) => return Err(full),
        };
        let evict = if table.rows.len() >= self.maximum {
            Some(
                table
                    .rows
                    .iter()
                    .position(|row| match row.state {
                        RowState::Running => false,
                        RowState::Finished { .. } => row.waiters == 0,
                    })
                    .ok_or(full)?,
            )
        } else {
            None
        };
        let thread = self
            .thread_owner
            .reserve(threads)
            .map_err(JobRefusal::Limit)?;
        if let Some(index) = evict {
            table.rows.remove(index);
        }
        let (handle, signal) = CancelSignal::pair();
        let id = JobId::new(table.next);
        table.next += 1;
        table.rows.push_back(Row {
            id,
            owner,
            text,
            state: RowState::Running,
            started: Instant::now(),
            turn_received_at,
            invitation: invitation.cloned(),
            ended_by_invitation: false,
            cancel: Some(handle),
            stop: None,
            waiters: 0,
            waited: false,
        });
        drop(table);
        Ok(Admitted {
            run: JobRun {
                jobs: Arc::clone(self),
                id,
                anchor,
                starter,
                permit: Some(permit),
                completed_trace: None,
                completed_span: None,
            },
            signal,
            thread,
        })
    }

    fn finish(&self, run: &JobRun, ended: Ended, permit: OwnedSemaphorePermit) {
        let id = run.id;
        let mut table = self.table.lock();
        let finished = table.rows.iter_mut().find(|row| row.id == id).map(|row| {
            if row.stop.is_none()
                && row
                    .invitation
                    .as_ref()
                    .is_some_and(|invitation| invitation.signal.is_cancelled())
            {
                row.stop = Some(Stop::Cancelled);
                row.ended_by_invitation = true;
            }
            let outcome = match (row.stop, ended.ending) {
                (Some(Stop::Killed), _) => JobOutcome::Killed,
                (Some(Stop::Cancelled | Stop::Shutdown), _) => JobOutcome::Cancelled,
                (None, Ending::Abandoned) => JobOutcome::Failed,
                (None, Ending::Ran { .. }) if ended.exit == ExitCode::SUCCESS => {
                    JobOutcome::Succeeded
                }
                (None, Ending::Ran { expired: true }) if ended.exit == ExitCode::TIMEOUT => {
                    JobOutcome::Deadline
                }
                (None, Ending::Ran { .. }) => JobOutcome::Failed,
            };
            let now = Instant::now();
            row.state = RowState::Finished {
                outcome,
                exit: ended.exit,
                ended: now,
            };
            row.cancel = None;
            row.waited |= row.waiters > 0;
            (
                row.stop == Some(Stop::Shutdown),
                outcome,
                row.waited,
                Arc::clone(&row.text),
                now.saturating_duration_since(row.started),
            )
        });
        drop(permit);
        drop(table);
        if !finished.as_ref().is_some_and(|(shutdown, ..)| *shutdown) {
            self.record(&run.anchor, || crate::store::Change::JobEnded(id));
        }
        self.ended.notify_all();
        if let Some((_, outcome, waited, text, after)) = finished {
            let record = || {
                tracing::info!(name: "job.finished", target: "job", {
                        job.id = %id,
                        job.outcome = outcome.as_str(),
                        job.exit_code = ended.exit.get(),
                        agent = %run.anchor.agent(),
                        conversation.id = %run.anchor.conversation().key(),
                        subject = %run.anchor.subject().canonical(),
                        duration_ms = after.as_millis() as u64,
                    }, "job.finished");
            };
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
                job.exit_code = ended.exit.get(),
                job.waited = waited,
                job.output.bytes = ended.output.len(),
                "gateway.job.finished"
            );
            let noticed = match outcome {
                JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Deadline => !waited,
                JobOutcome::Cancelled | JobOutcome::Killed => false,
            };
            if noticed {
                let body = format!(
                    "[gateway: job {id} finished, exit {}, after {}s]\n{text}\n{}",
                    ended.exit.get(),
                    after.as_secs(),
                    ended.output
                );
                let mut bounded = bound_inbound(&body);
                if bounded.len() > MAX_INBOUND_TEXT_BYTES {
                    bounded.truncate(floor_boundary(&bounded, MAX_INBOUND_TEXT_BYTES));
                }
                let message = run.anchor.job_inbound(id, bounded, run.completed_trace);
                if let Err(error) = self.notices.try_send(message)
                    && let Some(notice) = Notice::of(&error.into_inner())
                {
                    notice.record("dropped");
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn free_permits(&self) -> usize {
        self.permits.available_permits()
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

    pub(crate) fn wait(
        &self,
        owner: &JobOwner,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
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
        drop(table);
        let _waiters = Waiters {
            jobs: self,
            owner,
            ids: held,
        };
        let mut table = self.table.lock();
        loop {
            let mut pending = false;
            for (answer, &id) in answers.iter_mut().zip(ids) {
                if answer.is_some() {
                    continue;
                }
                match table.owned(owner, id) {
                    Ok(row) => match row.state {
                        RowState::Finished { exit, .. } => {
                            row.waited = true;
                            *answer = Some(Ok(JobWait::Exited(exit)));
                        }
                        RowState::Running => pending = true,
                    },
                    Err(refusal) => *answer = Some(Err(refusal)),
                }
            }
            if !pending {
                break;
            }
            if !parking_lot::MutexGuard::unlocked(&mut table, keep_waiting) {
                break;
            }
            self.ended.wait_for(&mut table, WAIT_SLICE);
        }
        drop(table);
        answers
            .into_iter()
            .map(|answer| answer.unwrap_or(Ok(JobWait::Interrupted)))
            .collect()
    }

    pub(crate) fn cancel_owner(&self, request: &CancelRequest) -> bool {
        self.cancel_owner_work(request, OwnerStop::All)
    }

    pub(crate) fn cancel_invitation(
        &self,
        key: &str,
        invitation: u64,
        stopper: &dekopon_core::Subject,
    ) {
        let mut table = self.table.lock();
        for row in &mut table.rows {
            if row
                .invitation
                .as_ref()
                .is_some_and(|current| current.key == key && current.id == invitation)
                && (row.stop_running(Stop::Cancelled)
                    || std::mem::take(&mut row.ended_by_invitation))
            {
                tracing::info!(audit.event = "gateway.follow", operation = "job-stopped", stopper = %stopper, turn.owner = %row.owner.subject, invitation, job.id = %row.id, "gateway.follow");
            }
        }
    }

    pub(crate) fn cancel_owner_work(&self, request: &CancelRequest, scope: OwnerStop) -> bool {
        let mut table = self.table.lock();
        let mut stopped = false;
        for row in &mut table.rows {
            if scope.includes(row.turn_received_at, row.invitation.is_some())
                && row.owner.transport == request.transport
                && row.owner.conversation == request.conversation_id
                && row.owner.subject == request.subject
            {
                stopped |= row.stop_running(Stop::Cancelled);
            }
        }
        stopped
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
        let row = table.owned(owner, id)?;
        match row.state {
            RowState::Finished { .. } => Err(JobRefusal::Finished),
            RowState::Running => {
                row.stop.get_or_insert(Stop::Killed);
                if let Some(handle) = &row.cancel {
                    handle.cancel();
                }
                Ok(())
            }
        }
    }
}

pub(crate) struct Admitted {
    pub(crate) run: JobRun,
    pub(crate) signal: CancelSignal,
    pub(crate) thread: crate::threads::Ticket,
}

pub(crate) struct Notice {
    id: JobId,
    agent: AgentId,
    owner: JobOwner,
}

impl Notice {
    pub(crate) fn of(message: &InboundMessage) -> Option<Self> {
        match &message.message_id {
            MessageId::Job { id, agent } => Some(Self {
                id: *id,
                agent: agent.clone(),
                owner: JobOwner::of(message),
            }),
            MessageId::Github(_)
            | MessageId::Native(_)
            | MessageId::Follow(..)
            | MessageId::Wake { .. } => None,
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
    jobs: &'a Jobs,
    owner: &'a JobOwner,
    ids: Vec<JobId>,
}

impl Drop for Waiters<'_> {
    fn drop(&mut self) {
        let mut table = self.jobs.table.lock();
        for &id in &self.ids {
            if let Ok(row) = table.owned(self.owner, id) {
                row.waiters -= 1;
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Ran { expired: bool },
    Abandoned,
}

#[derive(Debug)]
struct Ended {
    exit: ExitCode,
    output: String,
    ending: Ending,
}

pub(crate) struct JobRun {
    jobs: Arc<Jobs>,
    id: JobId,
    anchor: Anchor,
    starter: Option<TraceParent>,
    permit: Option<OwnedSemaphorePermit>,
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
                Ended {
                    exit: ExitCode::FAILURE,
                    output: "[gateway: the job stopped before it could finish]".to_owned(),
                    ending: Ending::Abandoned,
                },
                permit,
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Origin {
    Turn,
    Tree(Trigger),
}

#[derive(Clone)]
pub(crate) struct JobContext {
    turn_received_at: Instant,
    jobs: Arc<Jobs>,
    owner: JobOwner,
    anchor: Anchor,
    broker: ResolvedBroker,
    runtime: tokio::runtime::Handle,
    limits: ShellLimits,
    origin: Origin,
    participant: Option<String>,
    participant_delivery: Option<DeliveryIdentity>,
    thread_asset_import: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
    invitation: Option<crate::follow::RunningInvitation>,
}

impl JobContext {
    pub(crate) fn for_turn(
        jobs: Arc<Jobs>,
        message: &InboundMessage,
        anchor: Anchor,
        broker: ResolvedBroker,
        limits: ShellLimits,
    ) -> Self {
        let participant_delivery = match &message.message_id {
            MessageId::Native(id) | MessageId::Follow(id, _) => {
                crate::session::delivery_identity(message, id, &anchor.claim(Trigger::Job))
            }
            MessageId::Job { .. } | MessageId::Wake { .. } | MessageId::Github(_) => None,
        };
        Self {
            jobs,
            owner: JobOwner::of(message),
            turn_received_at: message.received_at.into_std(),
            anchor,
            broker,
            runtime: tokio::runtime::Handle::current(),
            limits,
            origin: Origin::Turn,
            participant: None,
            participant_delivery,
            thread_asset_import: None,
            invitation: None,
        }
    }

    pub(crate) fn with_thread_asset_import(
        mut self,
        import: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
    ) -> Self {
        self.thread_asset_import = import;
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

    #[cfg(test)]
    pub(crate) fn for_probe(self) -> Self {
        Self {
            origin: Origin::Tree(Trigger::Probe),
            ..self
        }
    }

    pub(crate) fn from_probe(
        jobs: Arc<Jobs>,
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
        };
        Self {
            jobs,
            owner,
            turn_received_at,
            anchor,
            broker,
            runtime,
            limits,
            origin: Origin::Tree(Trigger::Probe),
            participant: None,
            participant_delivery: None,
            thread_asset_import: None,
            invitation: None,
        }
    }

    const fn trigger(&self) -> Trigger {
        match self.origin {
            Origin::Turn => Trigger::Job,
            Origin::Tree(trigger) => trigger,
        }
    }

    fn connect(&self, signal: CancelSignal) -> Option<BrokerLeg> {
        let client = self
            .broker
            .leg_client()
            .inspect_err(|error| {
                tracing::warn!(
                    event = "gateway_job_leg_unavailable",
                    error = %error,
                    "gateway.job.leg.unavailable"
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
                tracing::warn!(
                    event = "gateway_job_leg_unavailable",
                    error = %error,
                    "gateway.job.leg.unavailable"
                );
            })
            .ok()?;
        let leg = match &self.invitation {
            Some(invitation) => leg.with_send_gate(invitation.gate.clone()),
            None => leg,
        };
        let nested = Self {
            origin: Origin::Tree(self.trigger()),
            ..self.clone()
        };
        Some(
            leg.with_cancel_signal(signal)
                .with_thread_asset_import(self.thread_asset_import.clone())
                .with_job_control(Arc::new(nested)),
        )
    }

    fn tree(&self, seed: &JobSeed) -> TreeContext {
        match self.origin {
            Origin::Turn => TreeContext::new(
                self.limits,
                seed.tree().calls().clone(),
                seed.tree().shell_threads().clone(),
            ),
            Origin::Tree(_) => seed.tree().clone(),
        }
    }

    fn run(&self, seed: JobSeed, tree: &TreeContext, signal: CancelSignal) -> Ended {
        let mut signals = vec![signal.clone()];
        signals.extend(
            self.invitation
                .iter()
                .map(|invitation| invitation.signal.clone()),
        );
        let tree = tree.clone().with_cancel(signals).with_script_timer(None);
        if tree.is_cancelled() {
            return Ended {
                exit: ExitCode::FAILURE,
                output: String::new(),
                ending: Ending::Ran { expired: false },
            };
        }
        let Some(leg) = self.connect(signal) else {
            return Ended {
                exit: ExitCode::FAILURE,
                output: "[gateway: the broker could not be reached to run the job]".to_owned(),
                ending: Ending::Ran { expired: false },
            };
        };
        let outcome =
            Interpreter::new(self.limits, tree.shell_threads().clone()).run_seed(seed, &leg, &tree);
        Ended {
            exit: outcome.exit_code,
            output: outcome.output,
            ending: Ending::Ran {
                expired: tree.expired(),
            },
        }
    }
}

struct Started {
    context: JobContext,
    run: JobRun,
    seed: JobSeed,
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
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            span.in_scope(|| context.run(seed, &tree, signal))
        }));
        match result {
            Ok(ended) => run.finish_with_trace(ended, parent, span),
            Err(panic) => {
                run.finish_with_trace(
                    Ended {
                        exit: ExitCode::FAILURE,
                        output: "[gateway: the job stopped before it could finish]".to_owned(),
                        ending: Ending::Abandoned,
                    },
                    parent,
                    span,
                );
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl JobControl for JobContext {
    fn requires_authorization(&self) -> bool {
        true
    }

    fn start_capability(&self) -> &'static str {
        if self.trigger() == Trigger::Probe {
            "gateway-actions.start-read-only-probe-job"
        } else {
            dekopon_shell::START_JOB_CAPABILITY
        }
    }

    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let Admitted {
            run,
            signal,
            thread,
        } = self.jobs.admit_with_invitation(
            (self.owner.clone(), self.turn_received_at),
            self.anchor.clone(),
            current_trace_parent(),
            Arc::clone(seed.text()),
            seed.tree().shell_threads(),
            self.invitation.as_ref(),
        )?;
        let id = run.id;
        let tree = self.tree(&seed);
        let text = seed.text();
        self.jobs.record(&self.anchor, || {
            crate::store::Change::JobStarted(crate::store::JobRow {
                id,
                anchor: self.anchor.row(),
                script_head: dekopon_core::bounded_display(text).text().to_owned(),
                deadline_ms: crate::store::millis(std::time::SystemTime::now() + tree.remaining()),
            })
        });
        tracing::info!(name: "job.started", target: "job", {
            job.id = %id,
            job.deadline_ms = tree.remaining().as_millis() as u64,
            job.script.head = %dekopon_core::bounded_display(text).text(),
            job.script.bytes = text.len(),
            agent = %self.anchor.agent(),
            conversation.id = %self.anchor.conversation().key(),
            subject = %self.anchor.subject().canonical(),
        }, "job.started");
        let started = Started {
            context: self.clone(),
            run,
            seed,
            tree,
            signal,
        };
        let _runtime = self.runtime.enter();
        let subscriber = tracing::dispatcher::get_default(Clone::clone);
        match thread.spawn(crate::threads::Work::Job, move || {
            tracing::dispatcher::with_default(&subscriber, || started.run());
        }) {
            Ok(result) => drop(result),
            Err(error) => tracing::error!(
                event = "gateway_job_thread_failed",
                job.id = %id,
                error.kind = ?error.kind(),
                "gateway.job.thread.failed"
            ),
        }
        Ok(id)
    }

    fn list(&self) -> Vec<JobSummary> {
        self.jobs.list(&self.owner)
    }

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        self.jobs.wait(&self.owner, ids, keep_waiting)
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.jobs.kill(&self.owner, id)
    }
}
