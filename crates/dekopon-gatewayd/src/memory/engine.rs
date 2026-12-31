mod assets;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    num::{NonZeroU8, NonZeroU32, NonZeroUsize},
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Instant, SystemTime},
};

use dekopon_concurrency::{OffloadError, OffloadTrace, offload};
use dekopon_core::{AgentId, AssetNumber, TaskOutcome};
use dekopon_model::{
    error::{InferenceError, TransportFailure},
    inference::GenerateRequest,
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelKey, ModelMessage},
    replay::ReplayMessage,
    text::Text,
};
use dekopon_model_token_governor::{Call, Estimate, Metering, Outcome, Sizes, Tokens, Via};
use tokio::{
    sync::{Notify, watch},
    task::{AbortHandle, Id, JoinSet},
};
use tracing::Instrument as _;

use super::{
    journal::{
        Journal, JournalError,
        records::{Field, Head, Snapshot},
    },
    record::{RecordId, Slot, SlotLine, Subject, SummaryError, SummaryFailure, TurnId},
};
use crate::{
    asset::{AssetAccess, AssetStore, SummaryInput},
    gateway::CurrentGeneration,
    session::ModelCache,
};

#[derive(Clone)]
pub(crate) struct SlotTask {
    pub stem: String,
    pub record: RecordId,
    pub turn: TurnId,
    pub part: NonZeroU8,
    pub subject: Subject,
    pub access: Option<AssetAccess>,
}

impl std::fmt::Debug for SlotTask {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("SlotTask")
            .field("stem", &self.stem)
            .field("record", &self.record)
            .field("turn", &self.turn)
            .field("part", &self.part)
            .field("subject", &self.subject)
            .finish_non_exhaustive()
    }
}

struct Queued {
    task: SlotTask,
    since: Instant,
}

pub(crate) struct Replacement {
    pub stem: String,
    pub invalidated: HashSet<RecordId>,
    pub tasks: Vec<SlotTask>,
}

struct Queue {
    waiting: dekopon_concurrency::Mutex<Waiting>,
    ready: Notify,
    capacity: usize,
}

#[derive(Default)]
struct Waiting {
    entries: VecDeque<Queued>,
    closed: bool,
}

enum Push {
    Accepted,
    Full(Box<Queued>),
    Closed,
}

impl Queue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            waiting: dekopon_concurrency::Mutex::new("memory.summaries", Default::default()),
            ready: Notify::new(),
            capacity,
        })
    }
}

struct Receiver(Arc<Queue>);

impl Receiver {
    async fn recv(&self) -> Queued {
        loop {
            let ready = self.0.ready.notified();
            if let Some(queued) = self.0.waiting.lock().entries.pop_front() {
                return queued;
            }
            ready.await;
        }
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        let mut waiting = self.0.waiting.lock();
        waiting.closed = true;
        waiting.entries.clear();
    }
}

pub(crate) struct Resources {
    pub journal: Arc<Journal>,
    pub assets: Arc<AssetStore>,
    pub current: CurrentGeneration,
    pub models: Arc<ModelCache>,
    pub counts: Arc<Counts>,
    pub thread_owner: Arc<crate::threads::Owner>,
    pub shell_threads: dekopon_process::ShellThreads,
}

#[derive(Default)]
pub(crate) struct Counts {
    pub enqueued: AtomicU64,
    pub overflowed: AtomicU64,
    pub evicted: AtomicU64,
    pub asset_enqueued: AtomicU64,
    pub asset_deferred: AtomicU64,
    #[cfg(test)]
    pub(crate) joined: tokio::sync::Notify,
    #[cfg(test)]
    panic_before_walk: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
pub(crate) struct Sender {
    queue: Arc<Queue>,
    cancel: watch::Sender<bool>,
    journal: Arc<Journal>,
    pub counts: Arc<Counts>,
    assets: Arc<AssetStore>,
    in_flight: AssetReservations,
    asset_limit: usize,
}

#[derive(Clone, Copy)]
enum Next {
    Continue(NonZeroU8),
    Stop,
}

struct RunningTask {
    task: SlotTask,
    span: tracing::Span,
    stage: Stage,
}

enum Stage {
    Summary,
    PanicWrite { _abort: AbortOnDrop },
}

struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type AssetReservations = Arc<dekopon_concurrency::Mutex<HashSet<(String, RecordId, AssetNumber)>>>;
struct CancelOnDrop(watch::Sender<bool>, AssetReservations);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.send_replace(true);
        self.1.lock().clear();
    }
}

pub(crate) struct Dispatcher {
    receiver: Receiver,
    sender: Sender,
    concurrency: NonZeroUsize,
}

pub(crate) fn channel(
    journal: Arc<Journal>,
    assets: Arc<AssetStore>,
    counts: Arc<Counts>,
    queue: NonZeroUsize,
    concurrency: NonZeroUsize,
) -> (Sender, Dispatcher) {
    let shared = Queue::new(queue.get());
    let receiver = Receiver(Arc::clone(&shared));
    let sender = Sender {
        queue: shared,
        cancel: watch::channel(false).0,
        journal,
        counts,
        assets,
        in_flight: Arc::new(dekopon_concurrency::Mutex::new(
            "memory.reservations",
            Default::default(),
        )),
        asset_limit: queue.get() / crate::config::memory::ATTACHMENT_QUEUE_DIVISOR,
    };
    let dispatcher = Dispatcher {
        receiver,
        sender: sender.clone(),
        concurrency,
    };
    (sender, dispatcher)
}

impl Dispatcher {
    pub(crate) fn start(
        self,
        current: CurrentGeneration,
        models: Arc<ModelCache>,
        thread_owner: Arc<crate::threads::Owner>,
        shell_threads: dekopon_process::ShellThreads,
        owned_tasks: &mut JoinSet<()>,
    ) {
        let resources = Resources {
            journal: Arc::clone(&self.sender.journal),
            assets: Arc::clone(&self.sender.assets),
            current,
            models,
            thread_owner,
            shell_threads,
            counts: Arc::clone(&self.sender.counts),
        };
        owned_tasks.spawn(dispatch(
            Arc::new(resources),
            self.receiver,
            self.sender,
            self.concurrency,
        ));
    }
}

#[cfg(test)]
pub(crate) fn spawn(
    resources: Resources,
    queue: NonZeroUsize,
    concurrency: NonZeroUsize,
    owned_tasks: &mut JoinSet<()>,
) -> Sender {
    let (sender, dispatcher) = channel(
        Arc::clone(&resources.journal),
        Arc::clone(&resources.assets),
        Arc::clone(&resources.counts),
        queue,
        concurrency,
    );
    dispatcher.start(
        resources.current,
        resources.models,
        resources.thread_owner,
        resources.shell_threads,
        owned_tasks,
    );
    sender
}

impl Sender {
    pub(crate) fn stop(&self) {
        self.cancel.send_replace(true);
    }

    pub(crate) async fn enqueue(&self, task: SlotTask) {
        match task.subject {
            Subject::Asset(_) => return,
            Subject::Record => {}
        }
        let sender = self.clone();
        let trace = OffloadTrace::capture(None);
        let _offloaded = offload(move || {
            trace.in_scope(|| {
                let mut overflowed = Vec::new();
                sender.admit(task, &mut overflowed);
                sender.overflow_all(overflowed);
            })
        })
        .await
        .inspect_err(|_failed| overflow_unpersisted());
    }

    // Validated and pushed under the journal lock, so a rewrite either sees the entry in the queue
    // or has already moved the record and queued its replacement.
    pub(crate) fn admit(&self, task: SlotTask, overflowed: &mut Vec<SlotTask>) {
        let (stem, record, turn) = (task.stem.clone(), task.record, task.turn);
        let queued = Queued {
            task,
            since: Instant::now(),
        };
        match self
            .journal
            .while_current(&stem, record, turn, || self.push(queued))
        {
            Some(Push::Full(queued)) => overflowed.push(queued.task),
            Some(Push::Accepted | Push::Closed) | None => {}
        }
    }

    fn push(&self, queued: Queued) -> Push {
        let mut waiting = self.queue.waiting.lock();
        if waiting.closed {
            return Push::Closed;
        }
        if waiting.entries.len() >= self.queue.capacity {
            return Push::Full(Box::new(queued));
        }
        waiting.entries.push_back(queued);
        drop(waiting);
        self.queue.ready.notify_one();
        self.counts.enqueued.fetch_add(1, Ordering::Relaxed);
        Push::Accepted
    }

    // Obsolete entries leave before the replacements are admitted, so they never take the
    // capacity the replacements need.
    pub(crate) fn replace(&self, replacement: Replacement, overflowed: &mut Vec<SlotTask>) {
        let Replacement {
            stem,
            invalidated,
            tasks,
        } = replacement;
        let mut removed = Vec::new();
        let mut admitted = 0;
        {
            let mut waiting = self.queue.waiting.lock();
            if waiting.closed {
                return;
            }
            let obsolete =
                |task: &SlotTask| task.stem == stem && invalidated.contains(&task.record);
            waiting.entries.retain(|queued| {
                if obsolete(&queued.task) {
                    removed.push(queued.task.clone());
                    return false;
                }
                true
            });
            overflowed.retain(|task| !obsolete(task));
            for task in tasks {
                if waiting.entries.len() < self.queue.capacity {
                    waiting.entries.push_back(Queued {
                        task,
                        since: Instant::now(),
                    });
                    admitted += 1;
                } else {
                    overflowed.push(task);
                }
            }
        }
        removed.iter().for_each(|task| self.release(task));
        if admitted > 0 {
            self.queue.ready.notify_one();
            self.counts.enqueued.fetch_add(admitted, Ordering::Relaxed);
        }
    }

    // Blocking journal writes, run after the journal lock that produced `tasks` is released.
    pub(crate) fn overflow_all(&self, tasks: Vec<SlotTask>) {
        for task in tasks {
            summarize_span(&task, &Instant::now()).in_scope(|| self.overflow(&task));
        }
    }

    fn overflow(&self, task: &SlotTask) {
        match mark_later(
            &self.journal,
            task,
            task.turn,
            SummaryFailure::Overflow,
            "summary queue is full",
        ) {
            Ok(count) => {
                self.counts.overflowed.fetch_add(count, Ordering::Relaxed);
            }
            Err(_error) => overflow_unpersisted(),
        }
    }

    #[cfg(test)]
    pub(crate) fn waiting(&self) -> Vec<SlotTask> {
        self.queue
            .waiting
            .lock()
            .entries
            .iter()
            .map(|queued| queued.task.clone())
            .collect()
    }
}

fn overflow_unpersisted() {
    dekopon_core::warn_event!(
        event: "gateway_memory_summary_write_failed",
        class: "waiting-list-full"
    );
}

async fn dispatch(
    resources: Arc<Resources>,
    receiver: Receiver,
    sender: Sender,
    concurrency: NonZeroUsize,
) {
    let cancel = CancelOnDrop(sender.cancel.clone(), Arc::clone(&sender.in_flight));
    let mut stopped = cancel.0.subscribe();
    let mut running = JoinSet::<Result<Next, OffloadError>>::new();
    let mut tasks: HashMap<Id, RunningTask> = HashMap::new();
    loop {
        if *stopped.borrow() {
            break;
        }
        tokio::select! {
            _ = stopped.changed() => break,
            result = running.join_next_with_id(), if !running.is_empty() => {
                let (id, result) = match result {
                    Some(Ok((id, result))) => (id, result.map_err(TaskOutcome::from)),
                    Some(Err(error)) => (error.id(), Err(TaskOutcome::from_join_error(error))),
                    None => continue,
                };
                let Some(mut task) = tasks.remove(&id) else { continue; };
                match result {
                    Ok(next) => {
                        sender.release(&task.task);
                        match (task.stage, task.task.subject, next) {
                            (Stage::Summary, Subject::Record, Next::Continue(part)) => sender.enqueue(SlotTask { part, ..task.task }).await,
                            (Stage::Summary, Subject::Record, Next::Stop)
                            | (Stage::Summary, Subject::Asset(_), Next::Continue(_) | Next::Stop)
                            | (Stage::PanicWrite { .. }, Subject::Record | Subject::Asset(_), Next::Continue(_) | Next::Stop) => {}
                        }
                    }
                    Err(failure) => {
                        match (matches!(failure, TaskOutcome::Panicked), &task.stage) {
                            (true, Stage::Summary) => {
                                let journal = Arc::clone(&resources.journal);
                                let turn = task.task.turn;
                                let write = task.task.clone();
                                let trace = OffloadTrace::capture(Some(task.span.clone()));
                                let cancelled = stopped.clone();
                                let job = offload(move || {
                                    trace.in_scope(|| {
                                        if !*cancelled.borrow()
                                            && let Err(error) = mark_later(&journal, &write, turn, SummaryFailure::Panicked, "summary task panicked")
                                        {
                                            dekopon_core::warn_event!(
                                                event: "gateway_memory_summary_write_failed",
                                                class: error.label(),
                                                error: &error,
                                                memory.record.id = write.record.0.get(),
                                                memory.summary.part = write.part.get()
                                            );
                                        }
                                        Next::Stop
                                    })
                                });
                                // Aborting the async joiner alone can leave the blocking write queued.
                                task.stage = Stage::PanicWrite { _abort: AbortOnDrop(job.abort_handle()) };
                                let handle = running.spawn(job);
                                tasks.insert(handle.id(), task);
                            }
                            (false, Stage::Summary) | (_, Stage::PanicWrite { .. }) => sender.release(&task.task),
                        }
                    }
                }
            }
            queued = receiver.recv(), if running.len() < concurrency.get() => {
                let task = queued.task.clone();
                let span = summarize_span(&task, &queued.since);
                let summary = run(Arc::clone(&resources), queued, cancel.0.subscribe(), span.clone());
                let handle = running.spawn(async move { Ok(summary.await) });
                tasks.insert(handle.id(), RunningTask { task, span, stage: Stage::Summary });
            }
        }
    }
    cancel.0.send_replace(true);
    sender.in_flight.lock().clear();
}

fn summarize_span(task: &SlotTask, since: &Instant) -> tracing::Span {
    tracing::info_span!(
        "memory.summarize",
        memory.record.id = task.record.0.get(),
        memory.summary.part = task.part.get(),
        memory.summary.subject = task.subject.label(),
        asset.number = match task.subject {
            Subject::Record => None,
            Subject::Asset(number) => Some(u64::from(number)),
        },
        asset.kind = tracing::field::Empty,
        asset.input.bytes = tracing::field::Empty,
        asset.read = tracing::field::Empty,
        memory.summary.queue_wait_ms = since.elapsed().as_millis() as u64,
        gen_ai.request.model = tracing::field::Empty,
        gen_ai.response.model = tracing::field::Empty,
        gen_ai.usage.input_tokens = tracing::field::Empty,
        gen_ai.usage.cache_read.input_tokens = tracing::field::Empty,
    )
}

async fn run(
    resources: Arc<Resources>,
    queued: Queued,
    cancel: watch::Receiver<bool>,
    span: tracing::Span,
) -> Next {
    let runtime = tokio::runtime::Handle::current();
    let task = queued.task;
    let blocking_span = span.clone();
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let thread_owner = Arc::clone(&resources.thread_owner);
    let threads = resources.shell_threads.clone();
    let record = task.record;
    let part = task.part;
    match thread_owner
        .run(&threads, crate::threads::Work::Memory, move || {
            tracing::dispatcher::with_default(&subscriber, || {
                blocking_span.in_scope(|| summarize(&resources, &task, runtime, cancel))
            })
        })
        .instrument(span.clone())
        .await
    {
        Ok(next) => next,
        Err(crate::threads::Failure::Task(dekopon_core::TaskOutcome::Panicked)) => {
            std::panic::resume_unwind(Box::new("memory summary task panicked"))
        }
        Err(crate::threads::Failure::Task(dekopon_core::TaskOutcome::Cancelled)) => Next::Stop,
        Err(failure) => {
            span.in_scope(|| {
                dekopon_core::warn_event!(
                    event: "gateway_memory_summary_refused",
                    class: failure.category(),
                    error: &failure,
                    memory.record.id = record.0.get(),
                    memory.summary.part = part.get(),
                    limit.maximum = thread_owner.maximum
                )
            });
            Next::Stop
        }
    }
}

fn unconfigured(journal: &Journal, task: &SlotTask, reason: &str) -> Next {
    if let Err(error) = mark_later(
        journal,
        task,
        task.turn,
        SummaryFailure::Unconfigured,
        reason,
    ) {
        dekopon_core::warn_event!(
            event: "gateway_memory_summary_write_failed",
            class: error.label(),
            error: &error,
            memory.record.id = task.record.0.get(),
            memory.summary.part = task.part.get()
        );
    }
    Next::Stop
}

fn summarize(
    resources: &Resources,
    task: &SlotTask,
    runtime: tokio::runtime::Handle,
    cancel: watch::Receiver<bool>,
) -> Next {
    #[cfg(test)]
    assert!(
        !resources
            .counts
            .panic_before_walk
            .swap(false, Ordering::Relaxed),
        "forced stale task panic before walk"
    );
    let journal = &resources.journal;
    let snapshot = match load(resources, task) {
        Ok(snapshot) => snapshot,
        Err(next) => return next,
    };
    let Some(head) = snapshot
        .records
        .iter()
        .find(|head| head.header.id == task.record && head.header.turn == task.turn)
    else {
        return evicted(resources, task);
    };
    let expected = task.turn;
    let part = usize::from(task.part.get() - 1);
    let Some(plan) = &head.header.plan else {
        return Next::Stop;
    };
    let Some(slots) = head.slots(task.subject) else {
        return Next::Stop;
    };
    match slots.get(part) {
        Some(Slot::Queued) => {}
        Some(Slot::Running) | None => return Next::Stop,
        Some(Slot::Generated(_) | Slot::Error(_)) => {
            return match task.subject {
                Subject::Record => next_pending(&slots, part + 1),
                Subject::Asset(_) => Next::Stop,
            };
        }
    }
    tracing::Span::current().record("gen_ai.request.model", plan.model.as_str());
    let Some(limit) = plan.parts.get(part) else {
        return Next::Stop;
    };
    let next = next_pending(&slots, part + 1);
    let asset_input = match assets::load_input(resources, task, head) {
        Ok(input) => input,
        Err(_refusal) => return Next::Stop,
    };
    match write_slot(journal, task, &Slot::Queued, Slot::Running, expected) {
        Ok(true) => {}
        Ok(false) => return evicted(resources, task),
        Err(error) => {
            return fail(
                resources,
                task,
                expected,
                &Slot::Queued,
                error_slot(io_failure(error), "could not persist summary start"),
                next,
            );
        }
    }
    let current = resources.current.load();
    let Some(model) = current
        .routes
        .summary_models(plan.claim.as_ref())
        .get(&plan.model)
    else {
        let reason = if current.routes.models.contains_key(&plan.model) {
            "summary model is not mounted for this chat"
        } else {
            "summary model is no longer configured"
        };
        return unconfigured(journal, task, reason);
    };
    match &asset_input {
        Some(SummaryInput::Image { .. }) if !model.accepts_images() => {
            return unconfigured(journal, task, "summary model no longer accepts images");
        }
        Some(SummaryInput::Binary { .. }) if !model.accepts_binary_documents() => {
            return unconfigured(journal, task, "summary model cannot be shown documents");
        }
        Some(SummaryInput::Image { .. } | SummaryInput::Binary { .. } | SummaryInput::Text(_))
        | None => {}
    }
    let client = match resources
        .models
        .client_bound(model, runtime, cancel, plan.claim.as_ref())
    {
        Ok(client) => client,
        Err(error) => {
            return fail(
                resources,
                task,
                expected,
                &Slot::Running,
                error_slot(SummaryFailure::ModelFailed, &error.to_string()),
                next,
            );
        }
    };
    let Ok(agent) = task
        .stem
        .split('/')
        .next()
        .unwrap_or_default()
        .parse::<AgentId>()
    else {
        return Next::Stop;
    };
    let call = Call {
        agent,
        model: plan.model.clone(),
        backend: model.backend(),
        via: Via::Summary,
        effort: model.effort(),
    };
    let completed = match asset_input {
        Some(input) => assets::complete(client.as_ref(), call, task, input, &slots[..part], plan),
        None => {
            let input = match input(&snapshot, head, plan.max_input_bytes.get() as usize) {
                Ok(input) => input,
                Err(error) => {
                    return fail(
                        resources,
                        task,
                        expected,
                        &Slot::Running,
                        error_slot(io_failure(error), "could not read summary input"),
                        next,
                    );
                }
            };
            complete_summary(
                client.as_ref(),
                call,
                input,
                &slots[..part],
                task.part,
                *limit,
            )
        }
    };
    finish(resources, task, completed, expected, next)
}

fn load(resources: &Resources, task: &SlotTask) -> Result<Snapshot, Next> {
    let journal = &resources.journal;
    let loaded = journal.record_lookup(&task.stem, task.record);
    match loaded {
        Ok(Some(snapshot)) => Ok(snapshot),
        Ok(None) => Err(evicted(resources, task)),
        Err(error) => {
            match task.subject {
                Subject::Record => {}
                Subject::Asset(_) => {
                    dekopon_core::warn_event!(
                        event: "gateway_memory_summary_refused",
                        class: error.label(),
                        error: &error
                    );
                    return Err(Next::Stop);
                }
            }
            Err(fail(
                resources,
                task,
                task.turn,
                &Slot::Queued,
                error_slot(io_failure(error), "could not read summary input"),
                task.part
                    .get()
                    .checked_add(1)
                    .and_then(NonZeroU8::new)
                    .map_or(Next::Stop, Next::Continue),
            ))
        }
    }
}

fn finish(
    resources: &Resources,
    task: &SlotTask,
    completed: Completed,
    expected: TurnId,
    next: Next,
) -> Next {
    let journal = &resources.journal;
    let slot = match completed {
        Completed::Slot(slot) => slot,
        Completed::Cancelled => return Next::Stop,
        Completed::Refused => {
            let _written = mark_later(
                journal,
                task,
                expected,
                SummaryFailure::Refused,
                "summary provider refused",
            );
            return Next::Stop;
        }
    };
    match write_slot(journal, task, &Slot::Running, slot, expected) {
        Ok(true) => next,
        Ok(false) => evicted(resources, task),
        Err(error) => fail(
            resources,
            task,
            expected,
            &Slot::Running,
            error_slot(io_failure(error), "could not persist summary result"),
            next,
        ),
    }
}

fn next_pending(slots: &[Slot], start: usize) -> Next {
    for (index, slot) in slots.iter().enumerate().skip(start) {
        match slot {
            Slot::Queued => {
                return u8::try_from(index + 1)
                    .ok()
                    .and_then(NonZeroU8::new)
                    .map_or(Next::Stop, Next::Continue);
            }
            Slot::Running => return Next::Stop,
            Slot::Generated(_) | Slot::Error(_) => {}
        }
    }
    Next::Stop
}

enum Completed {
    Slot(Slot),
    Refused,
    Cancelled,
}

fn complete_summary(
    client: &dyn ChatModel,
    call: Call,
    mut input: Vec<Text>,
    previous: &[Slot],
    part: NonZeroU8,
    limit: NonZeroU32,
) -> Completed {
    let instructions = format!(
        "Write only new additive summary information for part {}. Do not repeat earlier parts.",
        part
    );
    let previous = previous
        .iter()
        .filter_map(|slot| match slot {
            Slot::Generated(text) => Some(text.as_str()),
            Slot::Queued | Slot::Running | Slot::Error(_) => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    input.insert(0, Text::Owned("Source:\n".to_owned()));
    input.push(Text::Owned(format!("\nEarlier parts:\n{previous}")));
    let input_bytes = input.iter().map(text_bytes).sum::<usize>();
    let messages = [
        ModelMessage::system(instructions),
        ModelMessage::Journal {
            message: ReplayMessage::User(input),
        },
    ];
    complete_request(client, call, &messages, input_bytes, 0, limit)
}

fn complete_request(
    client: &dyn ChatModel,
    call: Call,
    messages: &[ModelMessage],
    input_bytes: usize,
    images: usize,
    limit: NonZeroU32,
) -> Completed {
    let estimate = Estimate::from_sizes(
        Sizes {
            bytes: input_bytes + messages[0].content().map_or(0, str::len),
            images,
        },
        None,
        Tokens::from_bytes(limit.get() as usize),
    );
    let options = CompletionOptions::default().with_effort(call.effort);
    let mut meter = Metering::unadmitted(call, estimate);
    let request = GenerateRequest {
        messages,
        tools: &[],
        options: &options,
    };
    let (result, usage) = client.complete_with_usage(request, &mut |event| {
        match event {
            dekopon_model::TurnEvent::TextDelta(text) => meter.observe_text(text.len()),
            dekopon_model::TurnEvent::Retrying { .. } | dekopon_model::TurnEvent::RetryAnswered => {
            }
        }
        ControlFlow::Continue(())
    });
    let (bytes, outcome, kind) = match &result {
        Ok(turn) => (
            turn.content.as_ref().map_or(0, String::len),
            Outcome::Succeeded,
            None,
        ),
        Err(error) => (
            0,
            if matches!(error, InferenceError::Cancelled) {
                Outcome::Cancelled
            } else {
                Outcome::Failed
            },
            Some(error.kind().as_str()),
        ),
    };
    meter.finish(usage, bytes, outcome, kind);
    let span = tracing::Span::current();
    if let Some(usage) = usage {
        let count = |tokens| i64::try_from(tokens).unwrap_or(i64::MAX);
        span.record("gen_ai.usage.input_tokens", usage.input_tokens.map(count));
        span.record(
            "gen_ai.usage.cache_read.input_tokens",
            usage.cached_input_tokens.map(count),
        );
    }
    if let Some(reported) = result
        .as_ref()
        .ok()
        .and_then(AssistantTurn::model_key)
        .and_then(ModelKey::reported)
    {
        span.record("gen_ai.response.model", reported);
    }
    let slot = match result {
        Ok(turn) => match turn
            .content
            .filter(|text| !text.trim().is_empty() && turn.tool_calls.is_empty())
        {
            Some(mut text) => {
                text.truncate(text.floor_char_boundary(limit.get() as usize));
                if text.trim().is_empty() {
                    error_slot(SummaryFailure::Empty, "summary returned no retained text")
                } else {
                    Slot::Generated(text)
                }
            }
            None => error_slot(SummaryFailure::Empty, "summary returned no text"),
        },
        Err(InferenceError::Transport(TransportFailure::Body(error))) => error_slot(
            SummaryFailure::Io { kind: error.kind() },
            "could not read summary input",
        ),
        Err(InferenceError::Cancelled) => return Completed::Cancelled,
        Err(InferenceError::DeadlineExceeded) => {
            error_slot(SummaryFailure::Timeout, "summary model deadline exceeded")
        }
        Err(InferenceError::Provider(error))
            if matches!(
                error.code.as_deref(),
                Some("refused" | "content_filter" | "safety")
            ) || error.status == Some(403) =>
        {
            return Completed::Refused;
        }
        Err(error) => error_slot(SummaryFailure::ModelFailed, &error.to_string()),
    };
    Completed::Slot(slot)
}

fn evicted(resources: &Resources, task: &SlotTask) -> Next {
    resources.counts.evicted.fetch_add(1, Ordering::Relaxed);
    dropped(task, Dropped::Evicted);
    Next::Stop
}

#[derive(Clone, Copy)]
enum Dropped {
    Overflow,
    Evicted,
}

fn dropped(task: &SlotTask, reason: Dropped) {
    tracing::info!(
        name: "gateway.memory.summary.dropped",
        { memory.record.id = task.record.0.get(),
        memory.summary.part = task.part.get(),
        memory.summary.subject = task.subject.label(),
        memory.summary.failure = match reason {
            Dropped::Overflow => "overflow",
            Dropped::Evicted => "evicted",
        } },
        "gateway.memory.summary.dropped"
    );
}

const TRANSITION_TEXT_BYTES: usize = 4096;

fn transition(task: &SlotTask, from: &Slot, to: &Slot) {
    let (failure, io_kind) = match to {
        Slot::Error(error) => (
            Some(error.kind.label()),
            match error.kind {
                SummaryFailure::Io { kind } => Some(kind),
                SummaryFailure::Timeout
                | SummaryFailure::Refused
                | SummaryFailure::ModelFailed
                | SummaryFailure::Empty
                | SummaryFailure::Overflow
                | SummaryFailure::Panicked
                | SummaryFailure::Unconfigured => None,
            },
        ),
        Slot::Queued | Slot::Running | Slot::Generated(_) => (None, None),
    };
    let text = match to {
        Slot::Generated(text) => Some(text.as_str()),
        Slot::Queued | Slot::Running | Slot::Error(_) => None,
    };
    tracing::info!(
        name: "gateway.memory.summary.transition",
        { memory.record.id = task.record.0.get(),
        memory.summary.part = task.part.get(),
        memory.summary.from = from.label(),
        memory.summary.to = to.label(),
        memory.summary.failure = failure,
        io.kind = io_kind.map(tracing::field::display),
        memory.summary.bytes = text.map(str::len),
        memory.summary.text =
            text.map(|text| &text[..text.floor_char_boundary(TRANSITION_TEXT_BYTES)]) },
        "gateway.memory.summary.transition"
    );
}

fn text_bytes(text: &Text) -> usize {
    match text {
        Text::Owned(text) => text.len(),
        Text::File { len, .. } => usize::try_from(*len).unwrap_or(usize::MAX),
        Text::Opaque(_) => 0,
    }
}

fn input(snapshot: &Snapshot, head: &Head, cap: usize) -> Result<Vec<Text>, JournalError> {
    let file_len = snapshot.file.metadata()?.len();
    let mut chosen = Vec::new();
    let mut left = cap;
    for text_first in [true, false] {
        for (index, span) in head.header.spans.iter().enumerate() {
            let (label, prose, arguments) = match span.field {
                Field::User { .. } => ("User: ", true, None),
                Field::Steer { .. } => ("User steering: ", true, None),
                Field::Assistant { .. } => ("Assistant: ", true, None),
                Field::Plain { .. } => ("Assistant reasoning: ", true, None),
                Field::Arguments { original_bytes, .. } => {
                    ("Tool arguments: ", false, Some(original_bytes))
                }
                Field::Result { .. } => ("Tool result: ", false, None),
                Field::Instruction { .. }
                | Field::Quote(_)
                | Field::Opaque { .. }
                | Field::CallId
                | Field::RejectedTool
                | Field::Step => continue,
            };
            // Generated prose cannot carry the gateway's attribution for an unregistered speaker.
            if prose != text_first || span.quote_bytes.is_some() {
                continue;
            }
            let overhead = label.len() + usize::from(!chosen.is_empty());
            if left <= overhead {
                continue;
            }
            let available = left - overhead;
            let offset = head
                .body_at
                .checked_add(span.rel_offset)
                .ok_or(JournalError::DAMAGED)?;
            if offset
                .checked_add(span.len)
                .is_none_or(|end| end > file_len)
            {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            let text = match arguments {
                Some(original_bytes) if span.len > available as u64 => {
                    Text::Owned(serde_json::json!({"cut": original_bytes}).to_string())
                }
                Some(_) | None => Text::File {
                    file: Arc::clone(&snapshot.file),
                    offset,
                    len: span.len,
                }
                .prefix(available as u64)?,
            };
            let bytes = text_bytes(&text);
            if bytes > 0 && bytes <= available {
                left -= overhead + bytes;
                chosen.push((index, label, text));
            }
        }
    }
    chosen.sort_by_key(|(index, ..)| *index);
    let mut input = Vec::new();
    for (_, label, text) in chosen {
        let separator = if input.is_empty() { "" } else { "\n" };
        input.push(Text::Owned(format!("{separator}{label}")));
        input.push(text);
    }
    Ok(input)
}

fn slot_line(task: &SlotTask, slot: Slot) -> SlotLine {
    SlotLine {
        at_ms: super::journal::millis(SystemTime::now()),
        record: task.record,
        part: task.part,
        slot,
        subject: task.subject,
    }
}

fn error_slot(kind: SummaryFailure, detail: &str) -> Slot {
    Slot::Error(SummaryError {
        kind,
        detail: detail[..detail.floor_char_boundary(detail.len().min(256))].to_owned(),
    })
}

fn write_slot(
    journal: &Journal,
    task: &SlotTask,
    from: &Slot,
    slot: Slot,
    turn: TurnId,
) -> Result<bool, JournalError> {
    let to = slot.clone();
    let line = slot_line(task, slot);
    let written = match task.subject {
        Subject::Asset(_) => journal.write_pending_slot_for(&task.stem, line, turn),
        Subject::Record => journal.write_slot_for(&task.stem, line, turn),
    }?;
    if written {
        transition(task, from, &to);
    }
    Ok(written)
}

fn fail(
    resources: &Resources,
    task: &SlotTask,
    turn: TurnId,
    from: &Slot,
    failed: Slot,
    next: Next,
) -> Next {
    match write_slot(&resources.journal, task, from, failed, turn) {
        Ok(false) => evicted(resources, task),
        Ok(true) => next,
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_memory_summary_write_failed",
                class: error.label(),
                error: &error,
                memory.record.id = task.record.0.get(),
                memory.summary.part = task.part.get()
            );
            next
        }
    }
}

fn io_failure(error: JournalError) -> SummaryFailure {
    match error {
        JournalError::Io { kind } => SummaryFailure::Io { kind },
        JournalError::Corrupt(_) => SummaryFailure::Io {
            kind: std::io::ErrorKind::InvalidData,
        },
    }
}

fn mark_later(
    journal: &Journal,
    task: &SlotTask,
    turn: TurnId,
    kind: SummaryFailure,
    detail: &str,
) -> Result<u64, JournalError> {
    let Some(snapshot) = journal.record_lookup(&task.stem, task.record)? else {
        return Ok(0);
    };
    let Some(head) = snapshot
        .records
        .iter()
        .find(|head| head.header.id == task.record && head.header.turn == turn)
    else {
        return Ok(0);
    };
    let Some(slots) = head.slots(task.subject) else {
        return Ok(0);
    };
    let mut count = 0;
    for part in usize::from(task.part.get() - 1)..slots.len() {
        if !slots[part].is_pending() {
            continue;
        }
        let part =
            NonZeroU8::new(u8::try_from(part + 1).map_err(|_invalid| JournalError::DAMAGED)?)
                .ok_or(JournalError::DAMAGED)?;
        let later = SlotTask {
            part,
            ..task.clone()
        };
        let to = error_slot(kind, detail);
        if journal.write_pending_slot_for(
            &task.stem,
            slot_line(&later, to.clone()),
            head.header.turn,
        )? {
            transition(&later, &slots[usize::from(part.get() - 1)], &to);
            match kind {
                SummaryFailure::Overflow => dropped(&later, Dropped::Overflow),
                SummaryFailure::Timeout
                | SummaryFailure::Refused
                | SummaryFailure::ModelFailed
                | SummaryFailure::Empty
                | SummaryFailure::Panicked
                | SummaryFailure::Io { .. }
                | SummaryFailure::Unconfigured => {}
            }
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(test)]
pub(crate) mod tests;
