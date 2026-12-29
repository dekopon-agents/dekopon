use std::{
    fmt,
    num::NonZeroU64,
    os::fd::OwnedFd,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use crate::{CancelSignal, LimitExceeded, Limits, ShellThreads, UsageMeter};
use dekopon_concurrency::{AsyncMutex, Backpressure, Mutex};
use serde::{Deserialize, Serialize};
use tokio::time::Sleep;

#[derive(Clone, Debug)]
pub struct CallBudget {
    used: Arc<AtomicU32>,
    finished: Arc<AtomicU32>,
    maximum: u32,
}

impl CallBudget {
    #[must_use]
    pub fn new(maximum: u32) -> Self {
        Self {
            used: Arc::new(AtomicU32::new(0)),
            finished: Arc::default(),
            maximum,
        }
    }

    #[must_use]
    pub fn resume(used: u32, maximum: u32) -> Self {
        Self {
            used: Arc::new(AtomicU32::new(used)),
            finished: Arc::default(),
            maximum,
        }
    }

    #[must_use]
    pub fn used(&self) -> u32 {
        self.used.load(Ordering::Relaxed)
    }

    pub fn record_finished(&self) {
        self.finished.fetch_add(1, Ordering::Release);
    }

    #[must_use]
    pub fn unfinished(&self) -> u32 {
        // Load completions first so a call finishing between loads cannot hide another call.
        let finished = self.finished.load(Ordering::Acquire);
        self.used().saturating_sub(finished)
    }

    #[must_use]
    pub const fn maximum(&self) -> u32 {
        self.maximum
    }

    #[must_use]
    pub fn left(&self) -> u32 {
        self.maximum.saturating_sub(self.used())
    }

    #[must_use]
    pub fn is_spent(&self) -> bool {
        self.used() >= self.maximum
    }

    pub fn refund(&self) {
        self.used.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn charge(&self) -> Result<(), LimitExceeded> {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(1).filter(|next| *next <= self.maximum)
            })
            .map(|_| ())
            .map_err(|_used| LimitExceeded::CapabilityCalls {
                maximum: self.maximum,
            })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum AssetChange {
    Attached(u64),
    Removed(u64),
}

#[derive(Clone, Debug)]
pub struct JobArtifacts(Arc<dekopon_concurrency::Mutex<Changes>>);

#[derive(Debug, Default)]
struct Changes {
    assets: Vec<AssetChange>,
    subagents: crate::SubagentNotes,
}

impl Default for JobArtifacts {
    fn default() -> Self {
        Self(Arc::new(dekopon_concurrency::Mutex::new(
            "job.artifacts",
            Changes::default(),
        )))
    }
}

impl JobArtifacts {
    pub fn record(&self, id: u64) {
        self.0.lock().assets.push(AssetChange::Attached(id));
    }

    pub fn remove(&self, id: u64) {
        self.0.lock().assets.push(AssetChange::Removed(id));
    }

    pub fn take_changes(&self) -> Vec<AssetChange> {
        std::mem::take(&mut self.0.lock().assets)
    }

    pub fn apply(&self, changes: Vec<AssetChange>, subagents: Vec<crate::SubagentSummary>) {
        let mut job = self.0.lock();
        job.assets.extend(changes);
        for summary in subagents {
            job.subagents.update(summary);
        }
    }

    pub fn record_subagent(&self, note: Arc<dekopon_concurrency::Mutex<crate::SubagentSummary>>) {
        self.0.lock().subagents.record(note);
    }

    pub fn collect_subagents(&self, summaries: &[crate::SubagentSummary]) {
        self.0.lock().subagents.collect(summaries);
    }

    pub fn subagents(&self) -> Vec<crate::SubagentSummary> {
        self.0.lock().subagents.snapshot()
    }

    pub fn take(&self) -> Vec<u64> {
        let mut attached = Vec::new();
        for change in self.take_changes() {
            match change {
                AssetChange::Attached(id) => attached.push(id),
                AssetChange::Removed(id) => attached.retain(|number| *number != id),
            }
        }
        attached
    }
}

pub type Lender = Box<dyn Fn(Shortfall<'_>) -> bool + Send + Sync>;

pub struct Shortfall<'a> {
    allowance: &'a Allowance,
    amount: u64,
}

impl Shortfall<'_> {
    // Another thread's loan can have covered this one while it waited to ask.
    pub fn now(&self) -> Option<NonZeroU64> {
        let free = self.allowance.maximum.saturating_sub(self.allowance.used());
        NonZeroU64::new(self.amount.saturating_sub(free))
    }

    pub fn give(&self, granted: u64) {
        self.allowance.give(granted);
    }
}

// Why a script must end, told to it by whoever runs it. The first reason stands.
#[derive(Clone, Debug, Default)]
pub struct StopNotice(Arc<OnceLock<LimitExceeded>>);

impl StopNotice {
    pub fn give(&self, reason: LimitExceeded) {
        self.0.get_or_init(|| reason);
    }

    fn given(&self) -> Option<LimitExceeded> {
        self.0.get().copied()
    }
}

#[derive(Clone, Debug)]
enum ScriptEnd {
    Timer(Arc<Pin<Box<Sleep>>>),
    Notice(StopNotice),
}

struct Allowance {
    used: AtomicU64,
    maximum: u64,
    lender: Option<Lender>,
}

impl fmt::Debug for Allowance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Allowance")
            .field("used", &self.used)
            .field("maximum", &self.maximum)
            .field("borrowed", &self.lender.is_some())
            .finish()
    }
}

impl Allowance {
    fn own(maximum: u64) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicU64::new(0),
            maximum,
            lender: None,
        })
    }

    // Everything counts as used until the lender grants some of it.
    fn borrowed(maximum: u64, lender: Lender) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicU64::new(maximum),
            maximum,
            lender: Some(lender),
        })
    }

    fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    fn take(&self, amount: u64) -> bool {
        loop {
            let taken = self
                .used
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(amount)
                        .filter(|next| *next <= self.maximum)
                });
            if taken.is_ok() {
                return true;
            }
            let shortfall = Shortfall {
                allowance: self,
                amount,
            };
            if !self.lender.as_ref().is_some_and(|lend| lend(shortfall)) {
                return false;
            }
        }
    }

    fn give(&self, amount: u64) {
        self.used.fetch_sub(amount, Ordering::Relaxed);
    }

    fn lend(&self, short: u64, batch: u64) -> Option<u64> {
        let granted = |used: u64| {
            let free = self.maximum.saturating_sub(used);
            (free >= short).then(|| free.min(short.max(batch)))
        };
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                granted(used).map(|granted| used.saturating_add(granted))
            })
            .ok()
            .and_then(granted)
    }

    fn take_unused(&self) -> u64 {
        self.maximum
            .saturating_sub(self.used.swap(self.maximum, Ordering::Relaxed))
    }
}

#[derive(Debug, Default)]
pub struct CommandSummary {
    pub failed: u64,
    pub exited_nonzero: u64,
    pub first: Vec<CommandError>,
}

#[derive(Debug)]
pub struct CommandError {
    pub command: String,
    pub reason: String,
    pub span_id: Option<[u8; 8]>,
}

impl CommandSummary {
    const LIMIT: usize = 3;

    pub fn record_failure(&mut self, example: impl FnOnce() -> CommandError) {
        self.failed += 1;
        if self.first.len() < Self::LIMIT {
            self.first.push(example());
        }
    }

    pub fn append(&mut self, other: Self) {
        self.failed += other.failed;
        self.exited_nonzero += other.exited_nonzero;
        self.first.extend(
            other
                .first
                .into_iter()
                .take(Self::LIMIT.saturating_sub(self.first.len())),
        );
    }
}

// A write end of the socket to the process a script runs in. A script that one of its commands'
// providers starts joins that process through it.
#[derive(Clone, Debug)]
pub struct ProcessLink {
    pub socket: Arc<AsyncMutex<OwnedFd, Backpressure>>,
    pub commands: Arc<Mutex<CommandSummary>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScriptOrigin {
    Main,
    Child,
}

pub enum RecordFailure {
    Usage(String),
    Failed(String),
}

type RunRecord = dyn Fn(&[String]) -> Result<String, RecordFailure> + Send + Sync;

#[derive(Clone)]
pub struct RecordCommand(pub Arc<RunRecord>);

impl fmt::Debug for RecordCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecordCommand")
    }
}

#[derive(Clone, Debug)]
pub struct TreeContext {
    pub origin: ScriptOrigin,
    cancel: Vec<CancelSignal>,
    script_end: Option<ScriptEnd>,
    deadline: Instant,
    calls: CallBudget,
    steps: Arc<Allowance>,
    limits: Limits,
    threads: ShellThreads,
    usage: UsageMeter,
    pub job_artifacts: Option<JobArtifacts>,
    pub tool_output: Option<Arc<dekopon_core::tool_output::Strategy>>,
    pub process: Option<ProcessLink>,
    pub records: Option<RecordCommand>,
}

impl TreeContext {
    #[must_use]
    pub fn new(limits: Limits, calls: CallBudget, threads: ShellThreads) -> Self {
        let started = Instant::now();
        Self {
            origin: ScriptOrigin::Main,
            cancel: Vec::new(),
            script_end: None,
            deadline: started.checked_add(limits.timeout).unwrap_or(started),
            calls,
            steps: Allowance::own(limits.max_steps),
            limits,
            threads,
            usage: UsageMeter::default(),
            job_artifacts: None,
            tool_output: None,
            process: None,
            records: None,
        }
    }

    #[must_use]
    pub fn borrowing(mut self, steps: Lender) -> Self {
        self.steps = Allowance::borrowed(self.limits.max_steps, steps);
        self
    }

    pub fn take_unused_steps(&self) -> u64 {
        self.steps.take_unused()
    }

    pub fn lend_steps(&self, short: u64, batch: u64) -> Option<u64> {
        self.steps.lend(short, batch)
    }

    pub fn return_steps(&self, steps: u64) {
        self.steps.give(steps);
    }

    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if let Some(deadline) = Instant::now().checked_add(timeout)
            && deadline < self.deadline
        {
            self.deadline = deadline;
            self.limits.timeout = timeout;
        }
        self
    }

    pub fn with_usage(mut self, usage: UsageMeter) -> Self {
        self.usage = usage;
        self
    }

    #[must_use]
    pub const fn usage(&self) -> &UsageMeter {
        &self.usage
    }

    pub fn with_cancel(mut self, cancel: Vec<CancelSignal>) -> Self {
        self.cancel = cancel;
        self
    }

    pub fn with_parent_cancel(mut self, cancel: CancelSignal) -> Self {
        self.cancel.push(cancel);
        self
    }

    pub fn with_script_timer(mut self, timer: Option<Pin<Box<Sleep>>>) -> Self {
        self.script_end = timer.map(|timer| ScriptEnd::Timer(Arc::new(timer)));
        self
    }

    pub fn ending_after(mut self, remaining: Duration, or_at: StopNotice) -> Self {
        let now = Instant::now();
        self.deadline = now.checked_add(remaining).unwrap_or(now);
        self.script_end = Some(ScriptEnd::Notice(or_at));
        self
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.iter().any(CancelSignal::is_cancelled)
            || self.script_ended() == Some(LimitExceeded::Cancelled)
    }

    pub async fn cancelled(&self) {
        let mut signals = self
            .cancel
            .iter()
            .map(|signal| Box::pin(signal.cancelled()))
            .collect::<Vec<_>>();
        std::future::poll_fn(|context| {
            if signals
                .iter_mut()
                .any(|signal| signal.as_mut().poll(context).is_ready())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    pub fn charge_step(&self) -> Result<(), LimitExceeded> {
        if self.is_cancelled() {
            return Err(LimitExceeded::Cancelled);
        }
        if let Some(limit) = self.script_ended() {
            return Err(limit);
        }
        if self.steps.take(1) {
            Ok(())
        } else {
            Err(LimitExceeded::Steps {
                maximum: self.limits.max_steps,
            })
        }
    }

    pub fn steps(&self) -> u64 {
        self.steps.used()
    }

    pub fn check_active(&self) -> Result<(), LimitExceeded> {
        if self.is_cancelled() {
            return Err(LimitExceeded::Cancelled);
        }
        self.check_deadline()
    }

    pub fn check_deadline(&self) -> Result<(), LimitExceeded> {
        if let Some(limit) = self.script_ended() {
            return Err(limit);
        }
        if Instant::now() >= self.deadline {
            return Err(self.past_deadline());
        }
        Ok(())
    }

    fn past_deadline(&self) -> LimitExceeded {
        LimitExceeded::Deadline {
            timeout_ms: self.limits.timeout.as_millis(),
        }
    }

    fn script_ended(&self) -> Option<LimitExceeded> {
        match self.script_end.as_ref()? {
            ScriptEnd::Timer(timer) => timer.is_elapsed().then(|| self.past_deadline()),
            ScriptEnd::Notice(notice) => notice.given(),
        }
    }

    #[must_use]
    pub fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    #[must_use]
    pub fn remaining(&self) -> Duration {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        match &self.script_end {
            Some(ScriptEnd::Timer(timer)) => remaining.min(
                timer
                    .deadline()
                    .saturating_duration_since(tokio::time::Instant::now()),
            ),
            Some(ScriptEnd::Notice(notice)) if notice.given().is_some() => Duration::ZERO,
            Some(ScriptEnd::Notice(_)) | None => remaining,
        }
    }

    #[must_use]
    pub const fn limits(&self) -> &Limits {
        &self.limits
    }

    #[must_use]
    pub fn calls(&self) -> &CallBudget {
        &self.calls
    }

    #[must_use]
    pub const fn shell_threads(&self) -> &ShellThreads {
        &self.threads
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::runtime::Handle;

    use super::{CallBudget, LimitExceeded, Ordering, TreeContext};
    use crate::{CancelSignal, Limits, ShellThreads};

    #[tokio::test]
    async fn cancelled_waits_for_any_signal_including_one_a_nested_tree_added() {
        let (outer, outer_signal) = CancelSignal::pair();
        let (nested, nested_signal) = CancelSignal::pair();
        let tree = TreeContext::new(
            Limits::default(),
            CallBudget::new(1),
            ShellThreads::new(1, Handle::current()),
        )
        .with_cancel(vec![outer_signal])
        .with_parent_cancel(nested_signal);

        assert!(
            tokio::time::timeout(Duration::from_millis(20), tree.cancelled())
                .await
                .is_err()
        );
        nested.cancel();
        tokio::time::timeout(Duration::from_secs(5), tree.cancelled())
            .await
            .expect("the nested signal ends the wait");
        drop(outer);
    }

    #[test]
    fn exhausted_maximum_call_budget_returns_the_typed_error() {
        let budget = CallBudget::new(u32::MAX);
        budget.used.store(u32::MAX - 1, Ordering::Relaxed);

        assert_eq!(budget.charge(), Ok(()));
        assert_eq!(
            budget.charge(),
            Err(LimitExceeded::CapabilityCalls { maximum: u32::MAX })
        );
        assert_eq!(budget.used(), u32::MAX);
    }
}
