use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use crate::{CancelSignal, LimitExceeded, Limits, ShellThreads, UsageMeter};
use tokio::time::Sleep;

#[derive(Clone, Debug)]
pub struct CallBudget {
    used: Arc<AtomicU32>,
    maximum: u32,
}

impl CallBudget {
    #[must_use]
    pub fn new(maximum: u32) -> Self {
        Self {
            used: Arc::new(AtomicU32::new(0)),
            maximum,
        }
    }

    #[must_use]
    pub fn resume(used: u32, maximum: u32) -> Self {
        Self {
            used: Arc::new(AtomicU32::new(used)),
            maximum,
        }
    }

    #[must_use]
    pub fn used(&self) -> u32 {
        self.used.load(Ordering::Relaxed)
    }

    #[must_use]
    pub const fn maximum(&self) -> u32 {
        self.maximum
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
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(1).filter(|next| *next <= self.maximum)
            })
            .map(|_| ())
            .map_err(|_used| LimitExceeded::CapabilityCalls {
                maximum: self.maximum,
            })
    }
}

#[derive(Clone, Debug)]
pub struct JobAssets(Arc<dekopon_concurrency::Mutex<Vec<u64>>>);

impl Default for JobAssets {
    fn default() -> Self {
        Self(Arc::new(dekopon_concurrency::Mutex::new(
            "job.assets",
            Vec::new(),
        )))
    }
}

impl JobAssets {
    pub fn record(&self, id: u64) {
        self.0.lock().push(id);
    }

    pub fn remove(&self, id: u64) {
        self.0.lock().retain(|number| *number != id);
    }

    pub fn take(&self) -> Vec<u64> {
        std::mem::take(&mut *self.0.lock())
    }
}

#[derive(Clone, Debug)]
pub struct TreeContext {
    cancel: Vec<CancelSignal>,
    cancel_deadline: Option<Arc<Pin<Box<Sleep>>>>,
    deadline: Instant,
    calls: CallBudget,
    steps: Arc<AtomicU64>,
    retained: Arc<AtomicU64>,
    limits: Limits,
    threads: ShellThreads,
    usage: UsageMeter,
    pub job_assets: Option<JobAssets>,
    pub tool_output: Option<Arc<dekopon_core::tool_output::Strategy>>,
}

#[derive(Debug)]
#[must_use]
pub struct RetainedBytes {
    used: Arc<AtomicU64>,
    bytes: u64,
    maximum: u64,
}

impl RetainedBytes {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn shrink(&mut self, bytes: u64) {
        debug_assert!(bytes <= self.bytes);
        self.bytes -= bytes;
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }

    pub fn grow(&mut self, bytes: u64) -> Result<(), LimitExceeded> {
        self.used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|next| *next <= self.maximum)
            })
            .map_err(|_used| LimitExceeded::ValueBytes {
                maximum: self.maximum,
            })?;
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for RetainedBytes {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl TreeContext {
    #[must_use]
    pub fn new(limits: Limits, calls: CallBudget, threads: ShellThreads) -> Self {
        let started = Instant::now();
        Self {
            cancel: Vec::new(),
            cancel_deadline: None,
            deadline: started.checked_add(limits.timeout).unwrap_or(started),
            calls,
            steps: Arc::new(AtomicU64::new(0)),
            retained: Arc::new(AtomicU64::new(0)),
            limits,
            threads,
            usage: UsageMeter::default(),
            job_assets: None,
            tool_output: None,
        }
    }

    pub fn add_steps(&self, steps: u64) {
        self.steps.fetch_add(steps, Ordering::Relaxed);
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
        self.cancel_deadline = timer.map(Arc::new);
        self
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.iter().any(CancelSignal::is_cancelled)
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
        if self.script_timer_elapsed() {
            return Err(LimitExceeded::Deadline {
                timeout_ms: self.limits.timeout.as_millis(),
            });
        }
        self.steps
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(1)
                    .filter(|next| *next <= self.limits.max_steps)
            })
            .map(|_| ())
            .map_err(|_used| LimitExceeded::Steps {
                maximum: self.limits.max_steps,
            })
    }

    pub fn retain(&self, bytes: u64) -> Result<RetainedBytes, LimitExceeded> {
        self.retained
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.limits.max_value_bytes)
            })
            .map_err(|_used| LimitExceeded::ValueBytes {
                maximum: self.limits.max_value_bytes,
            })?;
        Ok(RetainedBytes {
            used: Arc::clone(&self.retained),
            bytes,
            maximum: self.limits.max_value_bytes,
        })
    }

    pub fn steps(&self) -> u64 {
        self.steps.load(Ordering::Relaxed)
    }

    pub fn value_bytes(&self) -> u64 {
        self.retained.load(Ordering::Relaxed)
    }

    pub fn check_active(&self) -> Result<(), LimitExceeded> {
        if self.is_cancelled() {
            return Err(LimitExceeded::Cancelled);
        }
        self.check_deadline()
    }

    pub fn check_deadline(&self) -> Result<(), LimitExceeded> {
        if Instant::now() >= self.deadline || self.script_timer_elapsed() {
            Err(LimitExceeded::Deadline {
                timeout_ms: self.limits.timeout.as_millis(),
            })
        } else {
            Ok(())
        }
    }

    fn script_timer_elapsed(&self) -> bool {
        self.cancel_deadline
            .as_ref()
            .is_some_and(|timer| timer.is_elapsed())
    }

    #[must_use]
    pub fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    #[must_use]
    pub fn remaining(&self) -> Duration {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        self.cancel_deadline.as_ref().map_or(remaining, |timer| {
            remaining.min(
                timer
                    .deadline()
                    .saturating_duration_since(tokio::time::Instant::now()),
            )
        })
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
