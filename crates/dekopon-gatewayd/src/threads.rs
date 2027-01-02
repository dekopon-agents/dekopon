use std::{future::poll_fn, io, sync::Arc};

use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore};
use dekopon_process::{LimitExceeded, ShellThreads, ThreadName, ThreadPermit};
use tokio::{sync::oneshot, task::JoinSet};
use tracing::Instrument as _;

use dekopon_core::TaskOutcome;

pub(crate) enum Work {
    Turn,
    Job(tracing::Span),
    Tick,
    Memory,
}

impl Work {
    fn name_and_span(self) -> (&'static str, tracing::Span) {
        match self {
            Self::Turn => ("sh-turn", tracing::Span::current()),
            Self::Job(span) => ("sh-job", span),
            Self::Tick => ("sh-tick", tracing::Span::current()),
            Self::Memory => ("sh-memory", tracing::Span::current()),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Failure {
    #[error("shell thread admission refused: {0:?}")]
    Limit(LimitExceeded),
    #[error("could not start a shell thread: {kind}")]
    Spawn { kind: io::ErrorKind },
    #[error(transparent)]
    Task(#[from] TaskOutcome),
}

impl Failure {
    pub(crate) const fn never_ran(&self) -> bool {
        match self {
            Self::Limit(_) | Self::Spawn { .. } => true,
            Self::Task(_) => false,
        }
    }

    pub(crate) fn category(&self) -> &'static str {
        match self {
            Self::Limit(_) => "shell-threads",
            Self::Spawn { .. } => "spawn",
            Self::Task(failure) => failure.category(),
        }
    }
}

pub(crate) struct Owner {
    tasks: Mutex<JoinSet<Permit>>,
    slots: Semaphore<Refuse>,
    pub(crate) maximum: u32,
    #[cfg(test)]
    pub(crate) spawn_error: Option<io::ErrorKind>,
}

impl Owner {
    pub(crate) fn new(maximum: u32) -> Arc<Self> {
        Arc::new(Self {
            tasks: Mutex::new("threads.tasks", JoinSet::new()),
            slots: Semaphore::refusing("shell.owner_threads", maximum as usize),
            maximum,
            #[cfg(test)]
            spawn_error: None,
        })
    }

    fn reap(&self) {
        while let Some(result) = self.tasks.lock().try_join_next() {
            observe(result);
        }
    }

    pub(crate) fn has_capacity(&self, threads: &ShellThreads) -> bool {
        self.reap();
        !self.slots.is_closed() && self.slots.available_permits() > 0 && threads.has_capacity()
    }

    pub(crate) fn reserve(
        self: &Arc<Self>,
        threads: &ShellThreads,
    ) -> Result<Ticket, LimitExceeded> {
        self.reap();
        let slot = self
            .slots
            .try_acquire()
            .map_err(|_full| LimitExceeded::ShellThreads {
                maximum: self.maximum,
            })?;
        let [permit] = threads.reserve()?;
        Ok(Ticket {
            owner: Arc::clone(self),
            permit,
            slot,
        })
    }

    pub(crate) async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        threads: &ShellThreads,
        work: Work,
        run: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Failure> {
        let ticket = self.reserve(threads).map_err(Failure::Limit)?;
        let result = ticket
            .spawn(work, run)
            .map_err(|error| Failure::Spawn { kind: error.kind() })?;
        result
            .await
            .map_err(|_closed| TaskOutcome::Cancelled)?
            .map_err(Failure::Task)
    }

    pub(crate) async fn drain(&self) {
        while let Some(result) = poll_fn(|cx| self.tasks.lock().poll_join_next(cx)).await {
            observe(result);
        }
    }

    pub(crate) async fn shutdown(&self) {
        self.slots.close();
        self.drain().await;
    }
}

fn observe(result: Result<Permit, tokio::task::JoinError>) {
    let result = result.map_err(TaskOutcome::from_join_error);
    if let Err(failure) = result {
        dekopon_core::error_event!(
            event: "gateway_thread_failed",
            class: failure.category(),
            error: &failure
        );
    }
}

pub(crate) struct Ticket {
    owner: Arc<Owner>,
    permit: ThreadPermit,
    slot: Permit,
}

impl Ticket {
    pub(crate) fn spawn<T: Send + 'static>(
        self,
        work: Work,
        run: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<oneshot::Receiver<Result<T, TaskOutcome>>> {
        self.spawn_then(work, run, std::convert::identity)
    }

    pub(crate) fn spawn_then<T: Send + 'static, U: Send + 'static>(
        self,
        work: Work,
        run: impl FnOnce() -> T + Send + 'static,
        joined: impl FnOnce(T) -> U + Send + 'static,
    ) -> io::Result<oneshot::Receiver<Result<U, TaskOutcome>>> {
        let Self {
            owner,
            permit,
            slot,
        } = self;
        #[cfg(test)]
        if let Some(kind) = owner.spawn_error {
            return Err(kind.into());
        }
        let subscriber = tracing::dispatcher::get_default(Clone::clone);
        let (name, span) = work.name_and_span();
        let join = permit.spawn_owned(ThreadName::new(name), move || {
            tracing::dispatcher::with_default(&subscriber, run)
        })?;
        let (reply, result) = oneshot::channel();
        owner.tasks.lock().spawn(
            async move {
                #[cfg(test)]
                let join = crate::tests::native_join(join);
                let result = join
                    .await
                    .map_err(TaskOutcome::from_join_error)
                    .and_then(|result| result.map_err(TaskOutcome::from));
                match reply.send(result.map(joined)) {
                    Ok(()) | Err(Ok(_)) => {}
                    Err(Err(failure)) => dekopon_core::error_event!(
                        event: "gateway_thread_failed",
                        class: failure.category(),
                        error: &failure,
                        thread.name = name
                    ),
                }
                slot
            }
            .instrument(span),
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_dropped_waiter_still_publishes_after_the_native_thread_exits() {
        let owner = Owner::new(1);
        let threads = ShellThreads::new(1, tokio::runtime::Handle::current());
        let ticket = owner.reserve(&threads).unwrap();
        let (send, received) = oneshot::channel();
        let reply = ticket
            .spawn_then(
                Work::Turn,
                || 42,
                move |answer| {
                    assert!(threads.reserve::<1>().is_ok());
                    send.send(answer).unwrap();
                },
            )
            .unwrap();
        drop(reply);
        owner.drain().await;
        assert_eq!(received.await.unwrap(), 42);
    }

    #[tokio::test]
    async fn completed_join_receipts_remain_bounded_until_the_owner_reaps_them() {
        let owner = Owner::new(1);
        let threads = ShellThreads::new(1, tokio::runtime::Handle::current());
        let result = owner
            .reserve(&threads)
            .unwrap()
            .spawn(Work::Turn, || 42)
            .unwrap();
        assert_eq!(result.await.unwrap().unwrap(), 42);
        assert_eq!(owner.slots.available_permits(), 0);
        assert_eq!(owner.tasks.lock().len(), 1);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while owner.reserve(&threads).is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        owner.shutdown().await;
        assert!(owner.tasks.lock().is_empty());
        assert!(threads.reserve::<1>().is_ok());
    }
}
