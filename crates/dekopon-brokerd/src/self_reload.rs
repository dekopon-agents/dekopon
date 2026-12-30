use std::{sync::Arc, time::Duration};

use dekopon_broker_host::CallAllowance;
use dekopon_core::TaskOutcome;
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, timeout, timeout_at},
};

use crate::{
    BrokerdError, Coordination, ShutdownDeadline,
    lock_watch::{self, Observer},
};

#[derive(Debug)]
pub(crate) enum BrokerStop {
    LockChanged,
    Failed(BrokerdError),
}

pub(crate) async fn poll(coordination: Arc<Coordination>, period: Duration) -> BrokerStop {
    let lock = coordination.active().provider_lock.clone();
    let mut lock = lock
        .as_ref()
        .map(|lock| (lock, Observer::new(&lock.digest)));
    let mut interval = tokio::time::interval_at(Instant::now() + period, period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if let Some((lock, observer)) = &mut lock
            && let Some(stop) = lock_watch::look(lock, observer).await
        {
            return stop;
        }
        coordination.reload().await;
    }
}

pub(crate) async fn reload_ended(
    task: &mut JoinSet<BrokerStop>,
    open_connections: watch::Receiver<usize>,
    idle_bound: Duration,
    allowance: &CallAllowance,
) -> Result<(), BrokerdError> {
    match task.join_next().await {
        None => std::future::pending().await,
        Some(Ok(BrokerStop::LockChanged)) => {
            allowance.start();
            wait_until_idle(open_connections, idle_bound).await;
            Ok(())
        }
        Some(Ok(BrokerStop::Failed(cause))) => Err(cause),
        Some(Err(failure)) => Err(BrokerdError::ReloadTask(TaskOutcome::from(failure))),
    }
}

async fn wait_until_idle(mut open_connections: watch::Receiver<usize>, bound: Duration) {
    let changed = Instant::now();
    let idle = dekopon_concurrency::wait(
        "broker.idle",
        timeout(bound, open_connections.wait_for(|open| *open == 0)),
    )
    .await
    .is_ok();
    tracing::info!(
        name: "broker.provider.lock.stop",
        idle,
        waited_ms = changed.elapsed().as_millis() as u64,
        detail = "broker stops to load the changed provider lock",
        "broker.provider.lock.stop"
    );
}

pub(crate) enum Drained {
    Clean,
    Failed(BrokerdError),
    Elapsed,
}

pub(crate) async fn drain_bounded(
    deadline: &ShutdownDeadline,
    grace: Duration,
    task: &mut JoinSet<BrokerStop>,
) -> Drained {
    let until = deadline.start(grace);
    task.abort_all();
    let mut failed = None;
    let drained = timeout_at(until, async {
        while let Some(result) = task.join_next().await {
            let cause = match result {
                Ok(BrokerStop::LockChanged) => continue,
                Ok(BrokerStop::Failed(cause)) => cause,
                Err(failure) if failure.is_cancelled() => continue,
                Err(failure) => BrokerdError::ReloadTask(TaskOutcome::from(failure)),
            };
            failed.get_or_insert(cause);
        }
    })
    .await;
    match (failed, drained) {
        (Some(cause), Ok(()) | Err(_)) => Drained::Failed(cause),
        (None, Ok(())) => Drained::Clean,
        (None, Err(_)) => Drained::Elapsed,
    }
}
