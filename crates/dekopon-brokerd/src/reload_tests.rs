use std::{sync::Arc, time::Duration};

use dekopon_broker_host::CallAllowance;
use dekopon_core::TaskOutcome;
use tokio::{sync::watch, task::JoinSet};

use crate::{
    BrokerdError, ShutdownDeadline,
    self_reload::{self, BrokerStop},
};

async fn panics() -> BrokerStop {
    panic!("reload task panicked")
}

#[tokio::test]
async fn a_crashed_reload_task_ends_the_broker_with_its_cause_even_when_only_the_drain_sees_it() {
    let mut reload = JoinSet::new();
    reload.spawn(panics());
    let (_connections, open_connections) = watch::channel(0);
    assert!(matches!(
        self_reload::reload_ended(
            &mut reload,
            open_connections,
            Duration::ZERO,
            &CallAllowance::default(),
        )
        .await,
        Err(BrokerdError::ReloadTask(TaskOutcome::Panicked))
    ));

    let crashed = reload.spawn(panics());
    while !crashed.is_finished() {
        tokio::task::yield_now().await;
    }
    let drained =
        self_reload::drain_bounded(&ShutdownDeadline::default(), Duration::ZERO, &mut reload).await;
    assert!(matches!(
        drained,
        self_reload::Drained::Failed(BrokerdError::ReloadTask(TaskOutcome::Panicked))
    ));
}

#[tokio::test]
async fn the_broker_reload_task_is_joined_at_shutdown() {
    let held = Arc::new(());
    let guard = Arc::clone(&held);
    let mut reload = JoinSet::new();
    reload.spawn(async move {
        let _guard = guard;
        std::future::pending::<BrokerStop>().await
    });
    tokio::task::yield_now().await;

    let drained = self_reload::drain_bounded(
        &ShutdownDeadline::default(),
        Duration::from_secs(5),
        &mut reload,
    )
    .await;

    assert!(matches!(drained, self_reload::Drained::Clean));
    assert_eq!(Arc::strong_count(&held), 1);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_broker_reload_drain_gets_no_fresh_grace() {
    let grace = Duration::from_secs(5);
    let deadline = ShutdownDeadline::default();
    deadline.start(grace);
    tokio::time::advance(grace).await;
    let mut reload = JoinSet::new();
    reload.spawn(std::future::pending::<BrokerStop>());
    let drained_at = tokio::time::Instant::now();

    let drained = self_reload::drain_bounded(&deadline, grace, &mut reload).await;

    assert!(matches!(drained, self_reload::Drained::Elapsed));
    assert_eq!(tokio::time::Instant::now(), drained_at);
}
