use std::{
    future::{Future, pending},
    pin::pin,
    sync::Arc,
    time::Duration,
};

use dekopon_broker_protocol::BrokerClient;
use futures_util::{Stream, StreamExt as _};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep, sleep_until},
};

use crate::{config::ResolvedBroker, session::SessionRunner};

const QUIET: Duration = Duration::from_secs(30);
const JOB_LOOK: Duration = Duration::from_secs(1);
const BROKER_GONE: Duration = Duration::from_secs(60);

pub(crate) struct Activity {
    pub(crate) running: usize,
    pub(crate) last_ended: Option<Instant>,
}

pub(crate) struct QuietWatch {
    asked: watch::Receiver<Option<Instant>>,
    quiet: Arc<Notify>,
}

pub(crate) fn when_to_stop(
    signals: impl Stream<Item = ()> + Send,
    longest_wait: Duration,
    runner: Arc<SessionRunner>,
) -> (impl Future<Output = ()> + Send, QuietWatch) {
    let (ask, asked) = watch::channel(None);
    let quiet = Arc::new(Notify::new());
    let reached = Arc::clone(&quiet);
    let begins = async move {
        let mut signals = pin!(signals);
        if signals.next().await.is_none() {
            return pending().await;
        }
        if longest_wait.is_zero() {
            runner.gate.leave_slack_waiters();
            return;
        }
        let since = Instant::now();
        tracing::info!(
            name: "gateway.stop.requested",
            { turns.running = runner.gate.activity().running,
            jobs.running = runner.jobs.activity().running,
            longest_wait_ms = longest_wait.as_millis() as u64,
            detail = %format_args!("asked to stop, waiting for {} s of quiet", QUIET.as_secs()) },
            "gateway.stop.requested"
        );
        ask.send_replace(Some(since));
        let cause = tokio::select! {
            biased;
            Some(()) = signals.next() => Cause::SecondSignal,
            () = sleep(longest_wait) => Cause::LongestWait,
            () = reached.notified() => Cause::Quiet,
            () = broker_gone(&runner.broker) => Cause::BrokerGone,
        };
        runner.gate.leave_slack_waiters();
        cause.record(since.elapsed(), &runner);
    };
    (begins, QuietWatch { asked, quiet })
}

async fn broker_gone(broker: &ResolvedBroker) {
    let mut limits = broker.frame;
    limits.io_timeout = limits.io_timeout.min(Duration::from_secs(5));
    let client = match BrokerClient::new(&broker.socket_path, broker.server_uid, limits) {
        Ok(client) => client,
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_stop_broker_check_failed",
                class: "client-limits",
                error: &error
            );
            return pending().await;
        }
    };
    let mut missing_since = None;
    loop {
        match dekopon_concurrency::wait("gateway.stop.broker", client.observe_generation()).await {
            Err(error) if error.is_absent_broker() => {
                let since = missing_since.get_or_insert_with(|| {
                    tracing::debug!(name: "broker.socket.absent", cause = %super::BrokerFailure(error), "broker.socket.absent");
                    Instant::now()
                });
                if since.elapsed() >= BROKER_GONE {
                    return;
                }
            }
            Err(error) => {
                tracing::debug!(name: "broker.check.failed", cause = %super::BrokerFailure(error), "broker.check.failed");
                missing_since = None;
            }
            Ok(_) => missing_since = None,
        }
        sleep(Duration::from_secs(1)).await;
    }
}

impl QuietWatch {
    // Only the serve loop sees the sessions, so it asks only while it has none.
    pub(super) async fn reached(
        &mut self,
        runner: &SessionRunner,
        still_quiet: impl FnOnce() -> bool,
    ) {
        let asked = self.asked.wait_for(Option::is_some).await;
        let Some(asked) = asked.ok().and_then(|asked| *asked) else {
            return pending().await;
        };
        loop {
            let jobs = runner.jobs.activity();
            if jobs.running > 0 {
                sleep(JOB_LOOK).await;
                continue;
            }
            let last_work = [jobs.last_ended, runner.gate.activity().last_ended]
                .into_iter()
                .flatten()
                .fold(asked, Instant::max);
            if last_work.elapsed() >= QUIET {
                break;
            }
            sleep_until(last_work + QUIET).await;
        }
        if still_quiet() {
            self.quiet.notify_one();
        } else {
            pending::<()>().await;
        }
    }
}

enum Cause {
    Quiet,
    LongestWait,
    SecondSignal,
    BrokerGone,
}

impl Cause {
    fn record(&self, waited: Duration, runner: &SessionRunner) {
        let (reason, words) = match self {
            Self::Quiet => ("quiet", format!("quiet after {} s", waited.as_secs())),
            Self::LongestWait => ("longest-wait", "longest wait reached".to_owned()),
            Self::SecondSignal => ("second-signal", "second signal".to_owned()),
            Self::BrokerGone => (
                "broker-gone",
                "broker socket absent for a minute".to_owned(),
            ),
        };
        tracing::info!(
            name: "gateway.stop.begun",
            reason,
            waited_ms = waited.as_millis() as u64,
            turns.running = runner.gate.activity().running,
            jobs.running = runner.jobs.activity().running,
            detail = %words,
            "gateway.stop.begun"
        );
    }
}
