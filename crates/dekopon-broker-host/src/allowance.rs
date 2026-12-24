use std::time::Duration;

use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

#[derive(Clone, Debug)]
pub struct CallAllowance {
    allowance: Duration,
    stopping: watch::Sender<Option<Instant>>,
}

impl Default for CallAllowance {
    fn default() -> Self {
        Self::new(Duration::MAX)
    }
}

impl CallAllowance {
    #[must_use]
    pub fn new(allowance: Duration) -> Self {
        Self {
            allowance,
            stopping: watch::Sender::new(None),
        }
    }

    pub fn start(&self) {
        self.stopping.send_if_modified(|since| {
            let first = since.is_none();
            since.get_or_insert_with(Instant::now);
            first
        });
    }

    #[must_use]
    pub fn begin(&self) -> OpenCall {
        OpenCall {
            allowance: self.clone(),
            began: Instant::now(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct OpenCall {
    allowance: CallAllowance,
    began: Instant,
}

impl Default for OpenCall {
    fn default() -> Self {
        CallAllowance::default().begin()
    }
}

impl OpenCall {
    pub async fn spent(&self) {
        let CallAllowance {
            allowance,
            stopping,
        } = &self.allowance;
        let since = match stopping.subscribe().wait_for(Option::is_some).await {
            Ok(since) => *since,
            Err(_) => None,
        };
        match since.and_then(|since| since.max(self.began).checked_add(*allowance)) {
            Some(end) => sleep_until(end).await,
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_allowance_counts_from_the_first_stop_or_a_later_start() {
        let second = Duration::from_secs(1);
        let allowance = CallAllowance::new(second * 10);
        let opened = allowance.begin();
        tokio::time::advance(second * 60).await;
        allowance.start();
        let stopped = Instant::now();
        tokio::time::advance(second * 4).await;
        allowance.start();
        let begun = Instant::now();
        let late = allowance.begin();
        opened.spent().await;
        assert_eq!(stopped.elapsed(), second * 10);
        late.spent().await;
        assert_eq!(begun.elapsed(), second * 10);

        let unbounded = CallAllowance::default();
        unbounded.start();
        tokio::time::timeout(second * 60 * 60, unbounded.begin().spent())
            .await
            .expect_err("an unbounded allowance is never spent");
    }
}
