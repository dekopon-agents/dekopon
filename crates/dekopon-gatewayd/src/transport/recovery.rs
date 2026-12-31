use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_core::Backoff;
use futures_util::future::BoxFuture;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval, sleep};

use super::{
    AssetFetcher, ChatDriver, ChatTransport, RECONNECT_JITTER_MS, ThreadOwnership, TransportError,
    TransportEvent, TransportIdentity, deadline::by, jitter_below, reconnect_backoff,
};

const DOWN_AFTER: u32 = 10;
const DOWN_REPORT_INTERVAL: Duration = Duration::from_secs(5 * 60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const HEALTHY_RESET: Duration = Duration::from_secs(5 * 60);

tokio::task_local! {
    static CONNECT_BY: Instant;
}

pub(super) async fn login_refused(mut response: reqwest::Response, field: &str) -> TransportError {
    let status = response.status().as_u16();
    let limit = Instant::now() + Duration::from_secs(1);
    let deadline = CONNECT_BY.try_with(|end| limit.min(*end)).unwrap_or(limit);
    let service_code = match tokio::time::timeout_at(deadline, login_code(&mut response, field))
        .await
    {
        Ok(code) => code,
        Err(_) => {
            tracing::debug!(name: "gateway.login.error_body_timeout", "gateway.login.error_body_timeout");
            None
        }
    };
    TransportError::LoginRefused {
        status,
        service_code,
    }
}

async fn login_code(response: &mut reqwest::Response, field: &str) -> Option<i64> {
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if chunk.len() <= 8192 - bytes.len() => bytes.extend_from_slice(&chunk),
            Ok(Some(_)) => {
                tracing::debug!(name: "gateway.login.oversized_error_body", "gateway.login.oversized_error_body");
                return None;
            }
            Ok(None) => break,
            Err(error) => {
                tracing::debug!(
                    name: "gateway.login.unread_error_body",
                    timeout = error.is_timeout(),
                    decode = error.is_decode(),
                    "gateway.login.unread_error_body"
                );
                return None;
            }
        }
    }
    match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(body) => body[field].as_i64().filter(|code| *code != 0),
        Err(error) => {
            tracing::debug!(name: "gateway.login.invalid_error_body", cause = ?error.classify(), "gateway.login.invalid_error_body");
            None
        }
    }
}

pub(crate) struct Down {
    name: String,
    sibling: Option<String>,
    since: SystemTime,
    reports: Interval,
}

impl Down {
    pub(crate) fn new(transport: &dyn ChatTransport) -> Self {
        let mut reports = interval(DOWN_REPORT_INTERVAL);
        reports.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            name: transport.name().to_owned(),
            sibling: transport.sibling_driver().map(|(name, _)| name),
            since: SystemTime::now(),
            reports,
        }
    }

    fn names(&self) -> impl Iterator<Item = &String> {
        std::iter::once(&self.name).chain(&self.sibling)
    }

    pub(crate) async fn report(&mut self, error: &TransportError) -> ! {
        let cause = if let TransportError::RecoveryExhausted { source, .. } = error {
            source.as_ref()
        } else {
            error
        };
        loop {
            self.reports.tick().await;
            for transport in self.names() {
                dekopon_core::error_event!(
                    event: "gateway_transport_down",
                    class: cause.category(),
                    error: error,
                    transport = %transport,
                    since = %humantime::format_rfc3339_seconds(self.since)
                );
            }
        }
    }
}

pub(crate) struct RecoveringTransport {
    inner: Box<dyn ChatTransport>,
    failures: u32,
    backoff: Backoff,
    connected_since: Option<Instant>,
    identity: Option<TransportIdentity>,
}

impl RecoveringTransport {
    pub(crate) fn new(inner: Box<dyn ChatTransport>) -> Self {
        Self {
            inner,
            failures: 0,
            backoff: reconnect_backoff(),
            connected_since: None,
            identity: None,
        }
    }

    fn retry_delay(&mut self, jitter: Duration) -> Duration {
        if self
            .connected_since
            .take()
            .is_some_and(|since| since.elapsed() >= HEALTHY_RESET)
        {
            self.failures = 0;
            self.backoff.reset();
        }
        self.failures = self.failures.saturating_add(1);
        self.backoff.next_delay(jitter)
    }

    async fn attempt(&mut self) -> Result<TransportIdentity, TransportError> {
        let attempt = if self.identity.is_some() {
            self.inner.reconnect()
        } else {
            self.inner.connect()
        };
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        match by(deadline, CONNECT_BY.scope(deadline, attempt)).await {
            Ok(result) => result,
            Err(_) => Err(TransportError::ConnectTimeout),
        }
    }

    async fn open(
        &mut self,
        failure: Option<TransportError>,
    ) -> Result<TransportIdentity, TransportError> {
        let disconnected = Instant::now();
        let mut down = None;
        let mut result = match failure {
            Some(error) => Err(error),
            None => self.attempt().await,
        };
        let identity = loop {
            let error = match result {
                Ok(identity) => break identity,
                Err(error) => error,
            };
            if !self.inner.retryable(&error) {
                return Err(error);
            }
            let delay = self.retry_delay(Duration::from_millis(jitter_below(RECONNECT_JITTER_MS)));
            if self.failures < DOWN_AFTER {
                dekopon_core::warn_event!(
                    event: "gateway_transport_recovering",
                    class: error.category(),
                    transport = self.name(),
                    failure = self.failures,
                    delay_ms = delay.as_millis() as u64,
                    error = dekopon_core::cause_chain(&error)
                );
                sleep(delay).await;
                result = self.attempt().await;
            } else {
                let exhausted = TransportError::RecoveryExhausted {
                    failures: self.failures,
                    source: Box::new(error),
                };
                let outage = down.get_or_insert_with(|| Down::new(self));
                result = tokio::select! {
                    never = outage.report(&exhausted) => never,
                    result = async {
                        sleep(delay).await;
                        self.attempt().await
                    } => result,
                };
            }
        };
        if self
            .identity
            .as_ref()
            .is_some_and(|previous| previous != &identity)
        {
            return Err(TransportError::IdentityChanged);
        }
        self.identity = Some(identity.clone());
        self.connected_since = Some(Instant::now());
        tracing::info!(
            name: "gateway.transport.connected",
            transport = self.name(),
            "gateway.transport.connected"
        );
        if let Some(outage) = down {
            for transport in outage.names() {
                tracing::info!(
                    name: "gateway.transport.recovered",
                    transport = %transport,
                    downtime_secs = disconnected.elapsed().as_secs(),
                    "gateway.transport.recovered"
                );
            }
        }
        Ok(identity)
    }
}

impl ChatTransport for RecoveringTransport {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn sibling_driver(&self) -> Option<(String, Arc<dyn ChatDriver>)> {
        self.inner.sibling_driver()
    }

    fn sibling_fetcher(&self) -> Option<(String, Arc<dyn AssetFetcher>)> {
        self.inner.sibling_fetcher()
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(self.open(None))
    }

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(self.open(None))
    }

    fn retryable(&self, error: &TransportError) -> bool {
        self.inner.retryable(error)
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                match self.inner.next().await {
                    Ok(event) => return Ok(event),
                    Err(error) => {
                        let identity = self.open(Some(error)).await?;
                        if self.inner.driver().catchup_marks().is_some() {
                            return Ok(TransportEvent::Connected {
                                name: self.name().to_owned(),
                                identity,
                            });
                        }
                    }
                }
            }
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        self.inner.driver()
    }
    fn asset_fetcher(&self) -> Option<Arc<dyn AssetFetcher>> {
        self.inner.asset_fetcher()
    }
    fn thread_ownership(&self) -> Option<Arc<dyn ThreadOwnership>> {
        self.inner.thread_ownership()
    }
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;
    use std::collections::VecDeque;

    use async_trait::async_trait;
    use tokio::time::timeout;

    use super::*;
    use crate::transport::{OutboundReply, ReplyTarget};

    struct NoWrites;
    #[async_trait]
    impl ChatDriver for NoWrites {
        fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
            dekopon_agent::attachment::AttachmentLimit::NONE
        }

        async fn reply(&self, _: &ReplyTarget, _: OutboundReply) -> Result<(), TransportError> {
            panic!("connection recovery must never send a message")
        }
    }

    struct Scripted {
        opens: VecDeque<(Duration, bool)>,
        reads: VecDeque<Duration>,
        attempts: Arc<Mutex<Vec<Instant>>>,
        driver: Arc<dyn ChatDriver>,
    }

    impl ChatTransport for Scripted {
        fn name(&self) -> &str {
            "scripted"
        }
        fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
            Box::pin(async move {
                self.attempts.lock().push(Instant::now());
                let Some((delay, success)) = self.opens.pop_front() else {
                    return std::future::pending().await;
                };
                sleep(delay).await;
                if success {
                    Ok(TransportIdentity::default())
                } else {
                    Err(TransportError::Closed)
                }
            })
        }
        fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
            Box::pin(async move {
                let Some(delay) = self.reads.pop_front() else {
                    return std::future::pending().await;
                };
                sleep(delay).await;
                Err(TransportError::Closed)
            })
        }
        fn driver(&self) -> Arc<dyn ChatDriver> {
            Arc::clone(&self.driver)
        }
        fn sibling_driver(&self) -> Option<(String, Arc<dyn ChatDriver>)> {
            Some(("sibling".to_owned(), self.driver()))
        }
    }

    fn scripted(
        opens: impl IntoIterator<Item = (Duration, bool)>,
        reads: Vec<Duration>,
    ) -> RecoveringTransport {
        RecoveringTransport::new(Box::new(Scripted {
            opens: opens.into_iter().collect(),
            reads: reads.into(),
            attempts: Arc::default(),
            driver: Arc::new(NoWrites),
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_connection_is_retried_past_ten_failures_at_a_capped_backoff() {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let mut transport = RecoveringTransport::new(Box::new(Scripted {
            opens: [(Duration::ZERO, false); 12]
                .into_iter()
                .chain([(Duration::ZERO, true)])
                .collect(),
            reads: VecDeque::new(),
            attempts: Arc::clone(&attempts),
            driver: Arc::new(NoWrites),
        }));
        transport.connect().await.expect("the thirteenth connects");
        let attempts = attempts.lock();
        assert_eq!(attempts.len(), 13);
        for (index, pair) in attempts.windows(2).enumerate() {
            let floor = Duration::from_millis(500)
                .saturating_mul(1 << index)
                .min(Duration::from_secs(60));
            let delay = pair[1] - pair[0];
            assert!(
                delay >= floor && delay < floor + Duration::from_millis(252),
                "{index}: {delay:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_first_connection_has_a_deadline_and_is_retried() {
        let mut transport = scripted(
            [(CONNECT_TIMEOUT * 2, true); 11]
                .into_iter()
                .chain([(Duration::ZERO, true)]),
            vec![],
        );
        let start = Instant::now();
        transport.connect().await.expect("the twelfth connects");
        assert_eq!(transport.failures, 11);
        assert!(start.elapsed() >= CONNECT_TIMEOUT * 11);
        assert!(start.elapsed() < Duration::from_secs(650));
    }

    #[tokio::test(start_paused = true)]
    async fn startup_recovery_succeeds_without_resetting_the_episode() {
        let mut transport = scripted([(Duration::ZERO, false), (Duration::ZERO, true)], vec![]);
        transport.connect().await.expect("second attempt connects");
        assert_eq!(transport.failures, 1);
        assert!(transport.connected_since.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn flapping_connections_keep_the_capped_backoff_after_ten_failures() {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let mut transport = RecoveringTransport::new(Box::new(Scripted {
            opens: vec![(Duration::ZERO, true); 13].into(),
            reads: vec![Duration::from_secs(1); 12].into(),
            attempts: Arc::clone(&attempts),
            driver: Arc::new(NoWrites),
        }));
        transport.connect().await.expect("initial connection");
        timeout(Duration::from_secs(400), transport.next())
            .await
            .expect_err("the reader is still connected");
        let attempts = attempts.lock();
        assert_eq!(attempts.len(), 13);
        for pair in attempts[9..].windows(2) {
            let delay = pair[1] - pair[0] - Duration::from_secs(1);
            assert!((Duration::from_secs(60)..Duration::from_millis(60254)).contains(&delay));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn five_continuously_connected_idle_minutes_reset_the_budget() {
        let mut transport = scripted([(Duration::ZERO, false), (Duration::ZERO, true)], vec![]);
        transport.connect().await.expect("recovered");
        tokio::time::advance(HEALTHY_RESET).await;
        let delay = transport.retry_delay(Duration::ZERO);
        assert_eq!(delay, Duration::from_millis(500));
        assert_eq!(
            transport.failures, 1,
            "idle health does not require user traffic"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_backoff_or_a_hung_connect_drops_the_attempt_immediately() {
        for hung in [false, true] {
            let mut transport = scripted(
                if hung {
                    vec![]
                } else {
                    vec![(Duration::ZERO, false)]
                },
                vec![],
            );
            let start = Instant::now();
            let task = tokio::spawn(async move { transport.connect().await });
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(100)).await;
            task.abort();
            assert!(task.await.expect_err("aborted").is_cancelled());
            assert!(start.elapsed() < Duration::from_millis(500));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn down_services_repeat_why_every_five_minutes_while_reconnecting() {
        let (capture, _guard) = crate::tests::capture_spans();
        let (sender, _events) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
        let mut readers = tokio::task::JoinSet::new();
        readers.spawn(crate::read_transport(
            Box::new(scripted(
                [(Duration::ZERO, true)]
                    .into_iter()
                    .chain([(Duration::ZERO, false); 9]),
                vec![Duration::from_secs(1)],
            )),
            sender,
            crate::StartRefusal::StaysDown,
        ));
        let mut supervision = std::pin::pin!(crate::supervise_transports(
            &mut readers,
            std::future::pending()
        ));
        let down = |transport| {
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.transport.down"),
                        ("transport", transport),
                    ],
                )
                .iter()
                .map(|line| line.field("since").expect("a start time").to_owned())
                .collect::<Vec<_>>()
        };
        let mut waited = 0;
        while down("scripted").is_empty() {
            assert!(
                waited < 600,
                "the service reports the outage: {}",
                capture.text()
            );
            waited += 1;
            timeout(Duration::from_secs(1), &mut supervision)
                .await
                .expect_err("the gateway stays up while the service retries");
        }
        let warnings = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.transport.recovering")],
        );
        assert_eq!(warnings.len(), 9);
        assert_eq!(warnings.last().unwrap().field("failure"), Some("9"));
        let first = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("message", "gateway.transport.down"),
                ("error.type", "closed"),
                (
                    "error",
                    "chat transport recovery exhausted after 10 failures: chat socket closed",
                ),
            ],
        );
        assert_eq!(first.len(), 2);
        let since = down("scripted").remove(0);
        humantime::parse_rfc3339(&since).expect("the start time is a timestamp");
        for (wait, lines) in [(0, 1), (298, 1), (2, 2), (298, 2), (2, 3)] {
            timeout(Duration::from_secs(wait), &mut supervision)
                .await
                .expect_err("the gateway stays up with every service down");
            for transport in ["scripted", "sibling"] {
                assert_eq!(down(transport), vec![since.clone(); lines], "{transport}");
            }
        }
        let reminders = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("message", "gateway.transport.down"),
                ("error.type", "connect-timeout"),
            ],
        );
        assert_eq!(reminders.len(), 4, "reminders carry the latest failure");
    }

    #[tokio::test(start_paused = true)]
    async fn supervision_observes_reader_panics_instead_of_leaving_a_green_gateway() {
        let mut readers = tokio::task::JoinSet::new();
        readers.spawn(async { panic!("synthetic reader panic") });
        let error = crate::supervise_transports(&mut readers, std::future::pending())
            .await
            .expect_err("task failure stops gateway");
        assert!(matches!(
            error,
            crate::GatewaydError::TransportTask(dekopon_core::TaskOutcome::Panicked)
        ));
    }
    #[tokio::test(start_paused = true)]
    async fn a_changed_identity_is_terminal_instead_of_using_stale_routing_metadata() {
        let (capture, _guard) = crate::tests::capture_spans();
        let mut transport = scripted(
            [(Duration::ZERO, false); 9]
                .into_iter()
                .chain([(Duration::ZERO, true)]),
            vec![Duration::ZERO],
        );
        transport.identity = Some(TransportIdentity {
            user_id: Some("previous-bot".to_owned()),
            handle: None,
        });
        let error = transport
            .next()
            .await
            .expect_err("adapter returned a different identity");
        assert!(matches!(error, TransportError::IdentityChanged));
        assert_eq!(transport.failures, 10, "identity change is never retried");
        assert!(
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[("message", "gateway.transport.recovered")]
                )
                .is_empty()
        );
    }
}
