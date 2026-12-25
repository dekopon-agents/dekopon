use crate::tests::*;

#[expect(
    clippy::too_many_arguments,
    reason = "existing serving fixtures share one test setup"
)]
pub(crate) async fn serve<F>(
    runner: Arc<SessionRunner>,
    routes: Arc<RoutingTable>,
    identities: Arc<BTreeMap<String, TransportIdentity>>,
    drivers: Arc<BTreeMap<String, Arc<dyn ChatDriver>>>,
    stop_words: Arc<Vec<String>>,
    receiver: dekopon_concurrency::Receiver<TransportEvent>,
    shutdown: F,
    grace: Duration,
) -> crate::ServeOutcome
where
    F: std::future::Future<Output = ()> + Send,
{
    crate::gateway::Gateway::new(runner, routes, identities, drivers, stop_words)
        .serve(receiver, shutdown, grace)
        .await
}

pub(crate) struct Dispatcher<'a> {
    runner: &'a Arc<SessionRunner>,
    routes: &'a Arc<RoutingTable>,
    pub(crate) identities: BTreeMap<String, TransportIdentity>,
    pub(crate) drivers: BTreeMap<String, Arc<dyn ChatDriver>>,
    pub(crate) sessions: tokio::task::JoinSet<()>,
}

impl<'a> Dispatcher<'a> {
    pub(crate) fn new(runner: &'a Arc<SessionRunner>, routes: &'a Arc<RoutingTable>) -> Self {
        Self {
            runner,
            routes,
            identities: BTreeMap::new(),
            drivers: BTreeMap::new(),
            sessions: tokio::task::JoinSet::new(),
        }
    }

    pub(crate) fn with_identities(
        mut self,
        identities: BTreeMap<String, TransportIdentity>,
    ) -> Self {
        self.identities = identities;
        self
    }

    pub(crate) fn with_drivers(mut self, drivers: BTreeMap<String, Arc<dyn ChatDriver>>) -> Self {
        self.drivers = drivers;
        self
    }

    fn gateway(&self, stop_words: &[String]) -> crate::gateway::Gateway {
        crate::gateway::Gateway::new(
            Arc::clone(self.runner),
            Arc::clone(self.routes),
            Arc::new(self.identities.clone()),
            Arc::new(self.drivers.clone()),
            Arc::new(stop_words.to_vec()),
        )
    }

    pub(crate) fn press_stop(&mut self, request: &crate::transport::CancelRequest) {
        self.gateway(NO_STOP_WORDS)
            .stop_by_button(&mut self.sessions, request);
    }

    pub(crate) fn dispatch(&mut self, stop_words: &[String], message: InboundMessage) {
        self.gateway(stop_words)
            .dispatch(&mut self.sessions, message);
    }

    pub(crate) fn untagged(&self) -> usize {
        self.runner.gate.untagged_for_test()
    }

    pub(crate) fn start_untagged_after(&mut self, quiet: Duration) {
        self.gateway(NO_STOP_WORDS)
            .start_untagged(&mut self.sessions, tokio::time::Instant::now() + quiet);
    }

    pub(crate) async fn finish_sessions(&mut self) {
        while let Some(result) = self.sessions.join_next().await {
            result.expect("session completes");
        }
    }
}

pub(crate) const NO_STOP_WORDS: &[String] = &[];

pub(crate) async fn idle_routing_loop(directory: &Path) -> (Arc<SessionRunner>, Arc<RoutingTable>) {
    idle_routing_loop_from(directory, document(directory)).await
}

pub(crate) const HALTED: &str = "Halted. Anything I already did was not undone.";

pub(crate) async fn halting_routing_loop(
    directory: &Path,
) -> (Arc<SessionRunner>, Arc<RoutingTable>) {
    let mut document = document(directory);
    document["transports"][0]["indicators"] = json!({ "templates": { "stopped": HALTED } });
    idle_routing_loop_from(directory, document).await
}

pub(crate) async fn idle_routing_loop_from(
    directory: &Path,
    document: serde_json::Value,
) -> (Arc<SessionRunner>, Arc<RoutingTable>) {
    let config = resolved(directory, &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );
    let (broker, _observed) = stub_broker(directory, Vec::new()).await;
    (runner(broker, ModelScript::forbidden(), 4), routes)
}

pub(crate) fn expect_message(event: TransportEvent) -> InboundMessage {
    let TransportEvent::Message(message) = event else {
        panic!("expected a message event");
    };
    *message
}

pub(crate) async fn next_message(transport: &mut dyn ChatTransport) -> InboundMessage {
    let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
        .await
        .expect("a message arrives before the test gives up")
        .expect("a routable event");
    expect_message(event)
}

// The paused clock advances by itself when the runtime idles, so the bound is on the wall clock.
pub(crate) async fn yield_until(what: &str, mut reached: impl FnMut() -> bool) {
    let bound = std::time::Instant::now() + Duration::from_secs(60);
    while !reached() {
        assert!(
            std::time::Instant::now() < bound,
            "gave up waiting until {what}"
        );
        tokio::task::yield_now().await;
    }
}
