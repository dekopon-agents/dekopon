use super::*;
use tokio::time::{Instant, sleep, sleep_until, timeout};

type ServiceInput = Result<InboundMessage, Instant>;

struct FakeTransport {
    name: String,
    inbound: mpsc::Receiver<ServiceInput>,
    offline_until: Option<Instant>,
    driver: Arc<RecordingDriver>,
}

impl FakeTransport {
    fn new(name: &str) -> (mpsc::Sender<ServiceInput>, Self) {
        let (people, inbound) = mpsc::channel(4);
        (
            people,
            Self {
                name: name.to_owned(),
                inbound,
                offline_until: None,
                driver: Arc::new(RecordingDriver::default()),
            },
        )
    }
}

impl ChatTransport for FakeTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move { Ok(TransportIdentity::default()) })
    }

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            if self
                .offline_until
                .is_some_and(|until| Instant::now() < until)
            {
                return Err(TransportError::Closed);
            }
            self.connect().await
        })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            match self.inbound.recv().await.ok_or(TransportError::Closed)? {
                Ok(message) => Ok(TransportEvent::Message(Box::new(message))),
                Err(until) => {
                    self.offline_until = Some(until);
                    Err(TransportError::Closed)
                }
            }
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_reader_forwards_messages() {
    let (sender, transport) = FakeTransport::new("dev");
    let (routed, mut received) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let reader = tokio::spawn(crate::read_transport(Box::new(transport), routed));

    sender
        .try_send(Ok(message("first")))
        .expect("fixture accepts a message");
    assert!(matches!(
        received.recv().await,
        Some(TransportEvent::Connected { .. })
    ));
    let TransportEvent::Message(received) = received.recv().await.expect("the reader forwards it")
    else {
        panic!("the fixture sent a message event");
    };
    assert_eq!(received.text, "first");

    reader.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_stops_because_the_daemon_stopped_is_not_a_dead_transport() {
    let (sender, transport) = FakeTransport::new("dev");
    let (routed, mut received) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
    let reader = tokio::spawn(crate::read_transport(Box::new(transport), routed));

    assert!(matches!(
        received.recv().await,
        Some(TransportEvent::Connected { .. })
    ));
    drop(received);
    sender
        .try_send(Ok(message("nobody is listening")))
        .expect("fixture accepts a message");
    reader
        .await
        .expect("reader joined")
        .expect("routing shutdown is not failure");
}

#[tokio::test(flavor = "multi_thread")]
async fn losing_every_transport_ends_the_daemon_as_a_failure() {
    let directory = temporary();
    let (runner, routes) = idle_routing_loop(directory.path()).await;
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    drop(sender);

    let outcome = crate::serve(
        runner,
        routes,
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(NO_STOP_WORDS.to_vec()),
        receiver,
        std::future::pending(),
        Duration::from_secs(1),
        crate::collection::Collector::new(&[], 4),
    )
    .await;

    assert!(matches!(outcome, crate::ServeOutcome::TransportsLost));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_requested_shutdown_ends_the_daemon_successfully() {
    let directory = temporary();
    let (runner, routes) = idle_routing_loop(directory.path()).await;
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);

    let outcome = crate::serve(
        runner,
        routes,
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(NO_STOP_WORDS.to_vec()),
        receiver,
        std::future::ready(()),
        Duration::from_secs(1),
        crate::collection::Collector::new(&[], 4),
    )
    .await;

    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
}

#[tokio::test(flavor = "multi_thread")]
async fn fatal_transport_supervision_bounds_the_drain_of_a_parked_session() {
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes =
        Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("routes"));
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = runner(broker, ModelScript::new([answer("answer")]), 4);
    let driver = Arc::new(ParkedReplyDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    sender
        .send(TransportEvent::Message(Box::new(message("hello"))))
        .await
        .expect("queued");
    let mut readers = tokio::task::JoinSet::new();
    let delivering = Arc::clone(&driver);
    readers.spawn(async move {
        delivering.delivering.notified().await;
        Err(crate::TransportConnectProblem {
            transport: "failed-peer".to_owned(),
            source: TransportError::Closed,
        })
    });
    let mut terminal = Ok(());
    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        crate::serve(
            runner,
            routes,
            Arc::new(BTreeMap::new()),
            drivers,
            Arc::new(NO_STOP_WORDS.to_vec()),
            receiver,
            async {
                terminal = crate::supervise_transports(&mut readers, std::future::pending()).await;
            },
            Duration::from_millis(50),
            crate::collection::Collector::new(&[], 4),
        ),
    )
    .await
    .expect("fatal exit cannot await a parked reply forever");
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    assert!(matches!(
        terminal,
        Err(crate::GatewaydError::TransportConnect { .. })
    ));
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert!(
        driver.delivered().is_empty(),
        "aborting a drain must not replay delivery"
    );
}

struct RevokedTransport;

impl ChatTransport for RevokedTransport {
    fn name(&self) -> &str {
        "revoked"
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async { Ok(TransportIdentity::default()) })
    }

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        panic!("a revoked service cannot reconnect")
    }

    fn retryable(&self, _: &TransportError) -> bool {
        false
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async {
            Err(TransportError::Service {
                code: "gateway-close-4004".into(),
            })
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::new(RecordingDriver::default())
    }
}

async fn wait_for_reply(driver: &RecordingDriver, count: usize) {
    timeout(Duration::from_secs(61), async {
        while driver.replies().len() < count {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("message answered");
}

async fn exercise_outage(
    people: &mpsc::Sender<ServiceInput>,
    driver: &RecordingDriver,
    others: &mpsc::Sender<ServiceInput>,
    healthy: &RecordingDriver,
) {
    people.try_send(Ok(message("hello"))).expect("sent");
    wait_for_reply(driver, 1).await;
    let outage = Duration::from_secs(5 * 3600);
    let online = Instant::now() + outage;
    people.try_send(Err(online)).expect("disconnected");
    for (index, remaining) in [4 * 3600, 60].into_iter().enumerate() {
        sleep_until(online - Duration::from_secs(remaining)).await;
        let mut request = message("anyone there?");
        request.transport = "peer".into();
        others.try_send(Ok(request)).expect("sent");
        wait_for_reply(healthy, index + 1).await;
    }
    sleep_until(online).await;
    people.try_send(Ok(message("back?"))).expect("sent");
    wait_for_reply(driver, 2).await;
}

#[tokio::test(start_paused = true)]
async fn a_service_recovers_after_five_hours_while_a_peer_answers_and_a_revoked_service_stays_down()
{
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let mut config = document(directory.path());
    config["transports"].as_array_mut().unwrap().push(
        json!({"name":"peer","kind":"local","socketPath":directory.path().join("peer.sock")}),
    );
    let mut route = config["routes"][0].clone();
    route["transport"] = json!("peer");
    config["routes"].as_array_mut().unwrap().push(route);
    let config = resolved(directory.path(), &config).await;
    let routes =
        Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("routes"));
    let (broker, _observed) =
        stub_broker(directory.path(), listings(8, &["cli-probe.upper"])).await;
    let runner = runner(
        broker,
        ModelScript::new(["before", "early", "late", "after"].map(answer)),
        4,
    );
    let (people, dev) = FakeTransport::new("dev");
    let (others, peer) = FakeTransport::new("peer");
    let driver = Arc::clone(&dev.driver);
    let healthy = Arc::clone(&peer.driver);
    let drivers = Arc::new(BTreeMap::from([
        (dev.name.clone(), dev.driver()),
        (peer.name.clone(), peer.driver()),
    ]));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let mut readers = tokio::task::JoinSet::new();
    for transport in [
        Box::new(RevokedTransport) as Box<dyn ChatTransport>,
        Box::new(dev),
        Box::new(peer),
    ] {
        readers.spawn(crate::read_transport(
            Box::new(crate::transport::recovery::RecoveringTransport::new(
                transport,
            )),
            sender.clone(),
        ));
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut terminal = Ok(());
    let serving = crate::serve(
        runner,
        routes,
        Arc::new(BTreeMap::new()),
        drivers,
        Arc::new(NO_STOP_WORDS.to_vec()),
        receiver,
        async {
            terminal = crate::supervise_transports(&mut readers, async {
                stopped.await.expect("the test asks for shutdown");
            })
            .await;
        },
        Duration::from_secs(1),
        crate::collection::Collector::new(&[], 4),
    );
    let asking = async {
        exercise_outage(&people, &driver, &others, &healthy).await;
        stop.send(()).expect("still serving after the answer");
    };
    let (outcome, ()) = tokio::join!(serving, asking);
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    terminal.expect("an outage does not fail the gateway");
    assert_eq!(healthy.replies(), ["early", "late"]);
    assert_eq!(driver.replies(), ["before", "after"]);
    readers.shutdown().await;
    assert_outage_reports(&capture);
}

fn assert_outage_reports(capture: &dekopon_test_support::CaptureLayer) {
    let down = |transport| {
        capture.events_where(
            "dekopon_gatewayd",
            &[
                ("event", "gateway_transport_down"),
                ("transport", transport),
            ],
        )
    };
    assert_eq!(down("dev").len(), 60);
    let revoked = down("revoked");
    assert_eq!(revoked.len(), 61);
    assert!(
        revoked
            .iter()
            .all(|line| line.field("error.type") == Some("service")
                && line.field("error")
                    == Some("chat service returned an error: gateway-close-4004"))
    );
    let recovered = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_transport_recovered")],
    );
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].field("transport"), Some("dev"));
    let seconds: u64 = recovered[0]
        .field("downtime_secs")
        .expect("duration")
        .parse()
        .expect("seconds");
    assert!((18000..=18060).contains(&seconds));
}

#[test]
fn recovery_forwards_slack_agent_capabilities_without_rebuilding_them() {
    let inner = slack_with(
        "http://127.0.0.1:9",
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    let driver = inner.driver();
    let fetcher = inner.asset_fetcher().expect("Slack assets");
    let ownership = inner.thread_ownership().expect("Agent ownership");
    let transport = crate::transport::recovery::RecoveringTransport::new(Box::new(inner));
    assert!(Arc::ptr_eq(&driver, &transport.driver()));
    assert!(Arc::ptr_eq(
        &fetcher,
        &transport.asset_fetcher().expect("forwarded assets")
    ));
    assert!(Arc::ptr_eq(
        &ownership,
        &transport.thread_ownership().expect("forwarded ownership")
    ));
}
