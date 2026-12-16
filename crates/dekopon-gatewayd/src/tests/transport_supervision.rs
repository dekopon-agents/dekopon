use super::*;

struct FakeTransport {
    name: String,
    inbound: mpsc::UnboundedReceiver<InboundMessage>,
    driver: Arc<RecordingDriver>,
}

impl ChatTransport for FakeTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move { Ok(TransportIdentity::default()) })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            self.inbound
                .recv()
                .await
                .map(Box::new)
                .map(TransportEvent::Message)
                .ok_or(TransportError::Closed)
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_reader_forwards_messages() {
    let (sender, inbound) = mpsc::unbounded_channel();
    let transport = FakeTransport {
        name: "dev".to_owned(),
        inbound,
        driver: Arc::new(RecordingDriver::default()),
    };
    let (routed, mut received) = mpsc::channel(4);
    let reader = tokio::spawn(crate::read_transport(Box::new(transport), routed));

    sender
        .send(message("first"))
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
    let (sender, inbound) = mpsc::unbounded_channel();
    let transport = FakeTransport {
        name: "dev".to_owned(),
        inbound,
        driver: Arc::new(RecordingDriver::default()),
    };
    let (routed, mut received) = mpsc::channel(1);
    let reader = tokio::spawn(crate::read_transport(Box::new(transport), routed));

    assert!(matches!(
        received.recv().await,
        Some(TransportEvent::Connected { .. })
    ));
    drop(received);
    sender
        .send(message("nobody is listening"))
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
    let (sender, receiver) = mpsc::channel(4);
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
    let (_sender, receiver) = mpsc::channel(4);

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
    let (sender, receiver) = mpsc::channel(4);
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

#[tokio::test]
async fn a_service_that_gives_up_leaves_the_others_answering() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes =
        Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("routes"));
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = runner(broker, ModelScript::new([answer("still here")]), 4);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (people, inbound) = mpsc::unbounded_channel();
    let healthy = FakeTransport {
        name: "dev".to_owned(),
        inbound,
        driver: Arc::clone(&driver),
    };
    let (sender, receiver) = mpsc::channel(4);
    let mut readers = tokio::task::JoinSet::new();
    for transport in [
        Box::new(RevokedTransport) as Box<dyn ChatTransport>,
        Box::new(healthy),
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
        let down = [
            ("event", "gateway_transport_down"),
            ("transport", "revoked"),
            ("error.type", "service"),
            (
                "error",
                "chat service returned an error: gateway-close-4004",
            ),
        ];
        while capture.events_where("dekopon_gatewayd", &down).is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        people.send(message("anyone there?")).expect("sent");
        while driver.replies().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.send(()).expect("still serving after the answer");
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(serving, asking)
    })
    .await
    .expect("the healthy service answers");
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    terminal.expect("a service that gave up does not fail the gateway");
    assert_eq!(driver.replies(), ["still here"]);
    readers.shutdown().await;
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
