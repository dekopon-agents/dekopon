use super::*;
use tokio::time::{Instant, sleep, sleep_until, timeout};

pub(super) type ServiceInput = Result<TransportEvent, Instant>;

pub(super) struct FakeTransport {
    name: String,
    inbound: mpsc::Receiver<ServiceInput>,
    offline_until: Option<Instant>,
    failures_left: u32,
    pub(super) driver: Arc<RecordingDriver>,
}

impl FakeTransport {
    pub(super) fn new(name: &str) -> (mpsc::Sender<ServiceInput>, Self) {
        let (people, inbound) = mpsc::channel(4);
        (
            people,
            Self {
                name: name.to_owned(),
                inbound,
                offline_until: None,
                failures_left: 0,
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
        Box::pin(async move {
            if self.failures_left > 0 {
                self.failures_left -= 1;
                return Err(TransportError::Closed);
            }
            Ok(TransportIdentity::default())
        })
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
                Ok(event) => Ok(event),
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
async fn a_reader_that_stops_because_the_daemon_stopped_is_not_a_dead_transport() {
    let (sender, transport) = FakeTransport::new("dev");
    let (routed, mut received) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
    let reader = tokio::spawn(crate::read_transport(
        Box::new(transport),
        routed,
        crate::StartRefusal::StopsGateway,
    ));

    assert!(matches!(
        received.recv().await,
        Some(TransportEvent::Connected { .. })
    ));
    drop(received);
    sender
        .try_send(Ok(TransportEvent::Message(Box::new(message(
            "nobody is listening",
        )))))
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
    )
    .await;

    assert!(matches!(outcome, crate::ServeOutcome::TransportsLost));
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
    people
        .try_send(Ok(TransportEvent::Message(Box::new(message("hello")))))
        .expect("sent");
    wait_for_reply(driver, 1).await;
    let outage = Duration::from_secs(5 * 3600);
    let online = Instant::now() + outage;
    people.try_send(Err(online)).expect("disconnected");
    for (index, remaining) in [4 * 3600, 60].into_iter().enumerate() {
        sleep_until(online - Duration::from_secs(remaining)).await;
        others.try_send(to_peer("anyone there?")).expect("sent");
        wait_for_reply(healthy, index + 1).await;
    }
    sleep_until(online).await;
    people
        .try_send(Ok(TransportEvent::Message(Box::new(message("back?")))))
        .expect("sent");
    wait_for_reply(driver, 2).await;
}

async fn serve_while(
    transports: Vec<Box<dyn ChatTransport>>,
    answers: &[&str],
    asking: impl Future<Output = ()>,
) {
    let directory = temporary();
    let mut config = document(directory.path());
    config["transports"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"peer","kind":"fauxlack","server":"acme","bot":"upeer"}));
    config["routes"]["/fauxlack/peer/dm"] = config["routes"]["/fauxlack/dev/dm"].clone();
    let config = resolved(directory.path(), &config).await;
    let routes =
        Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("routes"));
    let (broker, _observed) =
        stub_broker(directory.path(), listings(8, &["cli-probe.upper"])).await;
    let runner = runner(
        broker,
        ModelScript::new(answers.iter().copied().map(answer)),
        4,
    );
    let drivers = Arc::new(
        transports
            .iter()
            .map(|transport| (transport.name().to_owned(), transport.driver()))
            .collect::<BTreeMap<_, _>>(),
    );
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let refusal = crate::StartRefusal::for_services(transports.len());
    let mut readers = tokio::task::JoinSet::new();
    for transport in transports {
        readers.spawn(crate::read_transport(
            Box::new(crate::transport::recovery::RecoveringTransport::new(
                transport,
            )),
            sender.clone(),
            refusal,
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
    );
    let asking = async {
        asking.await;
        stop.send(()).expect("still serving after the answer");
    };
    let (outcome, ()) = tokio::join!(serving, asking);
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    terminal.expect("one service's trouble does not fail the gateway");
    readers.shutdown().await;
}

fn to_peer(text: &str) -> ServiceInput {
    let mut request = message(text);
    request.transport = "peer".into();
    Ok(TransportEvent::Message(Box::new(request)))
}

#[tokio::test(start_paused = true)]
async fn a_service_recovers_after_five_hours_while_a_peer_answers_and_a_revoked_service_stays_down()
{
    let (capture, _guard) = capture_spans();
    let (people, dev) = FakeTransport::new("dev");
    let (others, peer) = FakeTransport::new("peer");
    let driver = Arc::clone(&dev.driver);
    let healthy = Arc::clone(&peer.driver);
    serve_while(
        vec![Box::new(RevokedTransport), Box::new(dev), Box::new(peer)],
        &["before", "early", "late", "after"],
        exercise_outage(&people, &driver, &others, &healthy),
    )
    .await;
    assert_eq!(healthy.replies(), ["early", "late"]);
    assert_eq!(driver.replies(), ["before", "after"]);
    assert_outage_reports(&capture);
}

#[tokio::test]
async fn a_refused_login_stops_the_only_service_even_if_the_body_stalls() {
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    for transport in [
        Box::new(discord(&base)) as Box<dyn ChatTransport>,
        Box::new(telegram(&base)),
    ] {
        let (sender, _events) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
        let mut readers = tokio::task::JoinSet::new();
        readers.spawn(crate::read_transport(
            Box::new(crate::transport::recovery::RecoveringTransport::new(
                transport,
            )),
            sender,
            crate::StartRefusal::for_services(1),
        ));
        let error = timeout(Duration::from_secs(35), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_http_request_parts(&mut stream).await.unwrap();
            step_clock(Duration::from_millis(29_500)).await;
            stream
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 100\r\n\r\n{")
                .await
                .unwrap();
            crate::supervise_transports(&mut readers, std::future::pending()).await
        })
        .await
        .expect("a stalled body cannot hide a known refusal")
        .expect_err("the only service failed");
        let crate::GatewaydError::TransportConnect { problems } = &error else {
            panic!("expected a startup refusal: {error:?}");
        };
        assert_eq!(problems.len(), 1);
        assert!(matches!(
            problems[0].source,
            TransportError::LoginRefused {
                status: 401,
                service_code: None
            }
        ));
        assert!(error.to_string().contains("HTTP 401"));
    }
}

#[tokio::test]
async fn a_temporary_login_failure_retries_and_connects() {
    let socket = spawn_discord_socket_mock(vec![], None);
    let gateway = discord_handler(socket.url);
    let bot = telegram_handler(vec![]);
    let first = Mutex::new(BTreeSet::new());
    let http = spawn_raw_http_mock(move |path| {
        if first.lock().insert(path.to_owned()) {
            return (503, "text/plain", b"temporarily unavailable".to_vec());
        }
        let body = if path.ends_with("/getMe") {
            bot(path, "")
        } else {
            gateway(path, "")
        };
        (200, "application/json", body.to_string().into_bytes())
    });
    for transport in [
        Box::new(discord(&http.base)) as Box<dyn ChatTransport>,
        Box::new(telegram(&http.base)),
    ] {
        let mut reader = crate::transport::recovery::RecoveringTransport::new(transport);
        timeout(Duration::from_secs(5), reader.connect())
            .await
            .unwrap()
            .expect("second login succeeds");
    }
    let calls = http.calls();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0].0, calls[1].0);
    assert_eq!(calls[2].0, calls[3].0);
}

#[tokio::test]
async fn a_service_refused_at_start_stays_down_while_a_healthy_one_answers() {
    let (capture, _guard) = capture_spans();
    let http = spawn_http_mock(|_, _| json!({"ok": false, "error": "invalid_auth"}));
    let discovery = spawn_raw_http_mock(|_| {
        (
            403,
            "application/json",
            br#"{"code":12345,"message":"private detail"}"#.to_vec(),
        )
    });
    let bot = spawn_raw_http_mock(|_| (404, "text/plain", b"private detail".to_vec()));
    let (others, peer) = FakeTransport::new("peer");
    let healthy = Arc::clone(&peer.driver);
    let down =
        || capture.events_where("dekopon_gatewayd", &[("message", "gateway.transport.down")]);
    serve_while(
        vec![
            Box::new(slack(&http.base)),
            Box::new(discord(&discovery.base)),
            Box::new(telegram(&bot.base)),
            Box::new(peer),
        ],
        &["still here"],
        async {
            timeout(Duration::from_secs(10), async {
                while down().len() < 3 {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the refusal is reported");
            others.try_send(to_peer("anyone there?")).expect("sent");
            wait_for_reply(&healthy, 1).await;
        },
    )
    .await;
    assert_eq!(healthy.replies(), ["still here"]);
    let down = down();
    assert_eq!(down.len(), 3);
    for (name, reason) in [
        (
            "workspace-slack",
            "chat service returned an error: invalid_auth",
        ),
        (
            "community-discord",
            "chat service refused login (HTTP 403, service code 12345)",
        ),
        ("tg", "chat service refused login (HTTP 404)"),
    ] {
        assert!(
            down.iter()
                .any(|event| event.field("transport") == Some(name)
                    && event.field("error") == Some(reason)),
            "{name}"
        );
    }
    assert!(!capture.text().contains("private detail"));
    assert_eq!(http.calls().len(), 1);
    assert_eq!(discovery.calls().len(), 1);
    assert_eq!(bot.calls().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_service_that_connects_after_eleven_failures_serves_beside_a_healthy_one() {
    let (capture, _guard) = capture_spans();
    let (people, mut dev) = FakeTransport::new("dev");
    dev.failures_left = 11;
    let (others, peer) = FakeTransport::new("peer");
    let driver = Arc::clone(&dev.driver);
    let healthy = Arc::clone(&peer.driver);
    serve_while(
        vec![Box::new(dev), Box::new(peer)],
        &["meanwhile", "at last"],
        async {
            others.try_send(to_peer("anyone there?")).expect("sent");
            wait_for_reply(&healthy, 1).await;
            sleep(Duration::from_secs(330)).await;
            people
                .try_send(Ok(TransportEvent::Message(Box::new(message("and you?")))))
                .expect("sent");
            wait_for_reply(&driver, 1).await;
        },
    )
    .await;
    assert_eq!(healthy.replies(), ["meanwhile"]);
    assert_eq!(driver.replies(), ["at last"]);
    for event in ["gateway.transport.down", "gateway.transport.recovered"] {
        let lines = capture.events_where(
            "dekopon_gatewayd",
            &[("message", event), ("transport", "dev")],
        );
        assert_eq!(lines.len(), 1, "{event}");
    }
}

fn assert_outage_reports(capture: &dekopon_test_support::CaptureLayer) {
    let down = |transport| {
        capture.events_where(
            "dekopon_gatewayd",
            &[
                ("message", "gateway.transport.down"),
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
        &[("message", "gateway.transport.recovered")],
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
    let inner = slack("http://127.0.0.1:9");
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

#[tokio::test(start_paused = true)]
async fn gateway_inbound_waits_follow_each_message_receipt() {
    use crate::tests::{attribute, exporting_provider};
    use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
    use tokio::time::{Duration, timeout};
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;
    use tracing_subscriber::prelude::*;

    drop(dekopon_concurrency::report());
    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("inbound")))
        .set_default();
    let queue = "gateway.inbound";
    let (sender, mut inbound) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
    let (people, transport) = FakeTransport::new("dev");
    for (text, event) in [
        ("first", TransportEvent::Message as fn(_) -> _),
        ("second", TransportEvent::LateForward),
    ] {
        let mut post = message(text);
        post.receive_span = crate::transport::receive_span(post.transport_kind);
        people.send(Ok(event(Box::new(post)))).await.unwrap();
    }
    let mut reader = std::pin::pin!(crate::read_transport(
        Box::new(transport),
        sender,
        crate::StartRefusal::StopsGateway
    ));
    let hold = Duration::from_millis(10);
    assert!(timeout(hold, &mut reader).await.is_err());
    assert!(matches!(
        inbound.try_recv(),
        Ok(TransportEvent::Connected { .. })
    ));
    assert!(timeout(hold, &mut reader).await.is_err());
    let first = crate::tests::expect_message(inbound.try_recv().unwrap());
    assert_eq!(first.text, "first");
    assert!(first.assets.is_empty());
    let progress = futures_util::poll!(&mut reader);
    let TransportEvent::LateForward(second) = inbound.try_recv().unwrap() else {
        panic!("late forward")
    };
    assert_eq!(second.text, "second");
    if progress.is_pending() {
        assert!(futures_util::poll!(&mut reader).is_pending());
    }
    assert!(inbound.is_empty());

    let spans = exported.0.lock();
    let waits: Vec<_> = spans
        .iter()
        .filter(|span| {
            span.name == "sync.wait" && attribute(span, "sync.name").as_deref() == Some(queue)
        })
        .collect();
    assert_eq!(waits.len(), 2);
    assert_ne!(
        waits[0].span_context.trace_id(),
        waits[1].span_context.trace_id()
    );
    for (wait, message) in waits.into_iter().zip([&first, &second]) {
        let context = message.receive_span.context();
        let receipt = context.span();
        let receipt = receipt.span_context();
        assert_eq!(wait.parent_span_id, receipt.span_id(), "{queue}");
        assert_eq!(wait.span_context.trace_id(), receipt.trace_id());
        assert!(
            attribute(wait, "sync.site")
                .unwrap()
                .contains("dekopon-gatewayd/src/lib.rs:")
        );
        assert_eq!(attribute(wait, "sync.outcome").as_deref(), Some("acquired"));
    }
}
