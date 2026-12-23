use super::*;
use crate::session::{Admit, MAILBOX_CAPACITY, RESTARTING_REPLY, STOPPED_REPLY, WALL_CLOCK_REPLY};
use tracing::instrument::WithSubscriber as _;

const FIVE_MINUTES: Duration = Duration::from_secs(5 * 60);
const TYPING: Duration = Duration::from_secs(5);

fn sent(conversation: &str, text: &str) -> InboundMessage {
    let mut inbound = message_in(conversation, text);
    inbound.liveness = Some(LivenessTarget::Local { connection: 1 });
    inbound
}

fn signing_driver() -> Arc<RecordingDriver> {
    Arc::new(RecordingDriver::default().with_status().with_typing(TYPING))
}

fn fill(runner: &SessionRunner) -> crate::session::ProbeAdmission {
    runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the only place is free")
}

fn start(
    runner: &Arc<SessionRunner>,
    route: &crate::routes::BoundRoute,
    inbound: InboundMessage,
    driver: &Arc<RecordingDriver>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(
        run_session(
            Arc::clone(runner),
            route.clone(),
            inbound,
            Arc::clone(driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    )
}

async fn finished(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the session finishes")
        .expect("the session joins");
}

async fn until(what: &str, reached: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn waits(capture: &dekopon_test_support::CaptureLayer) -> Vec<(String, u64)> {
    capture
        .events_where(
            "dekopon_gatewayd::audit",
            &[("audit.event", "gateway.place.wait")],
        )
        .iter()
        .map(|event| {
            (
                event.field("outcome").unwrap().to_owned(),
                event.field("wait.duration_ms").unwrap().parse().unwrap(),
            )
        })
        .collect()
}

async fn unused_broker(directory: &Path) -> ResolvedBroker {
    stub_broker(directory, Vec::new()).await.0
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_past_the_last_place_shows_the_working_sign_until_its_turn_answers_it() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = BlockedModel::new("done");
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let route = route(model_config());
    let running = signing_driver();
    let waiting = signing_driver();

    let first = start(&runner, &route, sent("first", "one"), &running);
    models.wait_until_entered().await;
    let second = start(&runner, &route, sent("second", "two"), &waiting);
    waiting.status_object().unwrap().wait_for_calls(1).await;
    until("typing shows beside the status", || {
        waiting.rendered().len() == 2
    })
    .await;
    let mut signs = waiting.rendered();
    signs.sort();
    assert_eq!(signs, ["status:working", "typing"]);
    assert!(running.replies().is_empty(), "the first still runs");

    models.release();
    finished(first).await;
    finished(second).await;
    assert_eq!(running.replies(), ["done"]);
    assert_eq!(waiting.replies(), ["done"]);
    let shown = waiting.rendered();
    let answered = shown
        .iter()
        .position(|call| call.starts_with("reply"))
        .unwrap();
    assert!(
        !shown[..answered].iter().any(|call| call == "status:idle"),
        "the sign never blinks off: {shown:?}"
    );
    assert_eq!(shown.last().unwrap(), "status:idle");
    let waits = waits(&capture);
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].0, "started");
}

#[tokio::test(start_paused = true)]
async fn a_message_past_the_last_waiting_place_is_told_at_once() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let models = ModelScript::forbidden();
    let runner = runner(unused_broker(directory.path()).await, models, 1);
    let route = route(model_config());
    let _held = fill(&runner);
    let (waiting, refused) = (signing_driver(), signing_driver());
    let second = start(&runner, &route, sent("second", "two"), &waiting);
    waiting.status_object().unwrap().wait_for_calls(1).await;

    let arrived = tokio::time::Instant::now();
    start(&runner, &route, sent("third", "three"), &refused)
        .await
        .unwrap();
    assert_eq!(arrived.elapsed(), Duration::ZERO);
    assert_eq!(refused.rendered().len(), 1, "{:?}", refused.rendered());
    assert_eq!(refused.replies(), [CAPACITY_REPLY]);
    assert!(waiting.replies().is_empty());
    assert_eq!(waits(&capture), [("line-full".to_owned(), 0)]);
    second.abort();
}

#[tokio::test(start_paused = true)]
async fn five_minutes_without_a_place_gives_one_sentence_and_frees_the_waiting_place() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let models = ModelScript::forbidden();
    let runner = runner(unused_broker(directory.path()).await, models, 1);
    let route = route(model_config());
    let _held = fill(&runner);
    let driver = signing_driver();
    let arrived = tokio::time::Instant::now();
    let first = start(&runner, &route, sent("second", "two"), &driver);
    tokio::task::yield_now().await;
    let joined = start(&runner, &route, sent("second", "and this"), &driver);
    joined.await.unwrap();
    first.await.unwrap();

    assert_eq!(arrived.elapsed(), FIVE_MINUTES);
    let shown = driver.rendered();
    assert_eq!(driver.replies(), [CAPACITY_REPLY], "{shown:?}");
    assert!(
        shown.iter().filter(|call| *call == "typing").count() > 50,
        "the sign is renewed while waiting: {shown:?}"
    );
    assert_eq!(shown[shown.len() - 2], "status:idle");
    let millis = u64::try_from(FIVE_MINUTES.as_millis()).unwrap();
    assert_eq!(waits(&capture), [("timed-out".to_owned(), millis)]);
    assert!(
        matches!(
            runner.gate.admit(
                &route,
                sent("third", "three"),
                crate::collection::Dispositions::new(Vec::new())
            ),
            Admit::Waiting(_)
        ),
        "the waiting place is free again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_gateway_that_does_not_reply_when_busy_ends_a_wait_silently() {
    let directory = temporary();
    let models = ModelScript::forbidden();
    let mut runner =
        Arc::into_inner(runner(unused_broker(directory.path()).await, models, 1)).unwrap();
    runner.reply_on_busy = false;
    let runner = Arc::new(runner);
    let route = route(model_config());
    let _held = fill(&runner);
    let (waiting, refused) = (signing_driver(), signing_driver());
    let second = start(&runner, &route, sent("second", "two"), &waiting);
    waiting.status_object().unwrap().wait_for_calls(1).await;
    start(&runner, &route, sent("third", "three"), &refused)
        .await
        .unwrap();
    second.await.unwrap();
    assert!(waiting.replies().is_empty());
    assert!(refused.rendered().is_empty());
    assert_eq!(waiting.rendered().last().unwrap(), "status:idle");
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_in_a_waiting_thread_share_its_place_and_one_answer() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("both")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let route = route(model_config());
    let held = fill(&runner);
    let driver = signing_driver();
    let first = start(&runner, &route, sent("second", "the question"), &driver);
    driver.status_object().unwrap().wait_for_calls(1).await;
    finished(start(
        &runner,
        &route,
        sent("second", "the correction"),
        &driver,
    ))
    .await;
    assert!(driver.replies().is_empty());

    drop(held);
    finished(first).await;
    assert_eq!(driver.replies(), ["both"]);
    assert_eq!(models.requests(), 1);
    let prompt = models.prompt(0);
    for text in ["the question", "the correction"] {
        assert!(
            prompt.iter().any(|(_, message)| message.contains(text)),
            "{prompt:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_turns_time_limit_starts_when_it_gets_its_place() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("in time")]);
    let runner = runner(broker, models, 1);
    let route = timed_route(model_config(), Duration::from_secs(60));
    let held = fill(&runner);
    let driver = signing_driver();
    let session = start(&runner, &route, sent("second", "two"), &driver);
    tokio::time::sleep(Duration::from_secs(4 * 60)).await;
    tokio::time::resume();
    drop(held);
    finished(session).await;
    assert_ne!(driver.replies(), [WALL_CLOCK_REPLY]);
    assert_eq!(driver.replies(), ["in time"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_still_saving_its_memory_has_given_up_its_place_and_only_its_thread_waits() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("one answered"),
        answer("other answered"),
        answer("two answered"),
        answer("last answered"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    runner.gate.resize(1);
    let saving = memory::hold_journal(runner.journal.as_ref().unwrap());
    let remembering = persistent_route(model_config(), window());
    let forgetful = route(model_config());
    let driver = signing_driver();

    let first = start(&runner, &remembering, sent("a", "remember one"), &driver);
    until("the first reply is posted", || driver.replies().len() == 1).await;
    finished(start(&runner, &forgetful, sent("b", "other"), &driver)).await;
    assert_eq!(driver.replies(), ["one answered", "other answered"]);
    assert!(!first.is_finished(), "the save is still held open");

    let next = sent("a", "remember two");
    finished(start(&runner, &remembering, next.clone(), &driver)).await;
    assert!(runner.gate.has_waiting(&next));
    let held = fill(&runner);
    let later = start(&runner, &forgetful, sent("c", "last"), &driver);
    runner.gate.resize(2);
    finished(later).await;
    runner.gate.resize(1);
    assert_eq!(
        driver.replies(),
        ["one answered", "other answered", "two answered"],
        "a free place does not start the next message in the saving thread"
    );
    drop(held);
    assert!(runner.gate.has_waiting(&next));
    assert_eq!(models.requests(), 3);

    saving.release();
    finished(first).await;
    assert_eq!(driver.replies().len(), 4);
    let prompt = models.prompt(3);
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "assistant" && text.contains("one answered")),
        "{prompt:?}"
    );
    assert!(prompt.last().unwrap().1.contains("remember two"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_sent_during_a_memory_save_keeps_its_arrival_time_in_the_line() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("one"), answer("two"), answer("three")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    runner.gate.resize(1);
    let saving = memory::hold_journal(runner.journal.as_ref().unwrap());
    let remembering = persistent_route(model_config(), window());
    let driver = signing_driver();
    let first = start(&runner, &remembering, sent("a", "first in a"), &driver);
    until("the first reply is posted", || driver.replies().len() == 1).await;
    runner.gate.resize(2);
    let held = [
        fill(&runner),
        runner
            .gate
            .admit_probe(("more".to_owned(), "more".to_owned()))
            .unwrap(),
    ];

    finished(start(
        &runner,
        &remembering,
        sent("a", "second in a"),
        &driver,
    ))
    .await;
    let other = signing_driver();
    let later = start(&runner, &route(model_config()), sent("b", "in b"), &other);
    other.status_object().unwrap().wait_for_calls(1).await;
    let shown = driver.rendered().len();
    saving.release();
    until("the next message in a joins the line", || {
        driver.rendered()[shown..]
            .iter()
            .any(|call| call == "status:working")
    })
    .await;
    runner.gate.resize(1);
    drop(held);
    finished(first).await;
    finished(later).await;
    assert!(models.prompt(1).last().unwrap().1.contains("second in a"));
    assert!(models.prompt(2).last().unwrap().1.contains("in b"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_whose_route_is_gone_leaves_the_line_without_a_turn() {
    let directory = temporary();
    let models = ModelScript::forbidden();
    let runner = runner(
        unused_broker(directory.path()).await,
        Arc::clone(&models),
        1,
    );
    let held = fill(&runner);
    let driver = signing_driver();
    let session = tokio::spawn(crate::session::run_session_resolving(
        Arc::clone(&runner),
        route(model_config()),
        sent("second", "two"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, None),
        |_, _| None,
    ));
    driver.status_object().unwrap().wait_for_calls(1).await;
    drop(held);
    finished(session).await;
    assert!(driver.replies().is_empty());
    assert_eq!(driver.rendered().last().unwrap(), "status:idle");
    drop(fill(&runner));
}

struct Served {
    runner: Arc<SessionRunner>,
    driver: Arc<RecordingDriver>,
    sender: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Backpressure>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<crate::ServeOutcome>,
}

impl Served {
    async fn start(directory: &Path) -> Self {
        let mut input = document(directory);
        input["transports"][0]["indicators"] = json!({"mode": "native"});
        let config = resolved(directory, &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let runner = runner(unused_broker(directory).await, ModelScript::forbidden(), 1);
        let driver = signing_driver();
        let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(
            serve(
                Arc::clone(&runner),
                Arc::new(routes),
                Arc::default(),
                Arc::new(BTreeMap::from([(
                    "dev".to_owned(),
                    Arc::clone(&driver) as Arc<dyn ChatDriver>,
                )])),
                Arc::new(vec!["stop".to_owned()]),
                receiver,
                async { stopped.await.unwrap() },
                Duration::from_secs(5),
                crate::collection::Collector::new(&[], 4),
            )
            .with_current_subscriber(),
        );
        Self {
            runner,
            driver,
            sender,
            shutdown,
            task,
        }
    }

    async fn wait_in_line(&self) {
        self.sender
            .send(TransportEvent::Message(Box::new(sent("dev", "two"))))
            .await
            .unwrap();
        self.driver.status_object().unwrap().wait_for_calls(1).await;
    }

    async fn shut_down(self) {
        self.shutdown.send(()).unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    }
}

#[tokio::test]
async fn stopping_the_gateway_tells_a_waiting_thread_once_that_it_is_restarting() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let served = Served::start(directory.path()).await;
    let _held = fill(&served.runner);
    served.wait_in_line().await;
    let driver = Arc::clone(&served.driver);
    served.shut_down().await;
    assert_eq!(driver.replies(), [RESTARTING_REPLY]);
    assert_eq!(waits(&capture)[0].0, "shutdown");
}

#[tokio::test]
async fn a_stop_while_waiting_answers_stopped_without_a_model_call() {
    let typed = TransportEvent::Message(Box::new(sent("dev", "stop")));
    let button = TransportEvent::CancelRequested(crate::transport::CancelRequest {
        transport: "dev".to_owned(),
        place: crate::transport::StopPlace::Conversation(sent("dev", "").conversation),
        subject: SUBJECT.to_owned(),
        via: CancelVia::NativeStop,
    });
    for stop in [typed, button] {
        let (capture, _subscriber) = capture_spans();
        let directory = temporary();
        let served = Served::start(directory.path()).await;
        let held = fill(&served.runner);
        served.wait_in_line().await;
        served.sender.send(stop).await.unwrap();
        until("the stop is answered", || {
            served.driver.replies() == [STOPPED_REPLY]
        })
        .await;
        until("the wait ends", || {
            waits(&capture)
                .first()
                .is_some_and(|wait| wait.0 == "stopped")
        })
        .await;
        drop(held);
        drop(fill(&served.runner));
        let driver = Arc::clone(&served.driver);
        served.shut_down().await;
        assert_eq!(driver.replies(), [STOPPED_REPLY]);
        assert_eq!(
            driver
                .rendered()
                .iter()
                .filter(|call| *call == "status:idle")
                .count(),
            1
        );
    }
}

fn admit(gate: &SessionGate, inbound: InboundMessage) -> Admit {
    gate.admit(
        &route(model_config()),
        inbound,
        crate::collection::Dispositions::new(Vec::new()),
    )
}

fn in_line(gate: &SessionGate, inbound: InboundMessage) -> crate::session::Waiting {
    match admit(gate, inbound) {
        Admit::Waiting(waiting) => waiting,
        Admit::Admitted(..)
        | Admit::Steered
        | Admit::Queued
        | Admit::Full(..)
        | Admit::Saturated(..) => panic!("every place is taken"),
    }
}

#[test]
fn every_freed_place_goes_to_the_thread_that_has_waited_longest() {
    let gate = SessionGate::new(2);
    let probe = |name: &str| gate.admit_probe((name.to_owned(), name.to_owned()));
    let running = admit(&gate, message_in("running", ""));
    assert!(matches!(running, Admit::Admitted(..)));
    let held = probe("probe").unwrap();
    let mut first = in_line(&gate, message_in("first", ""));
    let mut second = in_line(&gate, message_in("second", ""));

    drop(held);
    assert!(first.has_place());
    assert!(!second.has_place());
    assert!(probe("jumps").is_none(), "a probe cannot jump the line");
    let mut third = in_line(&gate, message_in("third", ""));
    drop(running);
    assert!(second.has_place());
    assert!(!third.has_place());
    gate.resize(3);
    assert!(third.has_place());
    drop((first, second, third));
    assert!(probe("after").is_some());
}

#[test]
fn a_wake_a_job_and_a_followed_line_take_no_waiting_place() {
    let gate = SessionGate::new(1);
    let _held = gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .unwrap();
    let mut wake = message_in("wake", "");
    wake.message_id = MessageId::Wake {
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Scheduled,
    };
    let mut job = message_in("job", "");
    job.message_id = MessageId::Job {
        origin: crate::session::JobOrigin::live(&route(model_config()), &job),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: route(model_config()).agent,
    };
    let mut follow = message_in("follow", "");
    follow.message_id = MessageId::Follow("native-id".into(), 0);
    for unattended in [wake, job, follow] {
        assert!(matches!(admit(&gate, unattended), Admit::Saturated(..)));
    }
    in_line(&gate, message_in("person", ""));
}

#[test]
fn another_thread_of_a_busy_group_dm_waits_for_its_own_place() {
    let gate = SessionGate::new(1);
    let route = persistent_route(model_config(), window());
    let admit = |inbound| {
        gate.admit(
            &route,
            inbound,
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let Admit::Admitted(running, ..) = admit(group_turn("u1", "a")) else {
        panic!("the first thread runs");
    };
    let Admit::Waiting(mut other) = admit(group_turn("u2", "b")) else {
        panic!("the only place is taken");
    };
    assert!(matches!(admit(group_turn("u2", "b")), Admit::Queued));
    assert!(!other.has_place());
    drop(running);
    assert!(other.has_place());
}

#[test]
fn a_stop_takes_only_its_senders_messages_out_of_a_waiting_thread() {
    let gate = SessionGate::new(1);
    let held = gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .unwrap();
    let mut waiting = in_line(&gate, message_from("drn:tel:number::888", "one"));
    assert!(matches!(
        admit(&gate, message_from("drn:tel:number::999", "two")),
        Admit::Queued
    ));
    let stop = |subject| gate.cancel(&cancel(subject, CancelVia::StopReply)).dropped;
    assert_eq!(stop("drn:tel:number::888").len(), 1);
    assert!(gate.has_session(&message("")));
    assert_eq!(stop("drn:tel:number::999").len(), 1);
    assert!(!gate.has_session(&message("")));
    drop(held);
    assert!(!waiting.has_place());
}

#[test]
fn a_waiting_thread_holds_a_bounded_number_of_messages() {
    let gate = SessionGate::new(1);
    let _held = gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .unwrap();
    let _waiting = in_line(&gate, message("0"));
    for index in 1..MAILBOX_CAPACITY {
        assert!(
            matches!(
                admit(&gate, message(&index.to_string())),
                Admit::Queued | Admit::Steered
            ),
            "message {index}"
        );
    }
    assert!(matches!(admit(&gate, message("over")), Admit::Full(..)));
}
