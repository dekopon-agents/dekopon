use super::*;
use crate::session::{Admit, MAILBOX_CAPACITY, RESTARTING_REPLY, STOPPED_REPLY, WALL_CLOCK_REPLY};
use dekopon_agent::{BudgetLimit, CancelSource};
use dekopon_test_support::DriverCall;
use tracing::instrument::WithSubscriber as _;

const FIVE_MINUTES: Duration = Duration::from_secs(5 * 60);
const OTHER: &str = "drn:tel:number::999";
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

fn saved_before_a_restart(
    mut inbound: InboundMessage,
) -> (InboundMessage, crate::restart::Restart) {
    use crate::{restart, store};
    let key = store::ConversationKey::of(
        &inbound.transport.parse().expect("a transport id"),
        &inbound.conversation,
    );
    let row = store::MessageRow {
        id: store::SavedId::default(),
        saved_at_ms: 0,
        frame: "{}".to_owned(),
        received_in: None,
    };
    let (mut resume, restart) = restart::Resume::new(restart::Intake::default(), vec![(key, row)]);
    let saved = resume
        .saved(&inbound.transport)
        .pop_front()
        .expect("one saved message");
    inbound.originals = vec![saved.open(inbound.transport_kind).0];
    (inbound, restart)
}

#[tokio::test(start_paused = true)]
async fn a_saved_message_waits_past_the_limit_and_takes_no_waiting_place() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("to the saved one"), answer("to the new one")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let route = route(model_config());
    let held = fill(&runner);
    let driver = signing_driver();
    let (waiting, _restart) = saved_before_a_restart(sent("second", "saved"));
    let first = start(&runner, &route, waiting.clone(), &driver);
    until("the saved message waits", || {
        runner.gate.waits_in_line(&waiting)
    })
    .await;
    let joined = start(&runner, &route, sent("second", "and this"), &driver);
    finished(joined).await;
    tokio::time::sleep(3 * FIVE_MINUTES).await;
    assert!(runner.gate.waits_in_line(&waiting));
    assert!(driver.replies().is_empty());

    let new = sent("third", "new");
    let asking = signing_driver();
    let third = start(&runner, &route, new.clone(), &asking);
    until("a new message still finds a waiting place", || {
        runner.gate.waits_in_line(&new)
    })
    .await;
    tokio::time::resume();
    drop(held);
    finished(first).await;
    finished(third).await;
    assert_eq!(driver.replies(), ["to the saved one"]);
    assert_eq!(asking.replies(), ["to the new one"]);
    assert!(models.prompt(0).last().unwrap().1.contains("and this"));
}

#[tokio::test]
async fn closing_the_line_tells_nobody_to_send_a_saved_message_again() {
    let directory = temporary();
    let models = ModelScript::forbidden();
    let runner = runner(unused_broker(directory.path()).await, models, 1);
    let _held = fill(&runner);
    let driver = signing_driver();
    let (waiting, _restart) = saved_before_a_restart(sent("second", "saved"));
    let session = start(&runner, &route(model_config()), waiting, &driver);
    driver.status_object().unwrap().wait_for_calls(1).await;
    runner.gate.close_line();
    finished(session).await;
    assert!(driver.replies().is_empty());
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
    let second = start(&runner, &remembering, next.clone(), &driver);
    until("the next message waits", || runner.gate.has_waiting(&next)).await;
    let held = fill(&runner);
    runner.gate.resize(2);
    finished(start(&runner, &forgetful, sent("c", "last"), &driver)).await;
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
    finished(second).await;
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

    let asking = signing_driver();
    let second = start(&runner, &remembering, sent("a", "second in a"), &asking);
    asking.status_object().unwrap().wait_for_calls(1).await;
    let other = signing_driver();
    let later = start(&runner, &route(model_config()), sent("b", "in b"), &other);
    other.status_object().unwrap().wait_for_calls(1).await;
    saving.release();
    finished(first).await;
    runner.gate.resize(1);
    drop(held);
    finished(second).await;
    finished(later).await;
    assert!(models.prompt(1).last().unwrap().1.contains("second in a"));
    assert!(models.prompt(2).last().unwrap().1.contains("in b"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_whose_route_is_gone_leaves_the_line_without_a_turn() {
    let (capture, _subscriber) = capture_spans();
    let directory = temporary();
    let models = ModelScript::forbidden();
    let runner = runner(
        unused_broker(directory.path()).await,
        Arc::clone(&models),
        1,
    );
    let held = fill(&runner);
    let driver = signing_driver();
    let session = tokio::spawn(
        crate::session::run_session_resolving(
            Arc::clone(&runner),
            route(model_config()),
            sent("second", "two"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, None),
            |_, _| None,
        )
        .with_current_subscriber(),
    );
    driver.status_object().unwrap().wait_for_calls(1).await;
    drop(held);
    finished(session).await;
    assert!(driver.replies().is_empty());
    assert_eq!(driver.rendered().last().unwrap(), "status:idle");
    assert_eq!(waits(&capture)[0].0, "route-lost");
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

    async fn wait_in_line(&self, waiting: InboundMessage) {
        self.sender
            .send(TransportEvent::Message(Box::new(waiting)))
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
    served.wait_in_line(sent("dev", "two")).await;
    let driver = Arc::clone(&served.driver);
    served.shut_down().await;
    assert_eq!(driver.replies(), [RESTARTING_REPLY]);
    assert_eq!(waits(&capture)[0].0, "shutdown");
}

#[tokio::test]
async fn a_stop_while_waiting_answers_stopped_without_a_model_call() {
    let typed = || TransportEvent::Message(Box::new(sent("dev", "stop")));
    let button = || {
        TransportEvent::CancelRequested(crate::transport::CancelRequest {
            transport: "dev".to_owned(),
            place: crate::transport::StopPlace::Conversation(sent("dev", "").conversation),
            subject: SUBJECT.to_owned(),
            via: CancelVia::NativeStop,
        })
    };
    let mut choice = sent("dev", "Deploy it");
    choice.message_id = MessageId::QuestionAnswer("native-id".into());
    let asked = sent("dev", "two");
    for (waiting, stop) in [
        (asked.clone(), typed()),
        (asked, button()),
        (choice.clone(), typed()),
        (choice, button()),
    ] {
        let (capture, _subscriber) = capture_spans();
        let directory = temporary();
        let served = Served::start(directory.path()).await;
        let held = fill(&served.runner);
        served.wait_in_line(waiting).await;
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
fn a_stop_takes_out_a_waiting_choice_or_reaction_and_leaves_a_job_notice() {
    let mut choice = message("Deploy it");
    choice.message_id = MessageId::QuestionAnswer("native-id".into());
    let mut reaction = message("");
    reaction.trigger_instructions = Some(crate::transport::slack::SlackTrigger::ThumbsUp(
        route(model_config()).agent,
    ));
    for waiting in [choice, reaction] {
        let gate = SessionGate::new(1);
        let _held = gate
            .admit_probe(("probe".to_owned(), "probe".to_owned()))
            .unwrap();
        let _line = in_line(&gate, waiting);
        assert!(
            gate.cancel(&cancel(OTHER, CancelVia::StopReply))
                .dropped
                .is_empty()
        );
        assert_eq!(
            gate.cancel(&cancel(SUBJECT, CancelVia::StopReply))
                .dropped
                .len(),
            1
        );
        assert!(!gate.has_session(&message("")));
    }

    let gate = SessionGate::new(1);
    let running = admit(&gate, message("go"));
    assert!(matches!(running, Admit::Admitted(..)));
    assert!(matches!(
        admit(&gate, jobs_e2e::notice_for(&message(""), 1)),
        Admit::Steered | Admit::Queued
    ));
    assert!(
        gate.cancel(&cancel(SUBJECT, CancelVia::StopReply))
            .dropped
            .is_empty()
    );
}

#[test]
fn a_job_notice_alone_does_not_keep_a_stopped_threads_waiting_place() {
    let gate = SessionGate::new(1);
    let _held = gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .unwrap();
    let _line = in_line(&gate, message("two"));
    assert!(matches!(
        admit(&gate, jobs_e2e::notice_for(&message(""), 1)),
        Admit::Queued
    ));
    assert_eq!(
        gate.cancel(&cancel(SUBJECT, CancelVia::StopReply))
            .dropped
            .len(),
        1
    );
    assert!(!gate.has_session(&message("")));
    in_line(&gate, message_in("next", ""));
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

#[tokio::test(flavor = "multi_thread")]
async fn a_message_in_a_saving_thread_holds_the_only_waiting_place_from_its_arrival() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("one"), answer("two")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    runner.gate.resize(1);
    let saving = memory::hold_journal(runner.journal.as_ref().unwrap());
    let remembering = persistent_route(model_config(), window());
    let driver = signing_driver();
    let first = start(&runner, &remembering, sent("a", "first"), &driver);
    until("the first reply is posted", || driver.replies().len() == 1).await;
    let held = fill(&runner);

    let (asking, refused) = (signing_driver(), signing_driver());
    let second = start(&runner, &remembering, sent("a", "second"), &asking);
    asking.status_object().unwrap().wait_for_calls(1).await;
    finished(start(
        &runner,
        &route(model_config()),
        sent("c", "third"),
        &refused,
    ))
    .await;
    assert_eq!(refused.replies(), [CAPACITY_REPLY]);

    saving.release();
    finished(first).await;
    assert!(asking.replies().is_empty());
    drop(held);
    finished(second).await;
    assert_eq!(asking.replies(), ["two"]);
}

fn asked(from: &InboundMessage) -> InboundMessage {
    asked_until(from, CancelSignal::never())
}

fn asked_until(from: &InboundMessage, ended: CancelSignal) -> InboundMessage {
    crate::wake::Anchor::for_job(from, &journal_route())
        .unwrap()
        .question_inbound(
            dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1),
            "which release?".to_owned(),
            None,
            ended,
        )
}

async fn wait_with_a_question(
    question: InboundMessage,
    while_waiting: impl FnOnce(),
) -> (Vec<String>, Arc<ModelScript>) {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("one"), answer("the May one")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    runner.gate.resize(1);
    let saving = memory::hold_journal(runner.journal.as_ref().unwrap());
    let remembering = persistent_route(model_config(), window());
    let driver = signing_driver();
    let first = start(&runner, &remembering, sent("a", "first"), &driver);
    until("the first reply is posted", || driver.replies().len() == 1).await;
    let held = fill(&runner);

    let (landed, place) = tokio::sync::oneshot::channel();
    tokio::spawn(
        crate::session::run_session_serving(
            Arc::clone(&runner),
            remembering.clone(),
            question.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (
                crate::session::Serving {
                    digest: Default::default(),
                    calls: None,
                },
                Some(crate::session::Asker::Subagent(landed)),
                None,
            ),
            |_, _| None,
        )
        .with_current_subscriber(),
    )
    .await
    .unwrap();
    assert_eq!(place.await, Ok(crate::jobs::Landed::NextTurn));

    saving.release();
    until("the question waits in line", || {
        runner.gate.waits_in_line(&question)
    })
    .await;
    assert!(!first.is_finished());
    assert_eq!(models.requests(), 1);
    while_waiting();
    drop(held);
    finished(first).await;
    (driver.replies(), models)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagents_question_sent_during_its_threads_save_runs_when_a_place_frees() {
    let (replies, models) = wait_with_a_question(asked(&sent("a", "")), || {}).await;
    assert_eq!(replies, ["one", "the May one"]);
    assert!(
        models
            .prompt(1)
            .last()
            .unwrap()
            .1
            .contains("which release?")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_whose_subagent_ends_while_it_waits_starts_no_turn() {
    let (capture, _subscriber) = capture_spans();
    let (end, ended) = CancelSignal::pair();
    let question = asked_until(&sent("a", ""), ended);
    let (replies, models) = wait_with_a_question(question, || end.cancel()).await;
    assert_eq!(replies, ["one"]);
    assert_eq!(models.requests(), 1);
    assert_eq!(waits(&capture).last().unwrap().0, "stopped");
}

#[test]
fn a_subagent_hears_at_once_that_its_parents_thread_is_waiting() {
    let gate = SessionGate::new(1);
    let _held = gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .unwrap();
    let person = message_in("a", "");
    let waiting = in_line(&gate, person.clone());
    assert!(matches!(admit(&gate, asked(&person)), Admit::Saturated(..)));
    drop(waiting);
    assert!(!gate.has_waiting(&person));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_stopped_by_its_time_limit_gives_up_its_place_before_its_memory_is_saved() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = BlockedModel::new("never sent");
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    runner.gate.resize(1);
    let remembering = persistent_route(model_config(), window());
    let driver = signing_driver();
    let session = start(&runner, &remembering, sent("a", "one"), &driver);
    models.wait_until_entered().await;
    let saving = memory::hold_journal(runner.journal.as_ref().unwrap());
    let mut next = in_line(&runner.gate, message_in("b", ""));
    assert!(!next.has_place());
    let key = ("dev".to_owned(), message_in("a", "").conversation.key());
    assert!(runner.gate.cancel_for_test(
        &key,
        CancelSource::Budget {
            limit: BudgetLimit::WallClock
        }
    ));
    models.release();
    until("the stop line is posted", || driver.replies().len() == 1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !next.has_place() {
        assert!(tokio::time::Instant::now() < deadline, "the place is free");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!session.is_finished(), "the save is still held open");
    saving.release();
    finished(session).await;
}

fn shared_history(threads: [&str; 2]) -> (crate::routes::BoundRoute, [InboundMessage; 2]) {
    let mut window = window();
    window.level = crate::config::MemoryLevel::Channel;
    let route = persistent_route(model_config(), window);
    let inbound = threads.map(|thread| {
        let mut inbound = group_turn("u1", thread);
        inbound.assets.clear();
        inbound.liveness = Some(LivenessTarget::Local { connection: 1 });
        inbound
    });
    (route, inbound)
}

#[tokio::test(start_paused = true)]
async fn each_thread_of_a_group_dm_with_one_history_is_signed_and_told() {
    let directory = temporary();
    let runner = runner(
        unused_broker(directory.path()).await,
        ModelScript::forbidden(),
        2,
    );
    let _held = [
        fill(&runner),
        runner
            .gate
            .admit_probe(("more".to_owned(), "more".to_owned()))
            .unwrap(),
    ];
    let (route, waiting) = shared_history(["a", "b"]);
    let drivers = [signing_driver(), signing_driver()];
    let mut sessions = Vec::new();
    for (inbound, driver) in waiting.into_iter().zip(&drivers) {
        sessions.push(start(&runner, &route, inbound, driver));
        driver.status_object().unwrap().wait_for_calls(1).await;
    }
    for session in sessions {
        session.await.unwrap();
    }
    for driver in drivers {
        assert_eq!(driver.replies(), [CAPACITY_REPLY]);
    }
}

#[test]
fn waiting_threads_that_share_a_history_get_their_places_one_after_the_other() {
    let gate = SessionGate::new(2);
    let probe = |name: &str| {
        gate.admit_probe((name.to_owned(), name.to_owned()))
            .unwrap()
    };
    let held = [probe("one"), probe("two")];
    let (route, waiting) = shared_history(["a", "b"]);
    let [mut first, mut second] = waiting.map(|inbound| {
        let admitted = gate.admit(
            &route,
            inbound,
            crate::collection::Dispositions::new(Vec::new()),
        );
        let Admit::Waiting(waiting) = admitted else {
            panic!("every place is taken");
        };
        waiting
    });
    drop(held);
    assert!(first.has_place());
    assert!(!second.has_place(), "the first is about to use the history");
    drop(first);
    assert!(second.has_place());
}

fn classic_driver() -> Arc<RecordingDriver> {
    Arc::new(
        RecordingDriver::default()
            .with_progress(4096, Duration::ZERO)
            .with_reaction()
            .with_cancel_button(),
    )
}

fn classic_route() -> crate::routes::BoundRoute {
    let mut route = route(model_config());
    for resolved in route.indicators.values_mut() {
        *resolved = Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                working: WorkingReaction::On,
                ..resolved.settings
            },
            ..ResolvedLiveness::default()
        });
    }
    route
}

fn posts(driver: &RecordingDriver) -> Vec<bool> {
    driver
        .calls()
        .into_iter()
        .filter_map(|call| {
            if let DriverCall::Progress(ProgressCall::Post { cancel, .. }) = call {
                Some(cancel)
            } else {
                None
            }
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_without_a_status_shows_a_message_with_stop_that_the_answer_replaces() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let runner = runner(broker, ModelScript::new([answer("done")]), 1);
    let held = fill(&runner);
    let driver = classic_driver();
    let session = start(&runner, &classic_route(), sent("second", "two"), &driver);
    until("the waiting message is posted", || posts(&driver) == [true]).await;
    drop(held);
    finished(session).await;
    assert_eq!(posts(&driver), [true], "the turn posts no second one");
    let mut ended = driver.replies();
    for call in driver.calls() {
        if let DriverCall::Progress(ProgressCall::Finalize { text, .. }) = call {
            ended.push(text);
        } else if let DriverCall::Progress(ProgressCall::Delete { message }) = call {
            panic!("{message} is deleted");
        }
    }
    assert_eq!(ended, ["done"]);
}

#[tokio::test(start_paused = true)]
async fn the_waiting_message_is_deleted_when_no_place_frees() {
    let directory = temporary();
    let runner = runner(
        unused_broker(directory.path()).await,
        ModelScript::forbidden(),
        1,
    );
    let _held = fill(&runner);
    let driver = classic_driver();
    start(&runner, &classic_route(), sent("second", "two"), &driver)
        .await
        .unwrap();
    assert_eq!(posts(&driver), [true]);
    let deleted = driver
        .calls()
        .iter()
        .any(|call| matches!(call, DriverCall::Progress(ProgressCall::Delete { .. })));
    assert!(deleted, "{:?}", driver.rendered());
    assert_eq!(driver.replies(), [CAPACITY_REPLY]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sign_on_a_message_its_sender_stopped_comes_down_when_another_sender_is_answered() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let runner = runner(broker, ModelScript::new([answer("done")]), 1);
    let held = fill(&runner);
    let driver = classic_driver();
    let route = classic_route();
    let first = start(&runner, &route, sent("second", "one"), &driver);
    until("the sign is up", || posts(&driver).len() == 1).await;
    let mut other = sent("second", "two");
    other.subject = message_from(OTHER, "").subject;
    other.liveness = Some(LivenessTarget::Local { connection: 2 });
    finished(start(&runner, &route, other, &driver)).await;
    let mut request = cancel(SUBJECT, CancelVia::StopReply);
    request.place = crate::transport::StopPlace::Conversation(sent("second", "").conversation);
    assert_eq!(runner.gate.cancel(&request).dropped.len(), 1);
    drop(held);
    finished(first).await;
    let mut reacted = BTreeMap::new();
    for call in driver.calls() {
        if let DriverCall::Reaction { target, present } = call {
            reacted.insert(target, present);
        }
    }
    assert_eq!(
        reacted,
        BTreeMap::from([("local:1".to_owned(), false), ("local:2".to_owned(), false)])
    );
}

#[tokio::test]
async fn refused_and_stopped_people_are_told_while_an_earlier_reply_is_still_being_sent() {
    let directory = temporary();
    let (runner, routes) = idle_routing_loop(directory.path()).await;
    runner.gate.resize(1);
    let _held = fill(&runner);
    let driver = Arc::new(ParkedReplyDriver::default());
    let drivers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
    let stop_words = ["stop".to_owned()];
    dispatcher.dispatch(&stop_words, message_in("second", "two"));
    for (conversation, text) in [("third", "three"), ("fourth", "four"), ("second", "stop")] {
        dispatcher.dispatch(&stop_words, message_in(conversation, text));
        tokio::time::timeout(Duration::from_secs(5), driver.delivering.notified())
            .await
            .unwrap_or_else(|_| panic!("{conversation} is answered"));
    }
    driver.release.notify_waiters();
    while dispatcher.sessions.join_next().await.is_some() {}
    assert_eq!(
        driver.delivered(),
        [CAPACITY_REPLY, CAPACITY_REPLY, STOPPED_REPLY]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_stop_in_a_fresh_slack_thread_reaches_the_request_that_waits() {
    const ROOT: &str = "1700000000.000001";
    for experience in [SlackExperience::Classic, SlackExperience::Agent] {
        let fixture = SlackFollowFixture::new().await;
        let generation = crate::gateway::CurrentGeneration::boot(
            Arc::clone(&fixture.routes),
            Arc::new(vec!["stop".to_owned()]),
        );
        generation.set_follow(Some(Arc::clone(&fixture.table)));
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "ask",
                app_mention("u9xyz", ROOT, None, &format!("<@{BOT_USER}> go")),
            ),
            events_envelope(
                "chatter",
                channel_message("u9xyz", "1700000000.000002", Some(ROOT), "hold on"),
            ),
            events_envelope(
                "other",
                channel_message("u8other", "1700000000.000003", Some(ROOT), "stop"),
            ),
            events_envelope(
                "stop",
                channel_message("u9xyz", "1700000000.000004", Some(ROOT), "stop"),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(generation.clone());
        transport.connect().await.unwrap();

        let runner = runner(
            unused_broker(fixture.directory.path()).await,
            ModelScript::forbidden(),
            1,
        );
        let held = fill(&runner);
        let driver = Arc::new(RecordingDriver::default());
        let gateway = crate::gateway::Gateway::serving(
            Arc::clone(&runner),
            generation,
            Arc::default(),
            Arc::new(BTreeMap::from([(
                "scientist-slack".to_owned(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )])),
        );
        let mut sessions = tokio::task::JoinSet::new();
        let mut pending = crate::follow::Debounce::default();
        let asked = next_message(&mut transport).await;
        gateway.dispatch(&mut sessions, &mut pending, asked.clone());
        assert!(runner.gate.has_waiting(&asked));

        let other = next_message(&mut transport).await;
        assert_eq!(
            other.control_text(),
            "stop",
            "ordinary talk is still dropped"
        );
        assert_eq!(other.addressed, Some(false));
        gateway.dispatch(&mut sessions, &mut pending, other);
        assert!(
            runner.gate.has_waiting(&asked),
            "only its sender may stop it"
        );

        let stop = next_message(&mut transport).await;
        gateway.dispatch(&mut sessions, &mut pending, stop);
        assert!(!runner.gate.has_waiting(&asked));
        drop(held);
        while let Some(session) = sessions.join_next().await {
            session.unwrap();
        }
        assert_eq!(driver.replies(), [STOPPED_REPLY]);
    }
}

#[tokio::test]
async fn a_message_whose_trigger_a_reload_removed_leaves_the_line_without_a_turn() {
    let (capture, _subscriber) = capture_spans();
    let triggered = SlackFollowFixture::with_pull_request_links(true).await;
    let plain = SlackFollowFixture::new().await;
    let runner = runner(
        unused_broker(triggered.directory.path()).await,
        ModelScript::forbidden(),
        1,
    );
    let held = fill(&runner);
    let gateway = crate::gateway::Gateway::serving(
        Arc::clone(&runner),
        triggered.generation.clone(),
        Arc::default(),
        Arc::new(BTreeMap::from([(
            "scientist-slack".to_owned(),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )])),
    );
    let mut linked = in_channel(owned_slack_message("a linked pull request", false));
    linked.addressed = Some(false);
    linked.trigger_instructions = Some(crate::transport::slack::SlackTrigger::Message(
        "Review the linked PR.".into(),
    ));
    let mut sessions = tokio::task::JoinSet::new();
    gateway.dispatch(
        &mut sessions,
        &mut crate::follow::Debounce::default(),
        linked.clone(),
    );
    assert!(runner.gate.has_waiting(&linked));
    triggered
        .generation
        .replace_routes_for_test(Arc::clone(&plain.routes));
    drop(held);
    while let Some(session) = sessions.join_next().await {
        session.unwrap();
    }
    assert_eq!(waits(&capture)[0].0, "route-lost");
}
