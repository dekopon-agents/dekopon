use super::jobs_e2e::{runner_with_jobs, settled, until};
use super::reply_attachments::{post_listing, post_proposal};
use super::*;
use crate::calls::Caller;
use crate::children::{HelperId, tests::named_child};
use crate::jobs::{JobOwner, Jobs};
use crate::session::{Admit, NOTHING_RUNNING_REPLY, STOPPED_REPLY};
use crate::transport::CancelRequest;
use dekopon_agent::prompt::{ArrivalSource as _, CancellationProbe as _, Seal};
use dekopon_broker_protocol::ChatTransportKind;
use dekopon_process::{JobOutcome, JobState};

const TRANSPORT: &str = "fixture-slack";
const ALICE: (&str, &str) = ("u0alice", "d0alice");
const BOB: (&str, &str) = ("u0bob", "d0bob");
const FIRST: &str = "1700000000.000001";
const SECOND: &str = "1700000000.000002";
const THIRD: &str = "1700000000.000003";
const STOP: &str = "1700000000.000009";
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ByThread(Mutex<Vec<(String, String)>>);

impl ByThread {
    fn said(&self) -> Vec<(String, String)> {
        let mut said = self.0.lock().clone();
        said.sort();
        said
    }
}

#[async_trait]
impl ChatDriver for ByThread {
    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let ReplyTarget::Slack { channel, thread_ts } = target else {
            panic!("a Slack reply: {target:?}");
        };
        let thread = thread_ts.as_deref().unwrap_or_default();
        self.0
            .lock()
            .push((format!("{channel}:{thread}"), reply.text));
        Ok(())
    }

    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }
}

pub(super) fn direct(
    (user, channel): (&str, &str),
    ts: &str,
    root: &str,
    text: &str,
) -> InboundMessage {
    let mut msg = message(text);
    msg.transport = TRANSPORT.to_owned();
    msg.transport_kind = ChatTransportKind::Slack;
    msg.subject = dekopon_core::AttestedSubject::one(
        dekopon_core::Subject::slack_user("T0123ABC", user).unwrap(),
    )
    .unwrap();
    msg.conversation = Conversation {
        kind: ConversationKind::DirectMessage,
        container: Some("t0123abc".to_owned()),
        id: channel.to_owned(),
        thread: Some(root.to_owned()),
    };
    msg.message_id = MessageId::Native(ts.to_owned());
    msg.addressed = Some(false);
    msg.reply = ReplyTarget::Slack {
        channel: channel.to_owned(),
        thread_ts: Some(root.to_owned()),
    };
    msg
}

fn elsewhere(kind: ConversationKind, addressed: bool, root: &str, text: &str) -> InboundMessage {
    let mut msg = direct((ALICE.0, "c0123abc"), STOP, root, text);
    msg.conversation.kind = kind;
    msg.addressed = Some(addressed);
    msg
}

fn slack_document(directory: &Path, routed: &[&str]) -> Value {
    let mut doc = document(directory);
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["routes"] = json!({});
    for kind in routed {
        doc["routes"][format!("/slack/{TRANSPORT}/{kind}")] = json!({
        "agent": "reviewer", "memory": {"mode": "oneShot"},
"limits": {"backgroundJobMaxRuntimeMs": 3_600_000}});
    }
    doc["sessions"] = json!({"wakes": {}});
    doc
}

async fn slack_routes(directory: &Path, routed: &[&str]) -> Arc<RoutingTable> {
    let config = resolved(directory, &slack_document(directory, routed)).await;
    Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"))
}

fn stop_words() -> Vec<String> {
    crate::config::DEFAULT_STOP_WORDS.map(str::to_owned).into()
}

struct Desk<'a> {
    dispatcher: Dispatcher<'a>,
    driver: Arc<ByThread>,
}

impl<'a> Desk<'a> {
    fn new(runner: &'a Arc<SessionRunner>, routes: &'a Arc<RoutingTable>) -> Self {
        let driver = Arc::new(ByThread::default());
        let drivers = BTreeMap::from([(
            TRANSPORT.to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )]);
        Self {
            dispatcher: Dispatcher::new(runner, routes).with_drivers(drivers),
            driver,
        }
    }

    fn hear(&mut self, message: InboundMessage) {
        self.dispatcher.dispatch(&stop_words(), message);
    }

    async fn end(&mut self, tasks: usize) {
        for _ in 0..tasks {
            tokio::time::timeout(TIMEOUT, self.dispatcher.sessions.join_next())
                .await
                .expect("the task ends")
                .expect("a task is running")
                .expect("the task joins");
        }
    }
}

fn line(place: &str, thread: &str, text: &str) -> (String, String) {
    (format!("{place}:{thread}"), text.to_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_in_the_main_box_ends_every_thread_of_its_person_and_counts_them() {
    for (slots, waiting) in [(8, false), (3, false), (3, true)] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(5, &["cli-probe.upper"])).await;
        let models = ModelScript::new([
            script_call("sleep 3600 &"),
            answer("started"),
            script_call("sleep 3600"),
            script_call("sleep 3600"),
            script_call("sleep 3600"),
        ]);
        let runner = runner_with_jobs(broker, Arc::clone(&models), slots, 2);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let mut desk = Desk::new(&runner, &routes);
        let starts_a_job = direct(ALICE, FIRST, FIRST, "start a job");
        let owner = JobOwner::of(&starts_a_job);
        desk.hear(starts_a_job);
        desk.end(1).await;
        let review = direct(ALICE, THIRD, THIRD, "review two");
        let other = direct(BOB, FIRST, FIRST, "someone else's review");
        desk.hear(direct(ALICE, SECOND, SECOND, "review one"));
        desk.hear(review.clone());
        desk.hear(other.clone());
        until(TIMEOUT, || models.requests() == 5).await;

        let turn = runner.gate.helper_turn_for_test(&review);
        let child =
            |parent, id, task: &str| named_child(&runner.jobs, &turn, parent, HelperId(id), task);
        let first = child(
            Caller::Turn,
            7,
            &format!(
                "{}read the old exporter\n{}",
                " ".repeat(80),
                "界".repeat(80)
            ),
        );
        let nested = child(first.caller, 8, "read the new exporter");
        let job = Caller::Job(runner.jobs.list(&owner)[0].id);
        let background = child(job, 9, "check the build");
        let finished = child(job, 10, "already done");
        assert_eq!(finished.child().seal(), Seal::Sealed { leftover: 0 });
        let prior = child(Caller::Turn, 11, "already stopped");
        assert!(prior.child().stop());
        let untouched = named_child(
            &runner.jobs,
            &runner.gate.helper_turn_for_test(&other),
            Caller::Turn,
            HelperId(12),
            "private task",
        );
        let fourth = "1700000000.000004";
        let queued = direct(ALICE, fourth, fourth, "waiting request");
        if waiting {
            desk.hear(queued.clone());
            until(TIMEOUT, || runner.gate.waits_in_line(&queued)).await;
        }

        desk.hear(direct(ALICE, STOP, STOP, "stop"));
        for caught in [&first, &nested, &background] {
            assert!(caught.child().is_cancelled());
        }
        drop((first, nested, background));
        desk.end(3 + usize::from(waiting)).await;
        assert!(!runner.gate.waits_in_line(&queued));
        assert!(!untouched.child().is_cancelled());
        let jobs = settled(&runner.jobs, &owner, TIMEOUT).await;
        assert!(
            matches!(jobs.as_slice(), [job] if matches!(
                job.state, JobState::Finished { outcome: JobOutcome::Cancelled, .. }
            )),
            "{jobs:?}"
        );
        let me = ALICE.1;
        let mut expected = vec![
            line(me, FIRST, STOPPED_REPLY),
            line(me, FIRST, "started"),
            line(me, SECOND, STOPPED_REPLY),
            line(me, THIRD, STOPPED_REPLY),
        ];
        let (count, extra) = if waiting {
            expected.push(line(me, fourth, STOPPED_REPLY));
            (3, "• \"waiting request\"\n")
        } else {
            (2, "")
        };
        expected.push(line(me, STOP, &format!(
            "Stopped {count} answers and 1 job:\n\
             • \"review one\"\n\
             • \"review two\", with 2 subagents: s7 \"read the old exporter {}…\", s8 \"read the new exporter\"\n\
             {extra}• job 1, sleep 3600, with 1 subagent: s9 \"check the build\"\n\
             Anything I already did was not undone.", "界".repeat(38)
        )));
        assert_eq!(
            desk.driver.said(),
            expected,
            "{slots} slots, waiting {waiting}"
        );
        assert_eq!(models.requests(), 5, "the stop asked no model");
        assert_eq!(
            desk.dispatcher.sessions.len(),
            1,
            "the other person's answer still runs"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_inside_a_thread_leaves_the_persons_other_thread_running() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("second answer");
    let models = Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>;
    let runner = runner_with(broker, models, 4);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, SECOND, SECOND, "review two"));
    model.wait_until_entered().await;
    let receipts = crate::collection::Dispositions::new(Vec::new());
    let first = direct(ALICE, FIRST, FIRST, "review one");
    let Admit::Admitted(turn, ..) = runner.gate.admit(&route(model_config()), first, receipts)
    else {
        panic!("the turn is admitted");
    };
    desk.hear(direct(ALICE, STOP, FIRST, "stop"));
    assert!(turn.cancellation().signal().is_cancelled());
    model.release();
    desk.end(1).await;
    assert_eq!(
        desk.driver.said(),
        [line(ALICE.1, SECOND, "second answer")],
        "the second thread finishes"
    );
}

#[tokio::test]
async fn each_thread_counts_once_and_only_one_whose_turn_cannot_say_so_gets_a_line() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    runner.gate.resize(3);
    let admit = |ts, root, text| {
        runner.gate.admit(
            &route(model_config()),
            direct(ALICE, ts, root, text),
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let Admit::Admitted(running, ..) = admit(FIRST, FIRST, "one") else {
        panic!("the first turn is admitted");
    };
    let Admit::Admitted(delivering, ..) = admit(SECOND, SECOND, "two") else {
        panic!("the second turn is admitted");
    };
    let Admit::Admitted(only_delivering, ..) = admit(THIRD, THIRD, "three") else {
        panic!("the third turn is admitted");
    };
    assert!(matches!(
        admit("1700000000.000004", FIRST, "and more"),
        Admit::Queued | Admit::Steered
    ));
    assert!(matches!(
        admit("1700000000.000005", SECOND, "and more"),
        Admit::Queued | Admit::Steered
    ));
    assert!(delivering.cancellation().complete());
    assert!(only_delivering.cancellation().complete());

    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(1).await;
    assert!(running.cancellation().signal().is_cancelled());
    assert_eq!(
        desk.driver.said(),
        [
            line(ALICE.1, SECOND, STOPPED_REPLY),
            line(
                ALICE.1,
                STOP,
                "Stopped 2 answers:\n• \"one\"\n• \"and more\"\nAnything I already did was not undone."
            ),
        ]
    );
}

fn posts(http: &HttpMock) -> Vec<(String, String)> {
    http.calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| {
            let body: Value = serde_json::from_str(&body).unwrap();
            let field = |name| body[name].as_str().unwrap().to_owned();
            (field("thread_ts"), field("text"))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_that_already_holds_a_post_still_hears_a_main_box_stop() {
    for (root, said) in [
        (
            STOP,
            vec![
                (FIRST, "first batch"),
                (
                    STOP,
                    "Stopped 1 answer:\n• \"send both\"\nAnything I already did was not undone.",
                ),
                (FIRST, STOPPED_REPLY),
            ],
        ),
        (FIRST, vec![(FIRST, "first batch")]),
    ] {
        let directory = temporary();
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(post_listing()),
                plain_response(post_proposal("first batch")),
                plain_response(ResponseEnvelope::invocation(
                    record_success(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                )),
            ],
        )
        .await;
        let model = InterruptibleModel::at_request(
            [script_call("chat slack message post 'first batch'")],
            2,
        );
        let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 1);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let http = spawn_http_mock(
            |_, _| json!({"ok": true, "channel": ALICE.1, "ts": "1700000000.000100"}),
        );
        let drivers = BTreeMap::from([(TRANSPORT.to_owned(), slack(&http.base).driver())]);
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
        dispatcher.dispatch(&stop_words(), direct(ALICE, FIRST, FIRST, "send both"));
        model.wait_until_entered().await;
        dispatcher.dispatch(&stop_words(), direct(ALICE, STOP, root, "stop"));
        while let Some(ended) = tokio::time::timeout(TIMEOUT, dispatcher.sessions.join_next())
            .await
            .expect("the tasks end")
        {
            ended.unwrap();
        }
        let mut posts = posts(&http);
        posts.sort();
        let mut said: Vec<_> = said
            .into_iter()
            .map(|(thread, text)| (thread.to_owned(), text.to_owned()))
            .collect();
        said.sort();
        assert_eq!(posts, said, "stopped in {root}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_cut_off_after_a_post_says_so_only_when_the_stop_came_from_the_main_box() {
    for (via, told) in [(CancelVia::MainBox, true), (CancelVia::NativeStop, false)] {
        let directory = temporary();
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(post_listing()),
                plain_response(post_proposal("first batch")),
                plain_response(ResponseEnvelope::invocation(
                    record_success(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                )),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("chat slack message post 'first batch'"),
            answer(&"word ".repeat(2_600)),
        ]);
        let runner = runner(broker, models, 1);
        let gate = runner.gate.clone();
        let posted = AtomicUsize::new(0);
        let http = spawn_http_mock(move |path, _| {
            if path == "/api/chat.postMessage" && posted.fetch_add(1, Ordering::SeqCst) == 1 {
                let stopped = gate.cancel(&cancel(SUBJECT, via)).running;
                assert_eq!(stopped, CancelOutcome::Cancelled);
            }
            json!({"ok": true, "channel": ALICE.1, "ts": "1700000000.000100"})
        });
        let mut inbound = message("send both");
        inbound.reply = ReplyTarget::Slack {
            channel: ALICE.1.to_owned(),
            thread_ts: Some(FIRST.to_owned()),
        };
        run_session(
            runner,
            route(model_config()),
            inbound,
            slack(&http.base).driver(),
        )
        .await;
        let posts = posts(&http);
        assert_eq!(posts.len(), 2 + usize::from(told), "{via:?}: {posts:?}");
        assert_eq!(
            posts.last().unwrap().1 == STOPPED_REPLY,
            told,
            "{via:?}: {posts:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_in_the_main_box_reaches_a_message_waiting_for_a_place() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = InterruptibleModel::new([answer("someone else's answer")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(BOB, FIRST, FIRST, "someone else's review"));
    model.wait_until_entered().await;
    let mut waiting = direct(ALICE, FIRST, FIRST, "");
    waiting.assets.push(crate::asset::PendingAsset {
        name: "review\none.pdf".to_owned(),
        mime: "application/pdf".to_owned(),
        size: Some(42),
        source: None,
    });
    desk.hear(waiting.clone());
    until(TIMEOUT, || runner.gate.waits_in_line(&waiting)).await;

    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(2).await;
    assert!(!runner.gate.waits_in_line(&waiting));
    model.release();
    desk.end(1).await;
    assert_eq!(
        desk.driver.said(),
        [
            line(ALICE.1, FIRST, STOPPED_REPLY),
            line(
                ALICE.1,
                STOP,
                "Stopped 1 answer:\n• \"review one.pdf\"\nAnything I already did was not undone."
            ),
            line(BOB.1, FIRST, "someone else's answer"),
        ]
    );
    assert_eq!(model.requests(), 1, "the waiting message asked no model");
}

#[tokio::test]
async fn a_choice_pressed_while_a_turn_runs_does_not_start_after_the_stop() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let admit = |message| {
        let receipts = crate::collection::Dispositions::new(Vec::new());
        runner.gate.admit(&route(model_config()), message, receipts)
    };
    let Admit::Admitted(turn, ..) = admit(direct(ALICE, FIRST, FIRST, "review")) else {
        panic!("the turn is admitted");
    };
    let mut choice = direct(ALICE, SECOND, FIRST, "Selected: Text");
    choice.message_id = MessageId::question_answer(SECOND.to_owned(), None);
    assert!(matches!(admit(choice), Admit::Queued));

    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(1).await;
    assert!(
        turn.next_or_release().is_none(),
        "the choice starts no turn"
    );
}

fn held_job(runner: &SessionRunner) -> crate::jobs::Admitted {
    let started = direct(ALICE, FIRST, FIRST, "start a job");
    runner
        .jobs
        .admit(
            (JobOwner::of(&started), started.received_at.into_std()),
            crate::wake::Anchor::for_job(&started, &journal_route()).unwrap(),
            None,
            Arc::from("sleep 3600"),
            &runner.shell_threads,
        )
        .expect("a free slot")
}

#[derive(Clone, Copy, Debug)]
enum StopBy {
    Button,
    Word,
}

impl StopBy {
    fn stop(self, desk: &mut Desk<'_>, ts: &str) {
        let word = direct(ALICE, ts, FIRST, "stop");
        match self {
            Self::Button => desk.dispatcher.press_stop(&CancelRequest {
                via: CancelVia::Button,
                ..CancelRequest::of(&word)
            }),
            Self::Word => desk.hear(word),
        }
    }
}

#[tokio::test]
async fn an_unreadable_job_reserves_its_number_until_it_can_be_imported() {
    let dir = temporary();
    let (broker, _observed) = stub_broker(dir.path(), Vec::new()).await;
    let folder = dir.path().join("state/running");
    std::fs::create_dir_all(&folder).unwrap();
    let file = folder.join("job-7.jsonl");
    std::os::unix::fs::symlink("missing", &file).unwrap();
    {
        let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        let store = durable_store(dir.path());
        let folder = crate::session::Folder::new(Some(Arc::clone(&store)));
        runner.jobs =
            Arc::new(Jobs::new(1, Arc::clone(&runner.thread_owner)).with_folder(folder, None));
        let _job = held_job(&runner);
        assert_eq!(store.names("job-*"), ["job-8.jsonl"]);
        assert!(file.is_symlink());
    }
    std::fs::remove_file(&file).unwrap();
    std::fs::write(&file, "7\n").unwrap();
    let store = durable_store(dir.path());
    assert_eq!(
        store.running("job-7.jsonl".into()).read().unwrap().1,
        [b"7"]
    );
    assert!(!file.exists());
}

#[tokio::test]
async fn dropping_an_unstarted_continuation_retires_it_off_the_chat_thread() {
    let dir = temporary();
    let store = durable_store(dir.path());
    put_running(&store, "turn-1.jsonl", include_str!("cut-turn.jsonl"));
    let routes = slack_routes(dir.path(), &["dm"]).await;
    let mut cut = crate::session::Start {
        assets: &AssetStore::new(1, Duration::ZERO),
        histories: &crate::children::Histories::default(),
        folder: &crate::session::Folder::new(Some(Arc::clone(&store))),
        journal: None,
        follow: None,
        routes: &routes,
        now: SystemTime::now(),
    }
    .recover(&BTreeMap::new())
    .unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    cut.retire_dropped(&mut tasks);
    let message = cut.going_on.pop().unwrap().inbound();
    drop(message);
    assert_eq!(store.names("*"), ["turn-1.jsonl"]);
    tasks.join_all().await;
    assert!(store.names("*").is_empty());
}

#[tokio::test]
async fn a_silent_stop_finishes_tracking_only_after_retiring_the_job() {
    for active in [true, false] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
        let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        let store = durable_store(directory.path());
        let folder = crate::session::Folder::new(Some(Arc::clone(&store)));
        runner.jobs =
            Arc::new(Jobs::new(1, Arc::clone(&runner.thread_owner)).with_folder(folder, None));
        let runner = Arc::new(runner);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let job = held_job(&runner);
        assert_eq!(store.names("job-*"), ["job-1.jsonl"]);
        let mut desk = Desk::new(&runner, &routes);
        let _turn = active.then(|| {
            let Admit::Admitted(turn, ..) = runner.gate.admit(
                &journal_route(),
                direct(ALICE, FIRST, FIRST, "build"),
                crate::collection::Dispositions::new(Vec::new()),
            ) else {
                panic!("turn admitted")
            };
            turn
        });
        let _permits: Vec<_> = std::iter::from_fn(|| runner.gate.refusal()).collect();
        let (stop, mut end) = follow_dispatch::watched(direct(ALICE, STOP, FIRST, "stop"));
        {
            let _locked = store.hold_for_test();
            desk.hear(stop);
            assert!(job.signal.is_cancelled());
            assert_eq!(
                end.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            );
        }
        desk.dispatcher.finish_sessions().await;
        assert_eq!(
            end.await.unwrap().outcome,
            crate::session::MessageOutcome::Cancelled
        );
        assert!(store.names("job-*").is_empty());
        assert!(desk.driver.said().is_empty());
    }
}

#[tokio::test]
async fn a_second_stop_is_quiet_while_the_job_is_still_ending() {
    for (first, second) in [
        (StopBy::Button, StopBy::Button),
        (StopBy::Button, StopBy::Word),
        (StopBy::Word, StopBy::Button),
        (StopBy::Word, StopBy::Word),
    ] {
        let case = format!("{first:?} then {second:?}");
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
        let runner = runner(broker, ModelScript::forbidden(), 1);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let job = held_job(&runner);
        let mut desk = Desk::new(&runner, &routes);
        first.stop(&mut desk, STOP);
        desk.end(1).await;
        assert!(job.signal.is_cancelled(), "{case}");
        let once = [line(ALICE.1, FIRST, STOPPED_REPLY)];
        assert_eq!(desk.driver.said(), once, "{case}");

        second.stop(&mut desk, "1700000000.000010");
        desk.dispatcher.finish_sessions().await;
        assert_eq!(desk.driver.said(), once, "{case}");
    }
}

#[tokio::test]
async fn a_second_stop_still_answers_for_a_message_it_drops_while_the_job_is_ending() {
    for second in [StopBy::Button, StopBy::Word] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
        let runner = runner(broker, ModelScript::forbidden(), 1);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let _job = held_job(&runner);
        let mut desk = Desk::new(&runner, &routes);
        StopBy::Button.stop(&mut desk, STOP);
        desk.end(1).await;

        let admit = |ts, text| {
            let receipts = crate::collection::Dispositions::new(Vec::new());
            let message = direct(ALICE, ts, FIRST, text);
            runner.gate.admit(&route(model_config()), message, receipts)
        };
        let Admit::Admitted(delivering, ..) = admit(SECOND, "one more thing") else {
            panic!("the turn is admitted");
        };
        assert!(matches!(
            admit(THIRD, "and another"),
            Admit::Queued | Admit::Steered
        ));
        assert!(delivering.cancellation().complete());
        second.stop(&mut desk, "1700000000.000010");
        desk.end(1).await;
        let told = line(ALICE.1, FIRST, STOPPED_REPLY);
        assert_eq!(desk.driver.said(), [told.clone(), told], "{second:?}");
    }
}

#[tokio::test]
async fn a_job_already_ending_is_not_counted_or_told_again() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let job = held_job(&runner);
    let mut desk = Desk::new(&runner, &routes);
    for ts in [STOP, "1700000000.000010"] {
        desk.hear(direct(ALICE, ts, ts, "stop"));
        desk.end(1).await;
    }
    assert!(job.signal.is_cancelled());
    let me = ALICE.1;
    assert_eq!(
        desk.driver.said(),
        [
            line(me, FIRST, STOPPED_REPLY),
            line(
                me,
                STOP,
                "Stopped 1 job:\n• job 1, sleep 3600\nAnything I already did was not undone."
            ),
            line(me, "1700000000.000010", NOTHING_RUNNING_REPLY),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_with_nothing_to_stop_is_answered_only_where_it_opens_a_thread() {
    use ConversationKind::{Channel, GroupDirectMessage, Thread};
    #[derive(Debug, PartialEq)]
    enum Heard {
        Nothing,
        Fixed,
        Model,
    }
    let every = ["dm", "channel", "group"];
    let channel_only = ["channel"];
    for (routed, message, heard) in [
        (&every[..], direct(ALICE, STOP, STOP, "stop"), Heard::Fixed),
        (&every, direct(ALICE, STOP, STOP, "Cancel."), Heard::Fixed),
        (&every, elsewhere(Channel, true, STOP, "stop"), Heard::Fixed),
        (
            &every,
            direct(ALICE, STOP, STOP, "stop the build"),
            Heard::Model,
        ),
        (&every, direct(ALICE, STOP, FIRST, "cancel"), Heard::Model),
        (
            &every,
            elsewhere(Thread, true, FIRST, "cancel"),
            Heard::Model,
        ),
        (
            &every,
            elsewhere(GroupDirectMessage, true, STOP, "stop"),
            Heard::Model,
        ),
        (
            &every,
            elsewhere(Channel, false, STOP, "stop"),
            Heard::Nothing,
        ),
        (
            &channel_only,
            direct(ALICE, STOP, STOP, "stop"),
            Heard::Nothing,
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("from the model")]);
        let runner = runner(broker, Arc::clone(&models), 4);
        let routes = slack_routes(directory.path(), routed).await;
        let mut desk = Desk::new(&runner, &routes);
        let place = message.conversation.key();
        let case = format!("{} in {:?}", message.text, message.conversation);
        desk.hear(message);
        let tasks = desk.dispatcher.sessions.len();
        desk.end(tasks).await;
        let (said, requests) = match heard {
            Heard::Nothing => (Vec::new(), 0),
            Heard::Fixed => (vec![(place, NOTHING_RUNNING_REPLY.to_owned())], 0),
            Heard::Model => (vec![(place, "from the model".to_owned())], 1),
        };
        assert_eq!(desk.driver.said(), said, "{case}");
        assert_eq!(models.requests(), requests, "{case}");
    }
}

#[tokio::test]
async fn the_summary_limits_names_but_counts_every_answer_job_and_subagent() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 6);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let mut turns = Vec::new();
    for number in 1..=6 {
        let ts = format!("1700000000.{number:06}");
        let msg = direct(ALICE, &ts, &ts, &format!("request {number}"));
        let Admit::Admitted(turn, ..) = runner.gate.admit(
            &route(model_config()),
            msg,
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("a free slot");
        };
        turns.push(turn);
    }
    let job = held_job(&runner);
    let turn = turns[0]
        .cancellation()
        .helper_turn("test", Default::default());
    let children: Vec<_> = (1..=5)
        .map(|id| named_child(&runner.jobs, &turn, Caller::Turn, HelperId(id), "check"))
        .collect();
    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(1).await;
    assert!(
        turns
            .iter()
            .all(|turn| turn.cancellation().signal().is_cancelled())
    );
    assert!(children.iter().all(|child| child.child().is_cancelled()));
    assert!(job.signal.is_cancelled());
    assert_eq!(
        desk.driver.said(),
        [line(
            ALICE.1,
            STOP,
            "Stopped 6 answers and 1 job:\n\
         • \"request 1\", with 5 subagents: s3 \"check\", s4 \"check\", s5 \"check\" and 2 more\n\
         • \"request 2\"\n• \"request 3\"\n• \"request 4\"\n• \"request 5\"\n\
         and 2 more\nAnything I already did was not undone."
        )]
    );
}

#[tokio::test]
async fn slack_receives_one_short_literal_line_for_an_untrusted_request() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let start = "<!channel> *read* & https://example.invalid/";
    let text = format!("{start}\n{}", "界".repeat(5_000));
    let mut request = direct(ALICE, FIRST, FIRST, &text);
    request.control_text = Some(text.replace('&', "&amp;"));
    let Admit::Admitted(_turn, ..) = runner.gate.admit(
        &route(model_config()),
        request,
        crate::collection::Dispositions::new(Vec::new()),
    ) else {
        panic!("a free slot");
    };
    let tail = "界".repeat(60 - start.len() - 1);
    assert_slack_summary(
        &runner,
        &routes,
        &format!("Stopped 1 answer:\n• \"&lt;!channel&gt; *read* &amp; https://example.invalid/ {tail}…\"\nAnything I already did was not undone."),
    )
    .await;
}

#[tokio::test]
async fn a_main_box_stop_names_a_delayed_reminder_and_a_fired_probe_by_their_notes() {
    use crate::wake::{
        Anchor, DeliveryDisposition, Probe, Resolved, Verdict, WaitLine, store::Schedule,
    };

    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 2);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let store = wakes::wake_store(directory.path());
    let route = journal_route();
    let anchor = |ts| Anchor::from_inbound(&direct(ALICE, ts, ts, "schedule"), &route).unwrap();
    let now = SystemTime::now();
    let minute = Duration::from_secs(60);
    let start = "<!channel> *read* & file";
    store
        .register(
            anchor(FIRST),
            format!("{start}\n{}", "界".repeat(100)),
            now - minute * 2,
            Schedule::Once { after: minute },
        )
        .unwrap();
    store
        .take_due(now - minute)
        .unwrap()
        .fired
        .remove(0)
        .ticket
        .settle(DeliveryDisposition::OverBudget {
            until: now,
            line: WaitLine::Said,
        })
        .unwrap();
    store
        .register(
            anchor(SECOND),
            "check the build".into(),
            now - minute,
            Schedule::Repeat {
                probe: Some(Probe::scripted_for_test("echo ready")),
                every_seconds: 60.try_into().unwrap(),
                first: None,
            },
        )
        .unwrap();
    let mut due = store.take_due(now).unwrap();
    let late = due.fired.remove(0);
    let verdict = Verdict::Fire {
        output: "probe output".into(),
    };
    let Resolved::Fired(probe) = due.ticks.remove(0).resolve(&store, verdict, now).unwrap() else {
        panic!("the probe fires");
    };
    let delayed = late.fired.into_inbound();
    let checked = probe.fired.into_inbound();
    assert!(delayed.text.starts_with("[gateway: this was due at "));
    assert!(checked.text.ends_with("probe output"));
    let turns = [(delayed, late.ticket), (checked, probe.ticket)].map(|(message, ticket)| {
        let receipts = crate::collection::Dispositions::new(Vec::new()).with_delivery(Some(ticket));
        let Admit::Admitted(turn, ..) = runner.gate.admit(&route, message, receipts) else {
            panic!("each reminder starts an answer");
        };
        turn
    });
    let tail = "界".repeat(60 - start.len() - 1);
    assert_slack_summary(
        &runner,
        &routes,
        &format!("Stopped 2 answers:\n• \"&lt;!channel&gt; *read* &amp; file {tail}…\"\n• \"check the build\"\nAnything I already did was not undone."),
    )
    .await;
    assert!(
        turns
            .iter()
            .all(|turn| turn.cancellation().signal().is_cancelled())
    );
}

async fn assert_slack_summary(runner: &Arc<SessionRunner>, routes: &Arc<RoutingTable>, text: &str) {
    let http =
        spawn_http_mock(|_, _| json!({"ok": true, "channel": ALICE.1, "ts": "1700000000.000100"}));
    let drivers = BTreeMap::from([(TRANSPORT.to_owned(), slack(&http.base).driver())]);
    let mut dispatcher = Dispatcher::new(runner, routes).with_drivers(drivers);
    dispatcher.dispatch(&stop_words(), direct(ALICE, STOP, STOP, "stop"));
    dispatcher.finish_sessions().await;
    let calls = http.calls();
    let [(path, body)] = calls.as_slice() else {
        panic!("{calls:?}")
    };
    assert_eq!(path, "/api/chat.postMessage");
    assert_eq!(
        serde_json::from_str::<Value>(body).unwrap(),
        json!({
            "channel": ALICE.1, "thread_ts": STOP,
            "text": text,
            "mrkdwn": false, "parse": "none", "unfurl_links": false, "unfurl_media": false
        })
    );
}

#[tokio::test]
async fn a_withdrawn_report_names_its_finished_job_once_even_after_restart() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
    let start = direct(ALICE, SECOND, SECOND, "earlier job");
    let anchor = crate::wake::Anchor::for_job(&start, &journal_route()).unwrap();
    let mut row = super::durable_store::job(&anchor, 4, 0);
    row.phase = crate::store::JobPhase::Ended;
    row.script_head = format!("build\n{}", "x".repeat(80));
    let (store, _replay) = crate::wake::WakeStore::restored(
        None,
        Vec::new(),
        None,
        vec![(anchor.key(), row)],
        crate::config::WakeBounds::default(),
    );
    runner.jobs = Arc::new(Jobs::new(1, Arc::clone(&runner.thread_owner)).with_ended_jobs(store));
    let runner = Arc::new(runner);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let mut arrivals = runner.jobs.take_arrivals();
    drop(held_job(&runner));
    let Some(crate::jobs::Arrived::Finished(notice, _ticket)) = arrivals.recv().await else {
        panic!("the finished job has a report")
    };
    assert!(!notice.message_id.withdrawn());
    let mut desk = Desk::new(&runner, &routes);
    for ts in [STOP, "1700000000.000010"] {
        desk.hear(direct(ALICE, ts, ts, "stop"));
        desk.end(1).await;
        assert!(notice.message_id.withdrawn());
    }
    assert_eq!(
        desk.driver.said(),
        [
            line(ALICE.1, FIRST, STOPPED_REPLY),
            line(ALICE.1, SECOND, STOPPED_REPLY),
            line(
                ALICE.1,
                STOP,
                &format!(
                    "Stopped 2 jobs:\n• job 4, build {}…\n• job 1, sleep 3600\nAnything I already did was not undone.",
                    "x".repeat(54)
                )
            ),
            line(ALICE.1, "1700000000.000010", NOTHING_RUNNING_REPLY),
        ]
    );
}

#[tokio::test]
async fn a_main_box_stop_counts_every_job_in_one_restart_report_and_replies_once() {
    let directory = temporary();
    let path = directory.path();
    let (broker, _observed) = stub_broker(path, Vec::new()).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
    let mut doc = slack_document(path, &["dm"]);
    doc["routes"]["/slack/fixture-slack/dm"]["memory"] =
        json!({"mode": "persistent", "summaries": "off"});
    doc["sessions"]["memory"] = json!({"path": path.join("journal")});
    doc["sessions"]["assets"] = json!({"path": path.join("assets")});
    let config = resolved(path, &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let jobs = || {
        Arc::new(
            Jobs::new(2, Arc::clone(&runner.thread_owner))
                .with_folder(crate::session::Folder::new(Some(durable_store(path))), None)
                .with_ended_jobs(crate::wake::WakeStore::in_memory(
                    crate::config::WakeBounds::default(),
                )),
        )
    };
    let before = jobs();
    let start = direct(ALICE, FIRST, FIRST, "run both");
    for script in ["make one", "make two"] {
        drop(
            before
                .admit(
                    (JobOwner::of(&start), start.received_at.into_std()),
                    crate::wake::Anchor::for_job(&start, &journal_route()).unwrap(),
                    None,
                    Arc::from(script),
                    &runner.shell_threads,
                )
                .unwrap(),
        );
    }
    drop(before);
    runner.jobs = jobs();
    let runner = Arc::new(runner);
    let reports = runner
        .jobs
        .recover(Default::default(), Arc::clone(&routes), BTreeMap::new())
        .await;
    assert_eq!(reports.len(), 1);
    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(1).await;
    assert!(reports[0].report.withdrawal().is_withdrawn());
    assert_eq!(
        desk.driver.said(),
        [
            line(ALICE.1, FIRST, STOPPED_REPLY),
            line(
                ALICE.1,
                STOP,
                "Stopped 2 jobs:\n• job 1, make one\n• job 2, make two\nAnything I already did was not undone."
            ),
        ]
    );
}

#[tokio::test]
async fn a_main_box_stop_names_a_report_turn_by_job_number_and_command() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let routes = slack_routes(directory.path(), &["dm"]).await;
    let mut arrivals = runner.jobs.take_arrivals();
    drop(held_job(&runner));
    let Some(crate::jobs::Arrived::Finished(notice, _)) = arrivals.recv().await else {
        panic!("the job finishes")
    };
    let Admit::Admitted(_turn, ..) = runner.gate.admit(
        &journal_route(),
        notice,
        crate::collection::Dispositions::new(Vec::new()),
    ) else {
        panic!("a report turn starts")
    };
    let mut desk = Desk::new(&runner, &routes);
    desk.hear(direct(ALICE, STOP, STOP, "stop"));
    desk.end(1).await;
    assert_eq!(
        desk.driver.said(),
        [line(
            ALICE.1,
            STOP,
            "Stopped 1 answer:\n• \"job 1, sleep 3600\"\nAnything I already did was not undone."
        ),]
    );
}

#[tokio::test]
async fn native_stop_interrupts_immediately_and_waits_only_for_durable_work_to_reply() {
    for (with_turn, with_job) in [(false, false), (false, true), (true, false)] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let model = InterruptibleModel::new([]);
        let mut runner =
            Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&model)), 1)).unwrap();
        let store = durable_store(directory.path());
        let folder = crate::session::Folder::new(Some(Arc::clone(&store)));
        if with_turn {
            runner.running = Arc::clone(&folder);
        }
        runner.jobs =
            Arc::new(Jobs::new(1, Arc::clone(&runner.thread_owner)).with_folder(folder, None));
        let runner = Arc::new(runner);
        let routes = slack_routes(directory.path(), &["dm"]).await;
        let job = with_job.then(|| held_job(&runner));
        assert_eq!(store.names("job-*").len(), usize::from(with_job));
        let mut desk = Desk::new(&runner, &routes);
        desk.hear(direct(ALICE, FIRST, FIRST, "build"));
        model.wait_until_entered().await;
        assert_eq!(store.names("turn-*").len(), usize::from(with_turn));
        while_locked(&store, crate::store::DurableStore::hold_for_test, async {
            desk.dispatcher.press_stop(&CancelRequest {
                via: CancelVia::NativeStop,
                ..CancelRequest::of(&direct(ALICE, STOP, FIRST, "stop"))
            });
            until(TIMEOUT, || {
                model.interrupted.load(std::sync::atomic::Ordering::SeqCst) == 1
            })
            .await;
            if let Some(job) = &job {
                assert!(job.signal.is_cancelled());
            }
            if with_turn || with_job {
                tokio::task::yield_now().await;
                assert!(desk.driver.said().is_empty());
            } else {
                until(TIMEOUT, || !desk.driver.said().is_empty()).await;
            }
        })
        .await;
        desk.dispatcher.finish_sessions().await;
        assert_eq!(desk.driver.said(), [line(ALICE.1, FIRST, STOPPED_REPLY)]);
        assert!(store.names("job-*").is_empty());
    }
}
