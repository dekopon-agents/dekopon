use super::jobs_e2e::{runner_with_jobs, settled, until};
use super::*;
use crate::jobs::JobOwner;
use crate::session::{Admit, NOTHING_RUNNING_REPLY, STOPPED_REPLY};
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

fn direct((user, channel): (&str, &str), ts: &str, root: &str, text: &str) -> InboundMessage {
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

async fn slack_routes(directory: &Path, routed: &[&str]) -> Arc<RoutingTable> {
    let mut doc = document(directory);
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["routes"][0] = json!({"transport": TRANSPORT, "conversation": {"kind": routed},
        "agent": "reviewer", "memory": {"mode": "oneShot"},
        "limits": {"backgroundJobMaxRuntimeMs": 3_600_000}});
    doc["sessions"] = json!({"wakes": {}});
    let config = resolved(directory, &doc).await;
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
    for slots in [3, 8] {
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
        let routes = slack_routes(directory.path(), &["directMessage"]).await;
        let mut desk = Desk::new(&runner, &routes);
        let starts_a_job = direct(ALICE, FIRST, FIRST, "start a job");
        let owner = JobOwner::of(&starts_a_job);
        desk.hear(starts_a_job);
        desk.end(1).await;
        desk.hear(direct(ALICE, SECOND, SECOND, "review one"));
        desk.hear(direct(ALICE, THIRD, THIRD, "review two"));
        desk.hear(direct(BOB, FIRST, FIRST, "someone else's review"));
        until(TIMEOUT, || models.requests() == 5).await;

        desk.hear(direct(ALICE, STOP, STOP, "stop"));
        desk.end(3).await;
        let jobs = settled(&runner.jobs, &owner, TIMEOUT).await;
        assert!(
            matches!(jobs.as_slice(), [job] if matches!(
                job.state, JobState::Finished { outcome: JobOutcome::Cancelled, .. }
            )),
            "{jobs:?}"
        );
        let me = ALICE.1;
        assert_eq!(
            desk.driver.said(),
            [
                line(me, FIRST, STOPPED_REPLY),
                line(me, FIRST, "started"),
                line(me, SECOND, STOPPED_REPLY),
                line(me, THIRD, STOPPED_REPLY),
                line(
                    me,
                    STOP,
                    "Stopped 2 answers and 1 job. Anything I already did was not undone."
                ),
            ],
            "{slots} slots"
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
    let routes = slack_routes(directory.path(), &["directMessage"]).await;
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
    let routes = slack_routes(directory.path(), &["directMessage"]).await;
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
                "Stopped 2 answers. Anything I already did was not undone."
            ),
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
    let every = ["directMessage", "channel", "groupDirectMessage"];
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
