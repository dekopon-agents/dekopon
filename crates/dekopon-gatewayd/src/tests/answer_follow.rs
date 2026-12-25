use super::*;
use crate::{
    follow::{FollowHome, FollowTable, FollowTicket, LEAVE, STAY},
    gateway::{CurrentGeneration, Gateway},
    session::{ProbeAdmission, STOPPED_REPLY},
    store::DurableStore,
    transport::slack::SlackTransport,
};
use dekopon_broker_protocol::ChatTransportKind;
use dekopon_test_support::Record;

const ALICE: &str = "u0alice";
const BOB: &str = "u0bob";
const CAROL: &str = "u0carol";
const ASKED: &str = "1700000000.000001";
const SECOND: &str = "1700000000.000002";
const THIRD: &str = "1700000000.000003";
const FOURTH: &str = "1700000000.000004";
const FIFTH: &str = "1700000000.000005";
const LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
    Public,
    Private,
    Group,
}

const PLACES: [Place; 3] = [Place::Public, Place::Private, Place::Group];

impl Place {
    const fn channel(self) -> (&'static str, &'static str) {
        match self {
            Self::Public => ("c0123abc", "channel"),
            Self::Private => ("g0123abc", "group"),
            Self::Group => ("g0123abc", "mpim"),
        }
    }

    fn post(self, user: &str, ts: &str, root: Option<&str>, text: &str) -> Value {
        let (channel, kind) = self.channel();
        let mut event = channel_message(user, ts, root, text);
        event["channel"] = json!(channel);
        event["channel_type"] = json!(kind);
        events_envelope(ts, event)
    }

    fn tag(self, user: &str, ts: &str) -> Value {
        self.post(user, ts, None, "<@u0botbot> 409 or 412 here?")
    }

    fn reply(self, user: &str, ts: &str, text: &str) -> Value {
        self.post(user, ts, Some(ASKED), text)
    }

    fn thumbs_down(self, user: &str, ts: &str) -> Value {
        events_envelope(
            ts,
            json!({"type": "reaction_added", "user": user, "item_user": BOT_USER,
                "reaction": "-1", "event_ts": ts,
                "item": {"type": "message", "channel": self.channel().0, "ts": BOT_POST}}),
        )
    }

    fn pressed_stop(self, user: &str) -> Value {
        events_envelope(
            "pressed",
            json!({"type": "agent_session_stopped", "channel": self.channel().0,
                "thread_ts": ASKED, "user": user}),
        )
    }
}

const BOT_POST: &str = "1700000000.000090";

fn listing(granted: &[&str]) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        granted.iter().map(|id| capability(id)).collect(),
        vec!["follow".to_owned()],
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    )
}

fn stays(turns: usize) -> Vec<ResponseEnvelope> {
    (0..turns).map(|_| listing(&[STAY])).collect()
}

fn leaves() -> [ResponseEnvelope; 3] {
    [
        listing(&[STAY, LEAVE]),
        invoked(LEAVE, json!({})),
        ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
    ]
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Reply,
    Cleanup,
}

struct Hold {
    step: Step,
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[derive(Default)]
struct RoomDriver {
    recording: RecordingDriver,
    hold: Mutex<Option<Hold>>,
}

impl RoomDriver {
    fn hold(
        &self,
        step: Step,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (go, release) = tokio::sync::oneshot::channel();
        *self.hold.lock() = Some(Hold {
            step,
            entered,
            release,
        });
        (reached, go)
    }

    async fn reach(&self, step: Step) {
        let held = self.hold.lock().take_if(|hold| hold.step == step);
        if let Some(hold) = held {
            hold.entered.send(()).unwrap();
            tokio::time::timeout(LIMIT, hold.release)
                .await
                .expect("the test releases the driver")
                .unwrap();
        }
    }
}

#[async_trait]
impl ChatDriver for RoomDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        self.recording.attachments_per_reply()
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.reach(Step::Reply).await;
        ChatDriver::reply(&self.recording, target, reply).await
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        Some(self)
    }

    fn session_status_renewal(&self) -> Option<Duration> {
        Some(crate::transport::slack::SESSION_STATUS_RENEWAL)
    }
}

#[async_trait]
impl NativeStatus for RoomDriver {
    async fn set(&self, _target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        if status == Status::Idle {
            self.reach(Step::Cleanup).await;
        }
        Ok(())
    }
}

async fn reached(step: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(LIMIT, step)
        .await
        .expect("the driver reaches the held step")
        .unwrap();
}

struct Lookup {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

fn slack_api(
    api: impl Fn(&str, &str) -> Value + Send + Sync + 'static,
    base: Arc<std::sync::OnceLock<String>>,
    lookup: Option<Lookup>,
) -> impl Fn(&str, &str) -> Value + Send + Sync + 'static {
    let lookup = Mutex::new(lookup);
    move |path, body| match path {
        "/api/files.getUploadURLExternal" => json!({"ok": true, "file_id": "f-chart",
            "upload_url": format!("{}/upload", base.get().unwrap())}),
        "/upload" => json!({"uploaded": true}),
        "/api/files.completeUploadExternal" => json!({"ok": true, "files": [{"id": "f-chart"}]}),
        path if path.starts_with("/api/files.info") => {
            tokio::task::block_in_place(|| {
                // A retry waits behind the held lookup for this lock.
                let mut held = lookup.lock();
                if let Some(Lookup { entered, release }) = held.take() {
                    entered.send(()).unwrap();
                    release
                        .recv_timeout(LIMIT)
                        .expect("the test releases the lookup");
                }
            });
            let share = json!([{"ts": BOT_POST, "thread_ts": ASKED}]);
            json!({"ok": true, "file": {"shares": {"public": {"c0123abc": share},
                "private": {"g0123abc": share}}}})
        }
        path if path.starts_with("/api/reactions.get") => {
            let channel = if path.contains("c0123abc") {
                "c0123abc"
            } else {
                "g0123abc"
            };
            json!({"ok": true, "type": "message", "channel": channel,
                "message": {"user": BOT_USER, "ts": BOT_POST, "thread_ts": ASKED}})
        }
        _ => api(path, body),
    }
}

struct Room {
    _broker: tempfile::TempDir,
    http: HttpMock,
    store: Arc<DurableStore>,
    table: Arc<FollowTable>,
    routes: Arc<RoutingTable>,
    runner: Arc<SessionRunner>,
    gateway: Gateway,
    transport: SlackTransport,
    driver: Arc<RoomDriver>,
    asked: mpsc::UnboundedReceiver<RequestEnvelope>,
    sessions: tokio::task::JoinSet<()>,
}

impl Room {
    async fn open(
        directory: &Path,
        frames: Vec<Value>,
        responses: Vec<ResponseEnvelope>,
        models: impl ModelFactory + 'static,
    ) -> Self {
        let agent = SlackExperience::Agent;
        let responses = responses.into_iter().map(plain_response).collect();
        Self::open_as(directory, agent, frames, responses, models, None).await
    }

    async fn open_as(
        directory: &Path,
        experience: SlackExperience,
        frames: Vec<Value>,
        responses: Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>,
        models: impl ModelFactory + 'static,
        uploads: Option<Lookup>,
    ) -> Self {
        let slack_itself = uploads.is_some();
        let mut doc = document(directory);
        doc["routes"][0]["transport"] = json!("scientist-slack");
        doc["routes"][0]["conversation"] = json!({"kind": "any"});
        doc["routes"][0]["memory"] = json!({"mode": "persistent"});
        doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT", "indicators": {"mode": "native"}});
        doc["sessions"] = json!({"memory": {"path": directory.join("journal")},
            "assets": {"path": directory.join("assets")},
            "durable": {"path": directory.join("state").join("state.sqlite")}});
        let config = resolved(directory, &doc).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let (store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let store = store.unwrap();
        let table = Arc::new(FollowTable::restored(
            Some(Arc::clone(&store)),
            restored.follows,
            SystemTime::now(),
        ));
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".to_owned()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let socket = spawn_socket_mock(frames);
        let base = Arc::new(std::sync::OnceLock::<String>::new());
        let http = spawn_http_mock(slack_api(
            slack_handler(vec![socket.url]),
            Arc::clone(&base),
            uploads,
        ));
        base.set(http.base.clone()).unwrap();
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(generation.clone());
        let identity = transport.connect().await.unwrap();
        let broker_directory = temporary();
        let (broker, asked) =
            stub_with_host_actions(broker_directory.path(), responses, &["gateway-actions.ask"])
                .await;
        let mut runner = Arc::into_inner(journaled_runner(
            broker,
            Arc::new(models),
            &directory.join("journal"),
        ))
        .unwrap();
        runner.follow = Some(Arc::clone(&table));
        runner.durable = Some(Arc::clone(&store));
        if let Some(ownership) = transport.thread_ownership() {
            runner
                .thread_ownership
                .insert("scientist-slack".to_owned(), ownership);
        }
        let runner = Arc::new(runner);
        let driver = Arc::new(RoomDriver::default());
        let chat = if slack_itself {
            transport.driver()
        } else {
            Arc::clone(&driver) as Arc<dyn ChatDriver>
        };
        let gateway = Gateway::serving(
            Arc::clone(&runner),
            generation,
            Arc::new(BTreeMap::from([("scientist-slack".to_owned(), identity)])),
            Arc::new(BTreeMap::from([("scientist-slack".to_owned(), chat)])),
        );
        Self {
            _broker: broker_directory,
            http,
            store,
            table,
            routes,
            runner,
            gateway,
            transport,
            driver,
            asked,
            sessions: tokio::task::JoinSet::new(),
        }
    }

    async fn event(&mut self) -> TransportEvent {
        tokio::time::timeout(LIMIT, self.transport.next())
            .await
            .expect("an event arrives")
            .expect("Slack stays connected")
    }

    async fn hear(&mut self) -> InboundMessage {
        let message = next_message(&mut self.transport).await;
        self.gateway.dispatch(&mut self.sessions, message.clone());
        message
    }

    async fn hear_a_stop(&mut self) {
        let stop = self.event().await;
        self.deliver(stop);
    }

    fn deliver(&mut self, event: TransportEvent) {
        match event {
            TransportEvent::Message(line) => self.gateway.dispatch(&mut self.sessions, *line),
            TransportEvent::FollowLeave {
                transport,
                conversation,
                subject,
                invitation,
                received_at,
                ..
            } => self.gateway.thumbs_down(
                &mut self.sessions,
                (&transport, &conversation, &subject),
                invitation,
                received_at,
            ),
            TransportEvent::Connected { .. }
            | TransportEvent::LateForward(_)
            | TransportEvent::Delivery(..)
            | TransportEvent::CancelRequested(_)
            | TransportEvent::Question(_) => panic!("neither a line nor a thumbs-down"),
        }
    }

    async fn press_stop(&mut self) {
        let TransportEvent::CancelRequested(request) = self.event().await else {
            panic!("Slack's own Stop is a cancel request");
        };
        self.gateway.stop_by_button(&mut self.sessions, &request);
    }

    async fn settle(&mut self) {
        while let Some(result) = self.sessions.join_next().await {
            result.expect("the turn completes");
        }
    }

    async fn turn(&mut self) -> InboundMessage {
        let message = self.hear().await;
        self.settle().await;
        message
    }

    async fn after_the_quiet_time(&mut self) {
        let quiet = tokio::time::Instant::now() + Duration::from_secs(31);
        self.gateway.start_untagged(&mut self.sessions, quiet);
        self.settle().await;
    }

    fn take_every_place(&self) -> ProbeAdmission {
        self.runner.gate.resize(1);
        self.runner
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free")
    }

    fn waiting(&self) -> usize {
        self.runner.gate.untagged_for_test()
    }

    fn replies(&self) -> Vec<String> {
        self.driver.recording.replies()
    }

    fn ticket(&self, message: &InboundMessage) -> FollowTicket {
        let key = self.routes.routes()[0].follow_key(&message.conversation);
        self.table.ticket(&key, SystemTime::now())
    }

    fn follows(&self, message: &InboundMessage) -> bool {
        self.ticket(message).invitation().is_some()
    }

    // Whose grants the broker was asked about.
    fn speakers(&mut self) -> Vec<dekopon_core::AttestedSubject> {
        std::iter::from_fn(|| self.asked.try_recv().ok())
            .filter_map(|request| {
                let BrokerRequest::Capabilities {
                    attestation: Some(Attestation { subjects, .. }),
                    ..
                } = request.request
                else {
                    return None;
                };
                Some(subjects)
            })
            .collect()
    }
}

// Each turn that a room's own journal keeps: its lead, and the lines beside it.
fn shared_history(directory: &Path) -> Vec<(String, Vec<String>)> {
    std::fs::read_dir(directory.join("journal/reviewer"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "jsonl"))
        .flat_map(|path| journal_records(&path))
        .filter_map(|(header, _)| {
            let room = header.get("roomMessage").filter(|room| !room.is_null())?;
            let others = room["others"].as_array().cloned().unwrap_or_default();
            Some((
                room["messageId"].as_str().unwrap().to_owned(),
                others
                    .iter()
                    .map(|post| post.as_str().unwrap().to_owned())
                    .collect(),
            ))
        })
        .collect()
}

#[track_caller]
fn said_once(prompt: &[(String, String)], text: &str, case: &str) {
    let times: usize = prompt
        .iter()
        .map(|(_, said)| said.matches(text).count())
        .sum();
    assert_eq!(times, 1, "{case}: {text}: {prompt:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_answer_to_a_tag_lets_a_second_persons_untagged_reply_start_a_turn() {
    for (place, experience) in PLACES.into_iter().flat_map(|place| {
        [SlackExperience::Agent, SlackExperience::Classic].map(|kind| (place, kind))
    }) {
        let case = format!("{place:?} {experience:?}");
        let directory = temporary();
        let models = ModelScript::new([answer("409."), answer("When a precondition failed.")]);
        let mut room = Room::open_as(
            directory.path(),
            experience,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and when would you pick 412 instead?"),
            ],
            stays(2).into_iter().map(plain_response).collect(),
            Arc::clone(&models),
            None,
        )
        .await;
        let tag = room.turn().await;
        assert!(room.follows(&tag), "{case}");
        let second = room.turn().await;
        assert_eq!(
            room.replies().len(),
            if place == Place::Public { 1 } else { 2 },
            "{case}: only a public thread waits for quiet"
        );
        room.after_the_quiet_time().await;
        assert_eq!(
            room.replies(),
            ["409.", "When a precondition failed."],
            "{case}"
        );
        assert_eq!(room.speakers(), [tag.subject, second.subject]);
        let prompt = models.prompt(1);
        said_once(&prompt, "409 or 412 here?", &case);
        said_once(&prompt, "when would you pick 412", &case);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_that_opens_a_thread_follows_that_thread_and_not_its_channel() {
    for place in [Place::Public, Place::Private] {
        let directory = temporary();
        let models = ModelScript::new([answer("409."), answer("Here.")]);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.post(BOB, SECOND, None, "lunch?"),
                place.post(ALICE, THIRD, Some(SECOND), "lunch!"),
                place.post(ALICE, FOURTH, Some(SECOND), "<@u0botbot> are you there?"),
            ],
            stays(2),
            Arc::clone(&models),
        )
        .await;
        let tag = room.turn().await;
        assert!(room.follows(&tag));
        let elsewhere = room.turn().await;
        assert!(elsewhere.text.contains("lunch!"), "{place:?}");
        room.after_the_quiet_time().await;
        assert_eq!(room.replies(), ["409."], "{place:?}");
        room.turn().await;
        assert_eq!(room.replies(), ["409.", "Here."], "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_posted_while_the_first_answer_is_written_is_heard_once_after_it() {
    for (place, stays_itself) in PLACES
        .into_iter()
        .flat_map(|place| [false, true].map(|stays| (place, stays)))
    {
        let case = format!("{place:?}, the agent runs follow stay: {stays_itself}");
        let directory = temporary();
        let mut script = vec![answer("409."), answer("When a precondition failed.")];
        let mut responses = stays(1);
        if stays_itself {
            script.insert(0, script_call("follow stay"));
            responses.extend([
                invoked(STAY, json!({})),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            ]);
        }
        // Carol's grant is looked up when the room's history needs to say who spoke.
        responses.extend(stays(2));
        let models = InterruptibleModel::new(script);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(CAROL, SECOND, "it was on the upload"),
                place.reply(BOB, THIRD, "and when would you pick 412 instead?"),
            ],
            responses,
            Arc::clone(&models),
        )
        .await;
        let tag = room.hear().await;
        models.wait_until_entered().await;
        room.hear().await;
        let last = room.hear().await;
        assert_eq!(room.waiting(), 0, "{case}: nobody has decided yet");
        models.release();
        room.settle().await;
        assert!(room.follows(&tag), "{case}");
        room.after_the_quiet_time().await;
        assert_eq!(
            room.replies(),
            ["409.", "When a precondition failed."],
            "{case}"
        );
        assert!(room.speakers().contains(&last.subject), "{case}");
        let requests = models.requests();
        let first = models.prompt(requests - 2);
        assert!(
            !first.iter().any(|(_, said)| said.contains("the upload")),
            "{case}: {first:?}"
        );
        let prompt = models.prompt(requests - 1);
        for said in [
            "409 or 412 here?",
            "on the upload",
            "when would you pick 412",
        ] {
            said_once(&prompt, said, &case);
        }
        room.after_the_quiet_time().await;
        assert_eq!(models.requests(), requests, "{case}: the lines are spent");
        let kept = match place {
            Place::Public => Vec::new(),
            Place::Private | Place::Group => vec![
                (ASKED.to_owned(), Vec::new()),
                (THIRD.to_owned(), vec![SECOND.to_owned()]),
            ],
        };
        assert_eq!(shared_history(directory.path()), kept, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_posted_while_slack_is_still_being_tidied_starts_a_turn() {
    for place in PLACES {
        let case = format!("{place:?}");
        let directory = temporary();
        let models = ModelScript::new([answer("409."), answer("When a precondition failed.")]);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
            ],
            stays(2),
            Arc::clone(&models),
        )
        .await;
        let (tidying, tidied) = room.driver.hold(Step::Cleanup);
        room.hear().await;
        reached(tidying).await;
        assert_eq!(room.replies(), ["409."]);
        room.hear().await;
        tidied.send(()).unwrap();
        room.settle().await;
        room.after_the_quiet_time().await;
        assert_eq!(
            room.replies(),
            ["409.", "When a precondition failed."],
            "{case}"
        );
        said_once(&models.prompt(1), "409 or 412 here?", &case);
        said_once(&models.prompt(1), "and 412?", &case);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_posted_while_slack_is_asked_where_an_answers_file_landed_starts_a_turn() {
    for place in PLACES {
        let directory = temporary();
        let grants = ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper"), capability(STAY)],
            vec!["probe".to_owned(), "follow".to_owned()],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        );
        let chart = match place {
            Place::Public | Place::Private => 1,
            Place::Group => 1001,
        };
        let (entered, looking) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let models = ModelScript::new([
            script_call("probe upper --text chart"),
            script_call("probe upper --text send"),
            answer("409, as charted."),
            answer("When a precondition failed."),
        ]);
        let mut room = Room::open_as(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
            ],
            vec![
                plain_response(grants),
                plain_response(upper_proposal("chart")),
                asset_response(b"\x89PNG\r\n\x1a\nchart", "image/png"),
                plain_response(upper_proposal("send")),
                queued_response(chart),
                plain_response(listing(&[STAY])),
            ],
            Arc::clone(&models),
            Some(Lookup {
                entered,
                release: held,
            }),
        )
        .await;
        room.hear().await;
        reached(looking).await;
        room.hear().await;
        assert_eq!(models.requests(), 3, "{place:?}");
        release.send(()).unwrap();
        room.settle().await;
        room.after_the_quiet_time().await;
        assert_eq!(models.requests(), 4, "{place:?}");
        let calls = room.http.calls();
        assert!(
            calls
                .iter()
                .any(|(path, body)| path == "/api/chat.postMessage"
                    && body.contains("When a precondition failed.")),
            "{place:?}: {calls:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_untagged_line_waits_for_the_last_request_that_can_still_bring_an_answer() {
    for (place, second_answers) in PLACES
        .into_iter()
        .flat_map(|place| [true, false].map(|answers| (place, answers)))
    {
        let case = format!("{place:?}, the second turn answers: {second_answers}");
        let directory = temporary();
        let mut script = vec![None, second_answers.then(|| answer("409."))];
        if second_answers {
            script.push(Some(answer("When a precondition failed.")));
        }
        let models = ModelScript::scripted(script);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "<@u0botbot> which of the two?"),
                place.reply(CAROL, THIRD, "and when would you pick 412 instead?"),
            ],
            stays(3),
            Arc::clone(&models),
        )
        .await;
        let (failing, release) = room.driver.hold(Step::Reply);
        let tag = room.hear().await;
        reached(failing).await;
        room.hear().await;
        room.hear().await;
        release.send(()).unwrap();
        room.settle().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.follows(&tag), second_answers, "{case}");
        assert!(!room.runner.gate.has_session(&tag), "{case}");
        if second_answers {
            assert_eq!(models.requests(), 3, "{case}");
            said_once(&models.prompt(2), "when would you pick 412", &case);
        } else {
            assert_eq!(models.requests(), 2, "{case}");
            assert_eq!(room.waiting(), 0, "{case}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_to_a_tag_that_waited_for_a_place_follows_too() {
    let directory = temporary();
    let place = Place::Private;
    let models = ModelScript::new([answer("409."), answer("When a precondition failed.")]);
    let mut room = Room::open(
        directory.path(),
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "and 412?"),
        ],
        stays(2),
        Arc::clone(&models),
    )
    .await;
    let taken = room.take_every_place();
    let tag = room.hear().await;
    room.hear().await;
    drop(taken);
    room.settle().await;
    room.after_the_quiet_time().await;
    assert!(room.follows(&tag));
    assert_eq!(room.replies(), ["409.", "When a precondition failed."]);
    said_once(&models.prompt(1), "and 412?", "private");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leave_in_the_answering_turn_starts_no_follow_and_keeps_the_asker_heard() {
    for place in PLACES {
        let directory = temporary();
        let mut responses = Vec::from(leaves());
        responses.push(listing(&["cli-probe.upper"]));
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
                place.reply(ALICE, THIRD, "and 428?"),
            ],
            responses,
            ModelScript::new([
                script_call("follow leave"),
                answer("409."),
                answer("When a header is missing."),
            ]),
        )
        .await;
        let tag = room.turn().await;
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        room.turn().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.replies(), ["409."], "{place:?}");
        room.turn().await;
        room.after_the_quiet_time().await;
        // Nobody owns a thread of a group direct message.
        let own: &[&str] = match place {
            Place::Public | Place::Private => &["409.", "When a header is missing."],
            Place::Group => &["409."],
        };
        assert_eq!(room.replies(), own, "{place:?}");
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leave_in_a_followed_chat_ends_it_for_the_asker_too() {
    for place in PLACES {
        let directory = temporary();
        let mut responses = stays(1);
        responses.extend(leaves());
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(ALICE, SECOND, "<@u0botbot> thanks, you can go"),
                place.reply(ALICE, THIRD, "Bob, lunch?"),
                place.reply(BOB, FOURTH, "sure"),
            ],
            responses,
            ModelScript::new([answer("409."), script_call("follow leave"), answer("Bye.")]),
        )
        .await;
        let tag = room.turn().await;
        assert!(room.follows(&tag));
        room.turn().await;
        assert_eq!(room.replies(), ["409.", "Bye."]);
        for _ in 0..2 {
            room.turn().await;
            room.after_the_quiet_time().await;
        }
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        assert_eq!(room.replies(), ["409.", "Bye."], "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_speaker_without_the_stay_grant_starts_no_follow() {
    for place in PLACES {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
            ],
            vec![listing(&["cli-probe.upper"])],
            ModelScript::new([answer("409.")]),
        )
        .await;
        let tag = room.turn().await;
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        room.turn().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.replies(), ["409."], "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_follow_an_answer_starts_survives_a_restart() {
    for place in PLACES {
        let directory = temporary();
        {
            let mut room = Room::open(
                directory.path(),
                vec![place.tag(ALICE, ASKED)],
                stays(1),
                ModelScript::new([answer("409.")]),
            )
            .await;
            room.turn().await;
        }
        let mut room = Room::open(
            directory.path(),
            vec![place.reply(BOB, SECOND, "and 412?")],
            stays(1),
            ModelScript::new([answer("When a precondition failed.")]),
        )
        .await;
        room.turn().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.replies(), ["When a precondition failed."], "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_with_buttons_is_an_answer_that_starts_a_follow() {
    let directory = temporary();
    let place = Place::Public;
    let (entered, _looking) = tokio::sync::oneshot::channel();
    let (_release, held) = std::sync::mpsc::channel();
    let mut room = Room::open_as(
        directory.path(),
        SlackExperience::Agent,
        vec![place.tag(ALICE, ASKED)],
        stays(1).into_iter().map(plain_response).collect(),
        ModelScript::new([script_call("ask 'Which one?' 409 412")]),
        Some(Lookup {
            entered,
            release: held,
        }),
    )
    .await;
    let tag = room.turn().await;
    let calls = room.http.calls();
    assert!(
        calls.iter().any(
            |(path, body)| path == "/api/chat.postMessage" && body.contains("dekopon-answer-0")
        ),
        "{calls:?}"
    );
    assert!(room.follows(&tag));
}

struct Outcome {
    table: Arc<FollowTable>,
    ticket: FollowTicket,
    replies: Vec<String>,
}

async fn answered(message: InboundMessage, model: Option<AssistantTurn>, full: bool) -> Outcome {
    let directory = temporary();
    let (broker, _asked) = stub_broker(directory.path(), stays(1)).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::scripted([model]), 4)).unwrap();
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    if full {
        for place in 0..1024 {
            table
                .stay_and_write(&place.to_string(), FollowHome::Memory, SystemTime::now())
                .unwrap();
        }
    }
    running.follow = Some(Arc::clone(&table));
    let mut route = route(model_config());
    route.transport = message.transport.clone();
    route.follow = true;
    let key = route.follow_key(&message.conversation);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::new(running),
        route,
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    Outcome {
        ticket: table.ticket(&key, SystemTime::now()),
        table,
        replies: driver.replies(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_delivered_answer_to_a_persons_tag_starts_a_follow() {
    let tag = || owned_slack_message("<@u0botbot> 409 or 412?", false);
    let from = |id: MessageId| {
        let mut message = tag();
        message.message_id = id;
        message
    };
    let mut triggered = tag();
    triggered.addressed = Some(false);
    triggered.trigger_instructions = Some(crate::transport::slack::SlackTrigger::Message(
        "review it".to_owned(),
    ));
    let mut thumbs_up = tag();
    thumbs_up.trigger_instructions = Some(crate::transport::slack::SlackTrigger::ThumbsUp(
        route(model_config()).agent,
    ));
    let mut discord = tag();
    discord.transport_kind = ChatTransportKind::Discord;
    let origin = || crate::session::JobOrigin::Restored;
    let job = dekopon_process::JobId::new(1);
    let ok = || Some(answer("409."));
    for (name, message, model, starts) in [
        ("tag", tag(), ok(), true),
        ("failed turn", tag(), None, false),
        ("declined turn", tag(), Some(decline_reply()), false),
        (
            "own untagged reply",
            owned_slack_message("and 428?", true),
            ok(),
            false,
        ),
        (
            "pressed choice",
            from(MessageId::QuestionAnswer(SECOND.to_owned())),
            ok(),
            false,
        ),
        ("trigger", triggered, ok(), false),
        ("thumbs-up", thumbs_up, ok(), false),
        ("discord", discord, ok(), false),
        (
            "wake",
            from(MessageId::Wake {
                id: dekopon_agent::wake::WakeId(1),
                notice: String::new(),
                owed: crate::wake::Owed::Turn,
                turn: crate::wake::WakeTurn::default(),
                origin: crate::wake::WakeOrigin::Scheduled,
            }),
            ok(),
            false,
        ),
        (
            "job",
            from(MessageId::Job {
                id: job,
                origin: origin(),
                agent: route(model_config()).agent,
                ended: SystemTime::now(),
                withdrawn: CancelSignal::never(),
                receipt: None,
            }),
            ok(),
            false,
        ),
        (
            "subagent",
            from(MessageId::Subagent {
                origin: origin(),
                asker: dekopon_process::SubagentId::new(job, 1),
                agent: route(model_config()).agent,
                asked: SystemTime::now(),
                ended: CancelSignal::never(),
                receipt: None,
            }),
            ok(),
            false,
        ),
    ] {
        let outcome = answered(message, model, false).await;
        assert_eq!(outcome.ticket.invitation().is_some(), starts, "{name}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_table_lets_the_answer_out_follows_nothing_and_logs_why() {
    let (capture, _guard) = capture_spans();
    let tag = owned_slack_message("<@u0botbot> 409 or 412?", false);
    let outcome = answered(tag, Some(answer("409.")), true).await;
    assert_eq!(outcome.replies, ["409."]);
    assert_eq!(outcome.ticket, FollowTicket::Absent);
    assert_eq!(
        outcome.table.active_invitations(SystemTime::now()).len(),
        1024
    );
    let refused = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("audit.event", "gateway.follow"),
            ("operation", "refused"),
            ("cause", "answer"),
            ("reason", "over-capacity"),
        ],
    );
    assert_eq!(refused.len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_later_tag_renews_the_gateways_follow_which_is_logged_apart_from_the_agents_own() {
    let place = Place::Private;
    let directory = temporary();
    let mut responses = stays(1);
    responses.extend([
        listing(&[STAY]),
        invoked(STAY, json!({})),
        ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
    ]);
    let mut room = Room::open(
        directory.path(),
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "<@u0botbot> and 412?"),
        ],
        responses,
        ModelScript::new([
            answer("409."),
            script_call("follow stay"),
            answer("When a precondition failed."),
        ]),
    )
    .await;
    let (capture, _guard) = capture_spans();
    let tag = room.turn().await;
    let started = room.ticket(&tag);
    room.turn().await;
    let renewed = room.ticket(&tag);
    assert_eq!(renewed.invitation(), started.invitation());
    assert_ne!(renewed, started, "the day starts again");
    let follows = |operation| {
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.follow"), ("operation", operation)],
            )
            .iter()
            .map(|follow| follow.field("cause").map(str::to_owned))
            .collect::<Vec<_>>()
    };
    assert_eq!(follows("invited"), [Some("answer".to_owned()), None]);
    assert_eq!(follows("refreshed"), [Some("answer".to_owned())]);
}

#[derive(Clone, Copy, Debug)]
enum Said {
    Stop,
    Mute,
    ThumbsDown,
}

impl Said {
    fn in_chat(self, place: Place, user: &str, ts: &str) -> Value {
        match self {
            Self::Stop => place.reply(user, ts, "stop"),
            Self::Mute => place.reply(user, ts, "mute"),
            Self::ThumbsDown => place.thumbs_down(user, ts),
        }
    }
}

fn stops() -> impl Iterator<Item = (Place, Said)> {
    PLACES
        .into_iter()
        .flat_map(|place| [Said::Stop, Said::Mute, Said::ThumbsDown].map(|said| (place, said)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bystanders_stop_lets_earlier_requests_be_answered_but_only_a_later_tag_follows() {
    for (place, said) in stops() {
        let case = format!("{place:?} {said:?}");
        let directory = temporary();
        let mut again = said.in_chat(place, CAROL, THIRD);
        again["envelope_id"] = json!("redelivered");
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "<@u0botbot> and 412?"),
                said.in_chat(place, CAROL, THIRD),
                place.reply(CAROL, FOURTH, "lunch?"),
                place.reply(BOB, FIFTH, "<@u0botbot> and 410?"),
                again,
                place.reply(CAROL, "1700000000.000006", "410 it is"),
            ],
            stays(3),
            ModelScript::new(["409.", "412.", "410."].map(answer)),
        )
        .await;
        let (replying, release) = room.driver.hold(Step::Reply);
        let tag = room.hear().await;
        reached(replying).await;
        room.hear().await;
        room.hear_a_stop().await;
        room.hear().await;
        release.send(()).unwrap();
        room.settle().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.replies(), ["409.", "412."], "{case}");
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{case}");
        room.turn().await;
        assert!(room.follows(&tag), "{case}: a later tag invites again");
        // Slack may send the second copy of a stop that was handled, or the reader may drop it.
        let _taken = room.take_every_place();
        loop {
            let event = room.event().await;
            let last = matches!(&event, TransportEvent::Message(line)
                if line.text.contains("410 it is"));
            room.deliver(event);
            if last {
                break;
            }
        }
        assert_eq!(room.waiting(), 1, "{case}: still followed");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_typed_stop_ends_only_its_speakers_request_and_nobody_elses_answer_follows() {
    for place in PLACES {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "<@u0botbot> and 412?"),
                place.reply(BOB, THIRD, "stop"),
            ],
            stays(1),
            ModelScript::new([answer("409.")]),
        )
        .await;
        let (replying, release) = room.driver.hold(Step::Reply);
        let tag = room.hear().await;
        reached(replying).await;
        room.hear().await;
        room.hear_a_stop().await;
        release.send(()).unwrap();
        room.settle().await;
        let replies = room.replies();
        assert!(
            replies.contains(&"409.".to_owned()),
            "{place:?}: {replies:?}"
        );
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pressed_stop_takes_nobody_elses_right_to_be_followed() {
    for place in [Place::Public, Place::Private] {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "<@u0botbot> and 412?"),
                place.pressed_stop(BOB),
            ],
            stays(1),
            ModelScript::new([answer("409.")]),
        )
        .await;
        let (replying, release) = room.driver.hold(Step::Reply);
        let tag = room.hear().await;
        reached(replying).await;
        room.hear().await;
        room.press_stop().await;
        release.send(()).unwrap();
        room.settle().await;
        let mut replies = room.replies();
        replies.sort();
        assert_eq!(replies, ["409.", STOPPED_REPLY], "{place:?}");
        assert!(room.follows(&tag), "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_its_asker_stops_from_slack_starts_no_follow() {
    for place in PLACES {
        let directory = temporary();
        let models = InterruptibleModel::new([answer("409.")]);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
                place.pressed_stop(ALICE),
            ],
            stays(1),
            Arc::clone(&models),
        )
        .await;
        let tag = room.hear().await;
        models.wait_until_entered().await;
        room.hear().await;
        room.press_stop().await;
        room.settle().await;
        room.after_the_quiet_time().await;
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        assert_eq!(room.replies(), [STOPPED_REPLY], "{place:?}");
        assert!(!room.runner.gate.has_session(&tag), "{place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_that_lands_while_the_follow_is_saved_still_wins() {
    for place in PLACES {
        let directory = temporary();
        {
            let mut room = Room::open(
                directory.path(),
                vec![place.tag(ALICE, ASKED), place.reply(BOB, SECOND, "stop")],
                stays(1),
                ModelScript::new([answer("409.")]),
            )
            .await;
            let (replying, release_reply) = room.driver.hold(Step::Reply);
            let tag = room.hear().await;
            reached(replying).await;
            // Slack delivered it before the follow began, and it's handled after that.
            let stop = room.event().await;
            let (locked, ready) = tokio::sync::oneshot::channel();
            let (release, held) = std::sync::mpsc::sync_channel(1);
            let store = Arc::clone(&room.store);
            let blocker = tokio::task::spawn_blocking(move || {
                let _guard = store.hold_for_test();
                locked.send(()).unwrap();
                held.recv_timeout(LIMIT).unwrap();
            });
            ready.await.unwrap();
            release_reply.send(()).unwrap();
            yield_until("the answer started the follow", || room.follows(&tag)).await;
            room.deliver(stop);
            assert!(!room.follows(&tag), "{place:?}");
            release.send(()).unwrap();
            blocker.await.unwrap();
            room.settle().await;
            assert_eq!(room.replies(), ["409."]);
            assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        }
        let mut room = Room::open(
            directory.path(),
            vec![place.reply(CAROL, THIRD, "lunch?")],
            Vec::new(),
            ModelScript::forbidden(),
        )
        .await;
        let line = room.turn().await;
        assert_eq!(
            room.ticket(&line),
            FollowTicket::Absent,
            "{place:?}: nothing was saved"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_with_nothing_to_stop_starts_no_follow() {
    for (place, word) in PLACES
        .into_iter()
        .flat_map(|place| ["stop", "mute"].map(|word| (place, word)))
    {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            vec![
                place.post(ALICE, ASKED, None, &format!("<@u0botbot> {word}")),
                place.reply(ALICE, SECOND, "<@u0botbot> and 428?"),
            ],
            stays(2),
            ModelScript::new([answer("OK."), answer("428.")]),
        )
        .await;
        let stop = room.turn().await;
        assert_eq!(room.ticket(&stop), FollowTicket::Absent, "{place:?} {word}");
        let tag = room.turn().await;
        assert!(room.follows(&tag), "{place:?} {word}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_that_joins_the_running_turn_after_a_stop_follows_again() {
    for place in PLACES {
        let directory = temporary();
        let models = InterruptibleModel::new([answer("409."), answer("412.")]);
        let mut room = Room::open(
            directory.path(),
            vec![
                place.tag(ALICE, ASKED),
                place.reply(CAROL, SECOND, "stop"),
                place.reply(ALICE, THIRD, "<@u0botbot> and 412?"),
            ],
            stays(1),
            Arc::clone(&models),
        )
        .await;
        let tag = room.hear().await;
        models.wait_until_entered().await;
        room.hear_a_stop().await;
        room.hear().await;
        if models.interrupted.load(Ordering::SeqCst) == 0 {
            models.release();
        }
        room.settle().await;
        assert_eq!(room.replies().last().unwrap(), "412.", "{place:?}");
        assert!(room.follows(&tag), "{place:?}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_line_that_nobody_listens_to_is_not_logged_above_debug() {
    let place = Place::Public;
    let directory = temporary();
    let models = ModelScript::scripted([None]);
    let mut room = Room::open(
        directory.path(),
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "UNHEARD during the turn"),
            place.reply(BOB, THIRD, "UNHEARD after it"),
        ],
        stays(1),
        models,
    )
    .await;
    let (failing, release) = room.driver.hold(Step::Reply);
    room.hear().await;
    reached(failing).await;
    let (capture, _guard) = capture_spans();
    let loud = || {
        capture
            .records()
            .into_iter()
            .filter(|record| match record {
                Record::Event { level, .. } => !matches!(*level, "DEBUG" | "TRACE"),
                Record::Span { .. } => false,
            })
            .count()
    };
    room.hear().await;
    assert_eq!(loud(), 0, "{}", capture.events_text());
    drop(_guard);
    release.send(()).unwrap();
    room.settle().await;
    let (capture, _guard) = capture_spans();
    room.hear().await;
    let ignored = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("event", "gateway_message_ignored"),
            ("reason", "not-addressed"),
        ],
    );
    assert_eq!(ignored.len(), 1);
    assert!(
        ignored
            .iter()
            .all(|record| matches!(record, Record::Event { level: "DEBUG", .. }))
    );
    assert!(
        !capture.events_text().contains("INFO"),
        "{}",
        capture.events_text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preview_that_slack_adds_late_reaches_an_untagged_line_that_still_waits() {
    let place = Place::Private;
    let directory = temporary();
    let models = InterruptibleModel::new([answer("409."), answer("As quoted.")]);
    let mut unfurled = channel_message(BOB, SECOND, Some(ASKED), "see this");
    unfurled["attachments"] = json!([{
        "is_msg_unfurl": true,
        "from_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
        "author_id": "UORIGINAL", "channel_id": "CORIGINAL", "ts": "1700000000.000100",
        "text": "QUOTED-412",
    }]);
    let (channel, kind) = place.channel();
    let late = json!({"type": "message", "subtype": "message_changed", "channel": channel,
        "channel_type": kind, "ts": THIRD, "message": unfurled});
    let mut room = Room::open(
        directory.path(),
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "see this"),
            events_envelope("late", late),
        ],
        stays(2),
        Arc::clone(&models),
    )
    .await;
    room.hear().await;
    models.wait_until_entered().await;
    room.hear().await;
    let TransportEvent::LateForward(late) = room.event().await else {
        panic!("Slack added the preview");
    };
    assert!(room.runner.gate.enrich(late).is_ok());
    models.release();
    room.settle().await;
    room.after_the_quiet_time().await;
    assert_eq!(room.replies(), ["409.", "As quoted."]);
    let prompt = models.prompt(1);
    assert!(
        prompt.iter().any(|(_, said)| said.contains("QUOTED-412")),
        "{prompt:?}"
    );
}
