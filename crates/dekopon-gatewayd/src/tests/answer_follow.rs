use super::*;
use crate::{
    follow::{Debounce, FollowHome, FollowTable, FollowTicket, STAY},
    gateway::{CurrentGeneration, Gateway},
    transport::slack::SlackTransport,
};
use dekopon_broker_protocol::ChatTransportKind;

const ALICE: &str = "u0alice";
const BOB: &str = "u0bob";
const ASKED: &str = "1700000000.000001";
const SECOND: &str = "1700000000.000002";
const THIRD: &str = "1700000000.000003";
const FOURTH: &str = "1700000000.000004";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
    Public,
    Private,
    Group,
}

const PLACES: [Place; 3] = [Place::Public, Place::Private, Place::Group];

impl Place {
    fn post(self, user: &str, ts: &str, root: Option<&str>, text: &str) -> Value {
        let (channel, kind) = match self {
            Self::Public => ("c0123abc", "channel"),
            Self::Private => ("g0123abc", "group"),
            Self::Group => ("g0123abc", "mpim"),
        };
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
}

fn listing(granted: &str) -> ResponseEnvelope {
    listing_all(&[granted])
}

fn listing_all(granted: &[&str]) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        granted.iter().map(|id| capability(id)).collect(),
        vec!["follow".to_owned()],
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    )
}

fn leaves() -> [ResponseEnvelope; 2] {
    [
        ResponseEnvelope::command_run(
            serde_json::from_value(
                json!({"outcome": "proposed", "capability": crate::follow::LEAVE, "input": {}}),
            )
            .unwrap(),
        ),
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
            tokio::time::timeout(Duration::from_secs(10), hold.release)
                .await
                .expect("the test releases the driver")
                .unwrap();
        }
    }

    fn replies(&self) -> Vec<String> {
        self.recording.replies()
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

struct Lookup {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

fn with_uploads(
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
                        .recv_timeout(Duration::from_secs(20))
                        .expect("the test releases the lookup");
                }
            });
            let share = json!([{"ts": "1700000000.000090", "thread_ts": ASKED}]);
            json!({"ok": true, "file": {"shares": {"public": {"c0123abc": share},
                "private": {"g0123abc": share}}}})
        }
        _ => api(path, body),
    }
}

async fn reached(step: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(Duration::from_secs(10), step)
        .await
        .expect("the driver reaches the held step")
        .unwrap();
}

struct Room {
    _broker: tempfile::TempDir,
    http: HttpMock,
    table: Arc<FollowTable>,
    routes: Arc<RoutingTable>,
    running: Arc<SessionRunner>,
    gateway: Gateway,
    transport: SlackTransport,
    driver: Arc<RoomDriver>,
    models: Arc<ModelScript>,
    asked: mpsc::UnboundedReceiver<RequestEnvelope>,
    pending: Debounce,
    sessions: tokio::task::JoinSet<()>,
    stops: tokio::task::JoinSet<()>,
}

impl Room {
    async fn open(
        directory: &Path,
        experience: SlackExperience,
        frames: Vec<Value>,
        responses: Vec<ResponseEnvelope>,
        models: Arc<ModelScript>,
    ) -> Self {
        let responses = responses.into_iter().map(plain_response).collect();
        Self::open_over(directory, experience, frames, responses, models, None).await
    }

    async fn open_over(
        directory: &Path,
        experience: SlackExperience,
        frames: Vec<Value>,
        responses: Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>,
        models: Arc<ModelScript>,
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
        let table = Arc::new(FollowTable::restored(
            store.clone(),
            restored.follows,
            SystemTime::now(),
        ));
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".to_owned()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let socket = spawn_socket_mock(frames);
        let base = Arc::new(std::sync::OnceLock::<String>::new());
        let http = spawn_http_mock(with_uploads(
            slack_handler(vec![socket.url]),
            Arc::clone(&base),
            uploads,
        ));
        base.set(http.base.clone()).unwrap();
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(generation.clone());
        let identity = transport.connect().await.unwrap();
        let broker_directory = temporary();
        let (broker, asked) = stub_broker_assets(broker_directory.path(), responses).await;
        let mut running = Arc::into_inner(journaled_runner(
            broker,
            Arc::new(Arc::clone(&models)),
            &directory.join("journal"),
        ))
        .unwrap();
        running.follow = Some(Arc::clone(&table));
        running.durable = store;
        if let Some(ownership) = transport.thread_ownership() {
            running
                .thread_ownership
                .insert("scientist-slack".to_owned(), ownership);
        }
        let running = Arc::new(running);
        let driver = Arc::new(RoomDriver::default());
        let chat = if slack_itself {
            transport.driver()
        } else {
            Arc::clone(&driver) as Arc<dyn ChatDriver>
        };
        let gateway = Gateway::serving(
            Arc::clone(&running),
            generation,
            Arc::new(
                [("scientist-slack".to_owned(), identity)]
                    .into_iter()
                    .collect(),
            ),
            Arc::new(BTreeMap::from([("scientist-slack".to_owned(), chat)])),
        );
        Self {
            _broker: broker_directory,
            http,
            table,
            routes,
            running,
            gateway,
            transport,
            driver,
            models,
            asked,
            pending: Debounce::default(),
            sessions: tokio::task::JoinSet::new(),
            stops: tokio::task::JoinSet::new(),
        }
    }

    async fn hear(&mut self) -> InboundMessage {
        let message = next_message(&mut self.transport).await;
        self.gateway.dispatch_group_stop(&mut self.stops, &message);
        self.gateway
            .dispatch(&mut self.sessions, &mut self.pending, message.clone());
        message
    }

    async fn press_stop(&mut self) {
        let request = self.pressed().await;
        self.stop(&request).await;
    }

    async fn pressed(&mut self) -> crate::transport::CancelRequest {
        let event = tokio::time::timeout(Duration::from_secs(5), self.transport.next())
            .await
            .unwrap()
            .unwrap();
        let TransportEvent::CancelRequested(request) = event else {
            panic!("Slack's own Stop is a cancel request");
        };
        request
    }

    async fn stop(&mut self, request: &crate::transport::CancelRequest) {
        self.gateway
            .stop_by_button(&mut self.stops, &mut self.pending, request);
        while let Some(told) = self.stops.join_next().await {
            told.unwrap();
        }
    }

    async fn settle(&mut self) {
        while let Some(result) = self.sessions.join_next().await {
            result.expect("the turn completes");
        }
    }

    async fn turn(&mut self) -> InboundMessage {
        let message = self.hear().await;
        assert_eq!(self.sessions.len(), 1, "a turn starts at once: {message:?}");
        self.settle().await;
        message
    }

    async fn after_the_quiet_time(&mut self) {
        assert!(self.sessions.is_empty());
        let now = tokio::time::Instant::now();
        assert!(self.pending.due(now + Duration::from_secs(29)).is_empty());
        let [held] = self
            .pending
            .due(now + Duration::from_secs(31))
            .try_into()
            .expect("one held reply");
        let route = self.routes.route(&held).unwrap().clone();
        run_session(
            Arc::clone(&self.running),
            route,
            held,
            Arc::clone(&self.driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    async fn no_more(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(300), self.transport.next())
                .await
                .is_err(),
            "nothing further reaches the gateway"
        );
        assert!(self.sessions.is_empty());
        assert!(self.pending.deadline().is_none());
    }

    fn ticket(&self, message: &InboundMessage) -> FollowTicket {
        let key = self.routes.routes()[0].follow_key(&message.conversation);
        self.table.ticket(&key, SystemTime::now())
    }

    fn follows(&self, message: &InboundMessage) -> bool {
        self.ticket(message).invitation().is_some()
    }

    fn last_asker(&mut self) -> dekopon_core::AttestedSubject {
        let mut last = None;
        while let Ok(request) = self.asked.try_recv() {
            if let BrokerRequest::Capabilities {
                attestation: Some(Attestation { subjects, .. }),
                ..
            } = request.request
            {
                last = Some(subjects);
            }
        }
        last.expect("a turn asked the broker for its sender's grant")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_answer_to_a_tag_lets_a_second_persons_untagged_reply_start_a_turn() {
    for (place, experience) in PLACES.into_iter().flat_map(|place| {
        [SlackExperience::Agent, SlackExperience::Classic].map(|kind| (place, kind))
    }) {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            experience,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and when would you pick 412 instead?"),
            ],
            vec![listing(STAY), listing(STAY)],
            ModelScript::new([answer("409."), answer("When a precondition failed.")]),
        )
        .await;
        let tag = room.turn().await;
        assert!(room.follows(&tag), "{place:?} {experience:?}");
        let second = room.hear().await;
        if place == Place::Public {
            room.after_the_quiet_time().await;
        } else {
            assert_eq!(room.sessions.len(), 1);
            room.settle().await;
        }
        assert_eq!(
            room.driver.replies(),
            ["409.", "When a precondition failed."],
            "{place:?} {experience:?}"
        );
        assert_eq!(room.last_asker(), second.subject);
        let prompt = room.models.prompt(1);
        let said = |text: &str| prompt.iter().any(|(_, line)| line.contains(text));
        assert!(said("409 or 412 here?"), "{place:?}: {prompt:?}");
        assert!(said("when would you pick 412"), "{place:?}: {prompt:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_that_opens_a_thread_follows_that_thread_and_not_its_channel() {
    for place in [Place::Public, Place::Private] {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.post(BOB, SECOND, None, "lunch?"),
                place.post(ALICE, THIRD, None, "lunch!"),
            ],
            vec![listing(STAY)],
            ModelScript::new([answer("409.")]),
        )
        .await;
        let tag = room.turn().await;
        assert!(room.follows(&tag));
        room.no_more().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leave_in_the_answering_turn_starts_no_follow_and_keeps_the_asker_heard() {
    for place in PLACES {
        let directory = temporary();
        let mut responses = vec![listing_all(&[STAY, crate::follow::LEAVE])];
        responses.extend(leaves());
        responses.push(listing("cli-probe.upper"));
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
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
        if place != Place::Group {
            let own = room.turn().await;
            assert_eq!(
                own.message_id,
                MessageId::Native(THIRD.to_owned()),
                "{place:?}"
            );
            assert_eq!(room.driver.replies(), ["409.", "When a header is missing."]);
        }
        room.no_more().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leave_in_a_followed_thread_ends_it_for_the_asker_too() {
    for place in [Place::Public, Place::Private] {
        let directory = temporary();
        let mut responses = vec![listing(STAY), listing_all(&[STAY, crate::follow::LEAVE])];
        responses.extend(leaves());
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(ALICE, SECOND, "thanks, you can go"),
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
        assert_eq!(room.driver.replies(), ["409.", "Bye."]);
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        room.no_more().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_speaker_without_the_stay_grant_starts_no_follow() {
    for place in PLACES {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
                place.reply(ALICE, THIRD, "and 428?"),
            ],
            (0..2).map(|_| listing("cli-probe.upper")).collect(),
            ModelScript::new([answer("409."), answer("When a header is missing.")]),
        )
        .await;
        let tag = room.turn().await;
        if place != Place::Group {
            let own = room.turn().await;
            assert_eq!(own.message_id, MessageId::Native(THIRD.to_owned()));
        }
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        room.no_more().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_follow_an_answer_starts_survives_a_restart() {
    for place in PLACES {
        let directory = temporary();
        {
            let mut room = Room::open(
                directory.path(),
                SlackExperience::Agent,
                vec![place.tag(ALICE, ASKED)],
                vec![listing(STAY)],
                ModelScript::new([answer("409.")]),
            )
            .await;
            room.turn().await;
        }
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![place.reply(BOB, SECOND, "and 412?")],
            vec![listing("cli-probe.upper")],
            ModelScript::new([answer("When a precondition failed.")]),
        )
        .await;
        room.hear().await;
        if place == Place::Public {
            room.after_the_quiet_time().await;
        } else {
            room.settle().await;
        }
        assert_eq!(
            room.driver.replies(),
            ["When a precondition failed."],
            "{place:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn in_a_followed_public_thread_the_asker_is_answered_at_once_and_takes_the_waiting_reply() {
    let directory = temporary();
    let place = Place::Public;
    let mut room = Room::open(
        directory.path(),
        SlackExperience::Agent,
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "we saw a 412 too"),
            place.reply(ALICE, THIRD, "so which one?"),
        ],
        (0..2).map(|_| listing(STAY)).collect(),
        ModelScript::new([answer("409."), answer("412 then.")]),
    )
    .await;
    room.turn().await;
    room.hear().await;
    assert!(room.sessions.is_empty(), "the second person's reply waits");
    assert!(room.pending.deadline().is_some());
    let own = room.turn().await;
    assert_eq!(own.message_id, MessageId::Native(THIRD.to_owned()));
    assert!(room.pending.deadline().is_none(), "no second turn waits");
    assert_eq!(room.driver.replies(), ["409.", "412 then."]);
    let prompt = room.models.prompt(1);
    assert!(
        prompt
            .iter()
            .any(|(_, text)| text.contains("we saw a 412 too"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_still_answers_the_askers_own_reply_in_a_followed_thread() {
    for place in [Place::Public, Place::Private] {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(ALICE, SECOND, "and 428?"),
            ],
            (0..2).map(|_| listing(STAY)).collect(),
            ModelScript::scripted([Some(answer("409.")), None]),
        )
        .await;
        room.turn().await;
        let own = room.turn().await;
        assert_eq!(own.message_id, MessageId::Native(SECOND.to_owned()));
        assert_eq!(
            room.driver.replies().len(),
            2,
            "{place:?}: the failure is posted"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_from_a_held_reply_leaves_its_senders_next_reply_held() {
    let directory = temporary();
    let place = Place::Public;
    let mut room = Room::open(
        directory.path(),
        SlackExperience::Agent,
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "and 412?"),
            place.reply(BOB, THIRD, "and 428?"),
        ],
        (0..2).map(|_| listing(STAY)).collect(),
        ModelScript::new([answer("409."), answer("When a precondition failed.")]),
    )
    .await;
    room.turn().await;
    room.hear().await;
    room.after_the_quiet_time().await;
    assert_eq!(room.driver.replies().len(), 2);
    room.hear().await;
    assert!(room.sessions.is_empty());
    assert!(room.pending.deadline().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_askers_plain_reply_in_a_followed_private_thread_is_their_own_request() {
    let directory = temporary();
    let place = Place::Private;
    let mut room = Room::open(
        directory.path(),
        SlackExperience::Agent,
        vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "and 412?"),
            place.reply(ALICE, THIRD, "<@u0bob> lunch?"),
            place.reply(ALICE, FOURTH, "stop"),
        ],
        vec![listing(STAY)],
        ModelScript::new([answer("409.")]),
    )
    .await;
    room.turn().await;
    for ts in [SECOND, THIRD, FOURTH] {
        let line = next_message(&mut room.transport).await;
        assert!(
            matches!(&line.message_id, MessageId::Follow(id, _) if id == ts),
            "{line:?}"
        );
        assert!(line.slack_private_follow);
    }
}

struct Outcome {
    table: Arc<FollowTable>,
    ticket: FollowTicket,
    replies: Vec<String>,
}

async fn answered(message: InboundMessage, model: Option<AssistantTurn>, full: bool) -> Outcome {
    let directory = temporary();
    let (broker, _asked) = stub_broker(directory.path(), vec![listing(STAY)]).await;
    let models = ModelScript::scripted([model]);
    let mut running = Arc::into_inner(runner(broker, models, 4)).unwrap();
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
async fn only_an_answer_to_a_person_who_addressed_the_agent_starts_a_follow() {
    let tag = || owned_slack_message("<@u0botbot> 409 or 412?", false);
    let own = owned_slack_message("and 428?", true);
    let mut pressed = tag();
    pressed.message_id = MessageId::QuestionAnswer("1700000000.000009".to_owned());
    pressed.thread_continuation = None;
    let mut overheard = tag();
    overheard.addressed = Some(false);
    let mut triggered = overheard.clone();
    triggered.trigger_instructions = Some(crate::transport::slack::SlackTrigger::Message(
        "review it".to_owned(),
    ));
    let mut thumbs_up = tag();
    thumbs_up.trigger_instructions = Some(crate::transport::slack::SlackTrigger::ThumbsUp(
        route(model_config()).agent,
    ));
    let mut discord = tag();
    discord.transport_kind = ChatTransportKind::Discord;
    for (name, message, model, starts) in [
        ("tag", tag(), Some(answer("409.")), true),
        ("own reply", own, Some(answer("428.")), true),
        ("pressed choice", pressed, Some(answer("409.")), true),
        ("failed turn", tag(), None, false),
        ("declined turn", tag(), Some(decline_reply()), false),
        ("overheard line", overheard, Some(answer("409.")), false),
        ("trigger", triggered, Some(answer("409.")), false),
        ("thumbs-up", thumbs_up, Some(answer("409.")), false),
        ("discord", discord, Some(answer("409.")), false),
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

struct StoppedWhileAnswering {
    table: Arc<FollowTable>,
    key: String,
    stops: bool,
}

#[async_trait]
impl ChatDriver for StoppedWhileAnswering {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        RecordingDriver::default().attachments_per_reply()
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        if self.stops {
            self.table.note_stop(&self.key, tokio::time::Instant::now());
            self.table.leave(&self.key).unwrap();
        }
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_answer_renews_the_follow_it_began_under_but_not_one_stopped_meanwhile() {
    for (followed, stops) in [(false, false), (true, false), (true, true)] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, _asked) = stub_broker(directory.path(), vec![listing(STAY)]).await;
        let mut running =
            Arc::into_inner(runner(broker, ModelScript::new([answer("409.")]), 4)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let message = owned_slack_message("<@u0botbot> 409 or 412?", false);
        let mut route = route(model_config());
        route.transport = message.transport.clone();
        route.follow = true;
        let key = route.follow_key(&message.conversation);
        if followed {
            table
                .stay_and_write(
                    &key,
                    FollowHome::Memory,
                    SystemTime::now() - Duration::from_secs(3600),
                )
                .unwrap();
        }
        let before = table.ticket(&key, SystemTime::now());
        running.follow = Some(Arc::clone(&table));
        run_session(
            Arc::new(running),
            route,
            message,
            Arc::new(StoppedWhileAnswering {
                table: Arc::clone(&table),
                key: key.clone(),
                stops,
            }) as Arc<dyn ChatDriver>,
        )
        .await;
        let after = table.ticket(&key, SystemTime::now());
        let marked = |operation| {
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("audit.event", "gateway.follow"),
                        ("cause", "answer"),
                        ("operation", operation),
                    ],
                )
                .len()
        };
        assert_eq!(marked("invited"), usize::from(!followed));
        if stops {
            assert_eq!(after, FollowTicket::Absent);
            assert_eq!(marked("refreshed"), 0);
        } else if followed {
            assert_eq!(after.invitation(), before.invitation());
            assert_ne!(after, before, "the day starts again");
            assert_eq!(marked("refreshed"), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_posted_while_slack_is_still_being_tidied_starts_a_turn() {
    for (place, experience) in PLACES.into_iter().flat_map(|place| {
        [SlackExperience::Agent, SlackExperience::Classic].map(|kind| (place, kind))
    }) {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            experience,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "and 412?"),
            ],
            (0..2).map(|_| listing(STAY)).collect(),
            ModelScript::new([answer("409."), answer("When a precondition failed.")]),
        )
        .await;
        let (tidying, tidied) = room.driver.hold(Step::Cleanup);
        room.hear().await;
        reached(tidying).await;
        assert_eq!(room.driver.replies(), ["409."]);
        room.hear().await;
        tidied.send(()).unwrap();
        room.settle().await;
        assert_eq!(
            room.driver.replies(),
            ["409.", "When a precondition failed."],
            "{place:?} {experience:?}"
        );
        let prompt = room.models.prompt(1);
        assert!(
            prompt
                .iter()
                .any(|(_, line)| line.contains("409 or 412 here?")),
            "{place:?}: {prompt:?}"
        );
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
        let mut room = Room::open_over(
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
                plain_response(listing(STAY)),
            ],
            ModelScript::new([
                script_call("probe upper --text chart"),
                script_call("probe upper --text send"),
                answer("409, as charted."),
                answer("When a precondition failed."),
            ]),
            Some(Lookup {
                entered,
                release: held,
            }),
        )
        .await;
        room.hear().await;
        reached(looking).await;
        room.hear().await;
        assert_eq!(
            room.models.requests(),
            3,
            "{place:?}: the next turn waits until the file's message can be edited"
        );
        release.send(()).unwrap();
        room.settle().await;
        assert_eq!(room.models.requests(), 4, "{place:?}");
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
async fn a_pressed_stop_on_a_waiting_request_puts_the_held_reply_back_while_the_chat_is_followed() {
    for (text, ended) in [
        ("so which one?", false),
        ("<@u0botbot> so which one?", false),
        ("so which one?", true),
    ] {
        let directory = temporary();
        let place = Place::Public;
        let mut frames = vec![
            place.tag(ALICE, ASKED),
            place.reply(BOB, SECOND, "we saw a 412 too"),
            place.reply(ALICE, THIRD, text),
        ];
        if ended {
            frames.push(place.reply("u0carol", FOURTH, "stop"));
        }
        frames.push(events_envelope(
            "pressed",
            json!({"type": "agent_session_stopped", "channel": "c0123abc",
                "thread_ts": ASKED, "user": ALICE}),
        ));
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            frames,
            (0..2).map(|_| listing(STAY)).collect(),
            ModelScript::new([answer("409."), answer("412 then.")]),
        )
        .await;
        room.turn().await;
        let held = room.hear().await;
        assert!(room.pending.deadline().is_some());
        room.running.gate.resize(1);
        let taken = room
            .running
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free");
        let asked = room.hear().await;
        assert!(room.running.gate.waits_in_line(&asked), "{text}");
        assert!(room.pending.deadline().is_none(), "the request took it");
        if ended {
            room.hear().await;
            assert!(!room.follows(&asked));
        }
        room.press_stop().await;
        room.settle().await;
        let stopped = crate::session::STOPPED_REPLY;
        assert_eq!(room.driver.replies(), ["409.", stopped], "{text}");
        drop(taken);
        if ended {
            assert!(room.pending.deadline().is_none());
            continue;
        }
        room.after_the_quiet_time().await;
        assert_eq!(room.driver.replies(), ["409.", stopped, "412 then."]);
        assert_eq!(room.last_asker(), held.subject);
        let prompt = room.models.prompt(1);
        let said = |text: &str| prompt.iter().any(|(_, line)| line.contains(text));
        assert!(said("we saw a 412 too"), "{prompt:?}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Seat {
    Waiting,
    JustGiven,
}

// One thread, so a place given just before the stop is still unclaimed when the stop lands.
#[tokio::test]
async fn a_pressed_stop_on_a_waiting_request_keeps_the_replies_that_came_after_it() {
    let requests = [
        (Place::Public, "so which one?"),
        (Place::Public, "<@u0botbot> so which one?"),
        (Place::Private, "so which one?"),
        (Place::Private, "<@u0botbot> so which one?"),
        (Place::Group, "<@u0botbot> so which one?"),
    ];
    for ((place, text), seat) in requests
        .into_iter()
        .flat_map(|request| [Seat::Waiting, Seat::JustGiven].map(|seat| (request, seat)))
    {
        let case = format!("{place:?} {text} {seat:?}");
        let directory = temporary();
        let mut frames = vec![place.tag(ALICE, ASKED)];
        // Only a public thread holds a reply back before the request.
        if place == Place::Public {
            frames.push(place.reply(BOB, "1700000000.0000015", "we saw a 412 too"));
        }
        frames.extend([
            place.reply(ALICE, SECOND, text),
            place.reply(BOB, THIRD, "it was on the upload"),
            place.reply("u0carol", FOURTH, "and once on the delete"),
            events_envelope(
                "pressed",
                json!({"type": "agent_session_stopped", "channel": match place {
                    Place::Public => "c0123abc",
                    Place::Private | Place::Group => "g0123abc",
                }, "thread_ts": ASKED, "user": ALICE}),
            ),
        ]);
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            frames,
            (0..2).map(|_| listing(STAY)).collect(),
            ModelScript::new([answer("409."), answer("412 then.")]),
        )
        .await;
        room.turn().await;
        if place == Place::Public {
            room.hear().await;
        }
        room.running.gate.resize(1);
        let taken = room
            .running
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free");
        let asked = room.hear().await;
        assert!(room.running.gate.waits_in_line(&asked), "{case}");
        room.hear().await;
        let last = room.hear().await;
        assert!(room.pending.deadline().is_none(), "{case}: both joined it");
        let request = room.pressed().await;
        let taken = match seat {
            Seat::Waiting => Some(taken),
            Seat::JustGiven => {
                drop(taken);
                None
            }
        };
        room.stop(&request).await;
        room.settle().await;
        assert!(!room.running.gate.has_session(&asked), "{case}");
        drop(taken);
        assert_eq!(
            room.driver.replies(),
            ["409.", crate::session::STOPPED_REPLY],
            "{case}"
        );
        room.after_the_quiet_time().await;
        assert_eq!(room.models.requests(), 2, "{case}");
        assert_eq!(room.last_asker(), last.subject, "{case}");
        let prompt = room.models.prompt(1);
        let at = |text: &str| {
            let said: Vec<_> = prompt
                .iter()
                .enumerate()
                .flat_map(|(line, (_, words))| {
                    words.match_indices(text).map(move |(at, _)| (line, at))
                })
                .collect();
            assert_eq!(said.len(), 1, "{case}: {text}: {prompt:?}");
            said[0]
        };
        let (upload, delete) = (at("on the upload"), at("once on the delete"));
        assert!(upload < delete, "{case}: {prompt:?}");
        if place == Place::Public {
            assert!(at("we saw a 412 too") < upload, "{case}: {prompt:?}");
        }
    }
}

#[tokio::test]
async fn a_typed_stop_that_may_not_end_the_follow_keeps_a_teammates_queued_reply() {
    for (outcome, kept) in [
        (InvocationOutcome::Denied, true),
        (InvocationOutcome::Succeeded, false),
    ] {
        let directory = temporary();
        let place = Place::Group;
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(ALICE, SECOND, "<@u0botbot> so which one?"),
                place.reply(BOB, THIRD, "we saw a 412 too"),
                place.reply(ALICE, FOURTH, "stop"),
            ],
            vec![
                listing(STAY),
                ResponseEnvelope::invocation(
                    record_result(outcome, None),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                ),
                listing(STAY),
            ],
            ModelScript::new([answer("409."), answer("412 then.")]),
        )
        .await;
        let tag = room.turn().await;
        room.running.gate.resize(1);
        let taken = room
            .running
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free");
        room.hear().await;
        let teammate = room.hear().await;
        room.hear().await;
        while let Some(told) = room.stops.join_next().await {
            told.unwrap();
        }
        room.settle().await;
        drop(taken);
        assert_eq!(room.follows(&tag), kept);
        if kept {
            room.after_the_quiet_time().await;
            assert_eq!(room.last_asker(), teammate.subject);
        }
        assert_eq!(room.models.requests(), if kept { 2 } else { 1 });
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_made_before_a_stop_is_answered_but_only_a_later_tag_follows_again() {
    for (place, own) in [
        (Place::Public, "<@u0botbot> and 428?"),
        (Place::Public, "and 428?"),
        (Place::Private, "<@u0botbot> and 428?"),
        (Place::Private, "and 428?"),
        (Place::Group, "<@u0botbot> and 428?"),
    ] {
        let directory = temporary();
        let mut responses = vec![listing(STAY), listing(STAY)];
        if place != Place::Public {
            responses.push(ResponseEnvelope::invocation(
                record_success(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ));
        }
        responses.extend((0..2).map(|_| listing(STAY)));
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(ALICE, SECOND, own),
                place.reply(BOB, THIRD, "<@u0botbot> and 412?"),
                place.reply("u0carol", FOURTH, "stop"),
                place.reply(BOB, "1700000000.000005", "<@u0botbot> and 410?"),
            ],
            responses,
            ModelScript::new(["409.", "428.", "412.", "410."].map(answer)),
        )
        .await;
        let tag = room.turn().await;
        let (replying, release) = room.driver.hold(Step::Reply);
        room.hear().await;
        reached(replying).await;
        room.hear().await;
        room.hear().await;
        while let Some(stopped) = room.stops.join_next().await {
            stopped.unwrap();
        }
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        release.send(()).unwrap();
        room.settle().await;
        assert_eq!(room.driver.replies(), ["409.", "428.", "412."], "{place:?}");
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
        room.turn().await;
        assert!(room.follows(&tag), "{place:?}: a later tag invites again");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_with_nothing_to_stop_starts_no_follow() {
    for (place, word) in PLACES
        .into_iter()
        .flat_map(|place| ["stop", "mute"].map(|word| (place, word)))
    {
        let directory = temporary();
        let mut frames = vec![place.post(ALICE, ASKED, None, &format!("<@u0botbot> {word}"))];
        let mut turns = 1;
        if place != Place::Group && word == "mute" {
            frames.push(place.reply(ALICE, SECOND, word));
            turns += 1;
        }
        frames.push(place.reply(ALICE, THIRD, "<@u0botbot> and 428?"));
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            frames,
            (0..=turns).map(|_| listing(STAY)).collect(),
            ModelScript::new((0..=turns).map(|_| answer("OK."))),
        )
        .await;
        for _ in 0..turns {
            let stop = room.turn().await;
            assert_eq!(room.ticket(&stop), FollowTicket::Absent, "{place:?} {word}");
        }
        assert_eq!(room.driver.replies().len(), turns);
        let tag = room.turn().await;
        assert!(room.follows(&tag), "{place:?} {word}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_refused_for_lack_of_room_leaves_the_waiting_reply_its_own_turn() {
    for text in ["so which one?", "<@u0botbot> so which one?"] {
        let directory = temporary();
        let place = Place::Public;
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![
                place.tag(ALICE, ASKED),
                place.reply(BOB, SECOND, "we saw a 412 too"),
                place.reply(ALICE, THIRD, text),
            ],
            (0..2).map(|_| listing(STAY)).collect(),
            ModelScript::new([answer("409."), answer("412 then.")]),
        )
        .await;
        room.turn().await;
        let held = room.hear().await;
        let due = room.pending.deadline();
        assert!(due.is_some());
        room.running.gate.resize(0);
        room.turn().await;
        let refusal = crate::session::CAPACITY_REPLY;
        assert_eq!(room.driver.replies(), ["409.", refusal], "{text}");
        assert_eq!(room.pending.deadline(), due, "{text}");
        room.running.gate.resize(4);
        room.after_the_quiet_time().await;
        assert_eq!(room.driver.replies(), ["409.", refusal, "412 then."]);
        assert_eq!(room.last_asker(), held.subject);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_tag_that_joins_the_running_turn_after_a_stop_follows_again() {
    let directory = temporary();
    let (broker, _asked) = stub_broker(directory.path(), vec![listing(STAY)]).await;
    let models = InterruptibleModel::new([answer("412.")]);
    let mut running =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    running.follow = Some(Arc::clone(&table));
    let running = Arc::new(running);
    let first = owned_slack_message("<@u0botbot> 409 or 412?", false);
    let mut route = route(model_config());
    route.transport = first.transport.clone();
    route.follow = true;
    let key = route.follow_key(&first.conversation);
    let driver = Arc::new(RecordingDriver::default());
    let turn = |message| {
        run_session(
            Arc::clone(&running),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let answering = tokio::spawn(turn(first));
    models.wait_until_entered().await;
    table.note_stop(&key, tokio::time::Instant::now());
    let mut again = owned_slack_message("<@u0botbot> and 412?", false);
    again.message_id = MessageId::Native("1700000000.000009".to_owned());
    turn(again).await;
    answering.await.unwrap();
    assert_eq!(models.requests(), 2);
    assert!(table.ticket(&key, SystemTime::now()).invitation().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leave_after_a_pressed_choice_ends_the_followed_thread_for_the_asker_too() {
    for leaving in [true, false] {
        let directory = temporary();
        let mut responses = vec![listing_all(&[STAY, crate::follow::LEAVE])];
        let mut script = vec![answer("Bye.")];
        if leaving {
            responses.extend(leaves());
            script.insert(0, script_call("follow leave"));
        }
        let (broker, _asked) = stub_broker(directory.path(), responses).await;
        let mut running = Arc::into_inner(runner(broker, ModelScript::new(script), 4)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        running.follow = Some(Arc::clone(&table));
        let mut pressed = owned_slack_message("Selected: 409", false);
        pressed.message_id = MessageId::QuestionAnswer("1700000000.000009".to_owned());
        let mut route = route(model_config());
        route.transport = pressed.transport.clone();
        route.follow = true;
        let key = route.follow_key(&pressed.conversation);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        let ownership = Arc::new(RecordingThreadOwnership::default());
        running.thread_ownership.insert(
            pressed.transport.clone(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
        run_session(
            Arc::new(running),
            route,
            pressed,
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            table.ticket(&key, SystemTime::now()) == FollowTicket::Absent,
            leaving
        );
        assert_eq!(ownership.released.lock().len(), usize::from(leaving));
        assert!(ownership.claimed.lock().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bystanders_stop_during_the_first_turn_keeps_its_answer_from_starting_a_follow() {
    for place in PLACES {
        let directory = temporary();
        let mut room = Room::open(
            directory.path(),
            SlackExperience::Agent,
            vec![place.tag(ALICE, ASKED), place.reply(BOB, SECOND, "stop")],
            vec![listing(STAY)],
            ModelScript::new([answer("409.")]),
        )
        .await;
        let (replying, release) = room.driver.hold(Step::Reply);
        let tag = room.hear().await;
        reached(replying).await;
        room.hear().await;
        release.send(()).unwrap();
        room.settle().await;
        assert_eq!(room.driver.replies(), ["409."], "{place:?}");
        assert_eq!(room.ticket(&tag), FollowTicket::Absent, "{place:?}");
    }
}
