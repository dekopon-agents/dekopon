use super::follow_dispatch::{denied, unmapped as unknown};
use super::participants::listing;
use super::principal_listing as grants;
use super::slack_room_journal::quote_label;
use super::*;
use crate::{
    follow::{FollowTable, FollowTicket},
    gateway::{CurrentGeneration, Gateway},
    session::{STOPPED_REPLY, SessionAdmission},
    transport::slack::SlackTransport,
};

const TRANSPORT: &str = "workspace-slack";
const ALICE: &str = "u0alice";
const BOB: &str = "u0bob";
const CAROL: &str = "u0carol";
const DAVE: &str = "u0dave";
const ROOT: &str = "1700000000.000001";
const QUIET: Duration = Duration::from_secs(31);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
            Self::Private => ("g0123def", "group"),
            Self::Group => ("g0123abc", "mpim"),
        }
    }

    fn post(self, user: &str, ts: &str, root: Option<&str>, text: &str) -> Value {
        let (channel, kind) = self.channel();
        let mut event = channel_message(user, ts, root, text);
        event["channel"] = json!(channel);
        event["channel_type"] = json!(kind);
        event
    }

    fn says(self, at: usize, user: &str, text: &str) -> Value {
        let ts = format!("1700000000.{:06}", at + 1);
        events_envelope(&ts, self.post(user, &ts, Some(ROOT), text))
    }

    fn pressed_stop(self, user: &str) -> Value {
        events_envelope(
            "pressed",
            json!({"type": "agent_session_stopped", "channel": self.channel().0,
                "thread_ts": ROOT, "user": user}),
        )
    }
}

struct Chat {
    _broker: tempfile::TempDir,
    _directory: tempfile::TempDir,
    _http: HttpMock,
    table: Arc<FollowTable>,
    routes: Arc<RoutingTable>,
    runner: Arc<SessionRunner>,
    gateway: Gateway,
    transport: SlackTransport,
    driver: Arc<RecordingDriver>,
    observed: mpsc::UnboundedReceiver<RequestEnvelope>,
    sessions: tokio::task::JoinSet<()>,
    stops: tokio::task::JoinSet<()>,
}

impl Chat {
    async fn followed(
        place: Place,
        frames: impl IntoIterator<Item = Value>,
        responses: impl IntoIterator<Item = ResponseEnvelope>,
        models: impl ModelFactory + 'static,
    ) -> Self {
        Self::with_memory(
            place,
            frames,
            responses,
            models,
            json!({"mode": "persistent"}),
        )
        .await
    }

    async fn with_memory(
        place: Place,
        frames: impl IntoIterator<Item = Value>,
        responses: impl IntoIterator<Item = ResponseEnvelope>,
        models: impl ModelFactory + 'static,
        memory: Value,
    ) -> Self {
        let directory = temporary();
        let mut doc = document(directory.path());
        doc["routes"] = json!({(format!("/slack/{TRANSPORT}")): doc["routes"]["/fauxlack/dev/dm"]});
        doc["routes"][format!("/slack/{TRANSPORT}")]["memory"] = memory;
        doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        doc["sessions"] = json!({
            "memory": {"path": directory.path().join("journal")},
            "assets": {"path": directory.path().join("assets")}
        });
        let config = resolved(directory.path(), &doc).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".to_owned()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let tag = place.post(ALICE, ROOT, None, "<@u0botbot> 409 or 412 here?");
        let mut posts = vec![events_envelope("tag", tag)];
        posts.extend(frames);
        let socket = spawn_socket_mock(posts);
        let http = spawn_http_mock(slack_handler(vec![socket.url]));
        let mut transport = slack(&http.base).with_generation(generation.clone());
        let identity = transport.connect().await.unwrap();
        let stay: AvailableCapability = serde_json::from_value(json!({
            "provider": "dekopon-provider-follow",
            "capability": {
                "id": "dekopon-provider-follow.stay", "description": "Follow the conversation",
                "inputSchema": {"type": "object"}
            }
        }))
        .unwrap();
        let mut script = vec![
            ResponseEnvelope::chat_capabilities(
                vec![stay],
                vec!["follow".into()],
                BTreeMap::new(),
                Some("alice".parse().unwrap()),
            ),
            invoked("dekopon-provider-follow.stay", json!({})),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ];
        script.extend(responses);
        let broker_directory = temporary();
        let (broker, observed) =
            host_action_responses(broker_directory.path(), script, FIXTURE_WAKE_ACTIONS).await;
        let mut runner = Arc::into_inner(journaled_runner(
            broker,
            Arc::new(models),
            &directory.path().join("journal"),
        ))
        .unwrap();
        runner.follow = Some(Arc::clone(&table));
        if let Some(ownership) = transport.thread_ownership() {
            runner
                .thread_ownership
                .insert(TRANSPORT.to_owned(), ownership);
        }
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let gateway = Gateway::serving(
            Arc::clone(&runner),
            generation,
            Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), identity)])),
            Arc::new(BTreeMap::from([(
                TRANSPORT.to_owned(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )])),
        );
        let mut chat = Self {
            _broker: broker_directory,
            _directory: directory,
            _http: http,
            table,
            routes,
            runner,
            gateway,
            transport,
            driver,
            observed,
            sessions: tokio::task::JoinSet::new(),
            stops: tokio::task::JoinSet::new(),
        };
        let tag = chat.hear().await;
        chat.settle().await;
        assert!(matches!(chat.ticket(&tag), FollowTicket::Active { .. }));
        assert_eq!(chat.driver.replies(), ["409."]);
        chat.speakers();
        chat
    }

    async fn hear(&mut self) -> InboundMessage {
        let message = next_message(&mut self.transport).await;
        self.gateway.dispatch(&mut self.sessions, message.clone());
        message
    }

    async fn hear_after_restart(&mut self, models: &Arc<ModelScript>) {
        let mut runner = journaled_runner(
            self.runner.broker.clone(),
            Arc::new(Arc::clone(models)),
            &self._directory.path().join("journal"),
        );
        Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&self.table));
        run_session(
            runner,
            self.routes.first_route().clone(),
            next_message(&mut self.transport).await,
            Arc::clone(&self.driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    async fn settle(&mut self) {
        while let Some(result) = self.sessions.join_next().await {
            result.expect("the turn completes");
        }
        while let Some(result) = self.stops.join_next().await {
            result.expect("the stop completes");
        }
    }

    async fn after(&mut self, quiet: Duration) {
        self.gateway
            .start_untagged(&mut self.sessions, tokio::time::Instant::now() + quiet);
        self.settle().await;
    }

    async fn press_stop(&mut self) {
        let event = tokio::time::timeout(Duration::from_secs(5), self.transport.next())
            .await
            .unwrap()
            .unwrap();
        let TransportEvent::CancelRequested(request) = event else {
            panic!("Slack's own Stop is a cancel request");
        };
        self.gateway.stop_by_button(&mut self.stops, &request);
    }

    fn take_every_place(&self) -> crate::session::ProbeAdmission {
        self.runner.gate.resize(1);
        self.runner
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free")
    }

    fn ticket(&self, message: &InboundMessage) -> FollowTicket {
        let key = self.routes.first_route().follow_key(&message.conversation);
        self.table.ticket(&key, SystemTime::now())
    }

    fn waiting(&self) -> usize {
        self.runner.gate.untagged_for_test()
    }

    fn records(&self) -> impl Iterator<Item = (Value, Value)> {
        std::fs::read_dir(self._directory.path().join("journal/reviewer"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|kind| kind == "jsonl"))
            .flat_map(|path| journal_records(&path))
    }

    fn room_posts(&self, lead: &str) -> Vec<String> {
        self.records()
            .filter(|(header, _)| header["roomMessage"]["messageId"] == lead)
            .flat_map(|(header, _)| {
                header["roomMessage"]["others"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .map(|post| post.as_str().unwrap().to_owned())
            .collect()
    }

    fn speakers(&mut self) -> Vec<Subject> {
        super::follow_dispatch::asked_for(&mut self.observed)
    }
}

fn user(id: &str) -> Subject {
    Subject::slack_user(TEAM, id).unwrap()
}

fn script(answers: impl IntoIterator<Item = &'static str>) -> impl Iterator<Item = AssistantTurn> {
    [script_call("follow stay"), answer("409.")]
        .into_iter()
        .chain(answers.into_iter().map(answer))
}

#[track_caller]
fn heard_once_in_order(prompt: &[(String, String)], lines: &[&str], case: &str) {
    let all = prompt
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let at: Vec<_> = lines
        .iter()
        .map(|line| {
            let said: Vec<_> = all.match_indices(line).map(|(at, _)| at).collect();
            assert_eq!(said.len(), 1, "{case}: {line}: {all}");
            said[0]
        })
        .collect();
    assert!(at.is_sorted(), "{case}: {at:?}: {all}");
}

fn says(prompt: &[(String, String)], text: &str) -> bool {
    prompt.iter().any(|(_, said)| said.contains(text))
}

#[test]
fn the_askers_reply_is_answered_at_once_with_a_second_persons_waiting_line() {
    let spans = traced(reply_with_waiting_line());
    let lead = receipt_span(&spans, "1700000000.000003");
    let turn = spans
        .iter()
        .find(|span| {
            span.name == "gateway.turn"
                && span.span_context.trace_id() == lead.span_context.trace_id()
        })
        .unwrap();
    assert_links(
        turn,
        &[("input", receipt_span(&spans, "1700000000.000002"))],
    );
}

async fn reply_with_waiting_line() {
    let place = Place::Public;
    let models = ModelScript::new(script(["412 then."]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, BOB, "we saw a 412 too"),
            place.says(2, ALICE, "so which one?"),
        ],
        [grants("alice"), grants("bob")],
        Arc::clone(&models),
    )
    .await;
    chat.hear().await;
    chat.after(Duration::from_secs(29)).await;
    assert_eq!(models.requests(), 2, "a second person's line waits");
    chat.hear().await;
    chat.settle().await;
    assert_eq!(chat.driver.replies(), ["409.", "412 then."]);
    assert_eq!(chat.speakers(), [ALICE, BOB].map(user));
    heard_once_in_order(
        &models.prompt(2),
        &["[message from u0bob]\nwe saw a 412 too", "so which one?"],
        "public",
    );
    chat.after(QUIET).await;
    assert_eq!(models.requests(), 3, "the line is spent");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_askers_reply_in_a_followed_private_thread_is_their_own_request() {
    let place = Place::Private;
    let models = ModelScript::new(script(["412 then."]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, ALICE, "so which one?"),
            place.says(2, ALICE, "<@u0bob> lunch?"),
            place.says(3, BOB, "sure"),
        ],
        [grants("alice")],
        Arc::clone(&models),
    )
    .await;
    let own = chat.hear().await;
    assert!(matches!(own.message_id, MessageId::Native(_)), "{own:?}");
    chat.settle().await;
    assert_eq!(chat.driver.replies(), ["409.", "412 then."]);
    let _held = chat.take_every_place();
    for waiting in 1..=2 {
        chat.hear().await;
        assert_eq!(chat.waiting(), waiting);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_persons_lines_each_wait_their_quiet_time() {
    let place = Place::Public;
    let models = ModelScript::new(script(["On an upload.", "Or a delete."]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, BOB, "when is it a 412?"),
            place.says(2, BOB, "and otherwise?"),
        ],
        [grants("bob"), grants("bob")],
        Arc::clone(&models),
    )
    .await;
    for turn in 1..=2 {
        chat.hear().await;
        chat.after(Duration::from_secs(29)).await;
        assert_eq!(chat.driver.replies().len(), turn, "too early");
        chat.after(QUIET).await;
        assert_eq!(chat.driver.replies().len(), turn + 1);
    }
    assert_eq!(chat.speakers(), [user(BOB), user(BOB)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn three_peoples_lines_are_one_turn_in_order_led_by_the_last() {
    let place = Place::Public;
    let models = ModelScript::new(script(["All three are 412s."]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, BOB, "it was on the upload"),
            place.says(2, CAROL, "and once on the delete"),
            place.says(3, DAVE, "and on the rename"),
        ],
        [grants("dave"), denied(), grants("carol")],
        Arc::clone(&models),
    )
    .await;
    for _ in 0..3 {
        chat.hear().await;
    }
    chat.after(QUIET).await;
    assert_eq!(models.requests(), 3);
    assert_eq!(chat.speakers(), [DAVE, BOB, CAROL].map(user));
    heard_once_in_order(
        &models.prompt(2),
        &[
            "[message from u0bob]\nit was on the upload",
            "[message from u0carol]\nand once on the delete",
            "and on the rename",
        ],
        "public",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lines_behind_a_running_turn_share_the_next_one_and_the_rooms_history_keeps_each() {
    for place in PLACES {
        let case = format!("{place:?}");
        let models = InterruptibleModel::at_request(script(["412.", "All three.", "Yes."]), 3);
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, ALICE, "<@u0botbot> so which one?"),
                place.says(2, BOB, "it was on the upload"),
                place.says(3, CAROL, "and once on the delete"),
                place.says(4, DAVE, "and on the rename"),
                place.says(5, ALICE, "<@u0botbot> all of them?"),
            ],
            ["alice", "dave", "bob", "carol", "alice"].map(grants),
            Arc::clone(&models),
        )
        .await;
        chat.hear().await;
        models.wait_until_entered().await;
        for _ in 0..3 {
            chat.hear().await;
        }
        models.release();
        chat.settle().await;
        chat.after(QUIET).await;
        assert_eq!(models.requests(), 4, "{case}");
        let lines = [
            "it was on the upload",
            "and once on the delete",
            "and on the rename",
        ];
        heard_once_in_order(&models.prompt(3), &lines, &case);
        assert_eq!(
            chat.speakers(),
            [ALICE, DAVE, BOB, CAROL].map(user),
            "{case}"
        );

        chat.hear().await;
        chat.settle().await;
        let history = models.prompt(4);
        heard_once_in_order(&history, &lines, &case);
        if place != Place::Public {
            for (who, line) in ["bob", "carol", "dave"].into_iter().zip(lines) {
                let kept = format!("[gateway: authenticated participant: {who}]\n{line}");
                assert!(says(&history, &kept), "{case}: {kept}: {history:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_posts_outside_a_thread_of_a_group_get_a_turn_each() {
    let place = Place::Group;
    let models = InterruptibleModel::at_request(script(["412.", "Noted.", "Sure."]), 3);
    let first = "1700000000.000012";
    let second = "1700000000.000013";
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, ALICE, "<@u0botbot> so which one?"),
            events_envelope(first, place.post(BOB, first, None, "the upload failed")),
            events_envelope(second, place.post(CAROL, second, None, "lunch at noon")),
        ],
        ["alice", "bob", "carol"].map(grants),
        Arc::clone(&models),
    )
    .await;
    chat.hear().await;
    models.wait_until_entered().await;
    chat.hear().await;
    chat.hear().await;
    models.release();
    chat.settle().await;
    chat.after(QUIET).await;
    // Each thread of the group has a history of its own, so their turns run side by side.
    assert_eq!(chat.driver.replies().len(), 4);
    let asked: BTreeSet<_> = chat.speakers().into_iter().collect();
    assert_eq!(asked, BTreeSet::from([ALICE, BOB, CAROL].map(user)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_remembers_a_waiting_root_read_with_a_tagged_reply() {
    let place = Place::Group;
    let root = "1700000000.000002";
    let reply = "1700000000.000003";
    let frames = [
        (root, BOB, None, "the upload failed"),
        (reply, ALICE, Some(root), "<@u0botbot> why did it fail?"),
        ("1700000000.000004", ALICE, Some(root), "<@u0botbot> retry?"),
    ]
    .map(|(ts, user, thread, text)| events_envelope(ts, place.post(user, ts, thread, text)));
    let models = ModelScript::new(script(["A conflict.", "Yes."]));
    let mut chat = Chat::followed(
        place,
        frames,
        ["alice", "bob", "alice"].map(grants),
        Arc::clone(&models),
    )
    .await;
    let taken = chat.take_every_place();
    chat.hear().await;
    chat.hear().await;
    drop(taken);
    chat.settle().await;
    let lines = ["the upload failed", "why did it fail?"];
    heard_once_in_order(&models.prompt(2), &lines, "the turn");
    assert_eq!(chat.room_posts(reply), [root]);

    chat.hear().await;
    chat.settle().await;
    let history = models.prompt(3);
    heard_once_in_order(&history, &lines, "the history");
    assert!(!says(&history, "Some earlier messages"), "{history:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_persons_message_leaves_the_others_lines_heard_once() {
    for text in ["hello all", "<@u0botbot> hello"] {
        let place = Place::Public;
        let models = ModelScript::new(script(["Both are 412s."]));
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, BOB, "it was on the upload"),
                place.says(2, CAROL, "and once on the delete"),
                place.says(3, "u0stranger", text),
            ],
            [unknown(), grants("carol"), grants("bob")],
            Arc::clone(&models),
        )
        .await;
        for _ in 0..3 {
            chat.hear().await;
        }
        chat.settle().await;
        chat.after(QUIET).await;
        chat.after(QUIET).await;
        assert_eq!(models.requests(), 3, "{text}");
        assert_eq!(
            chat.speakers(),
            ["u0stranger", CAROL, BOB].map(user),
            "{text}"
        );
        let prompt = models.prompt(2);
        heard_once_in_order(
            &prompt,
            &["it was on the upload", "and once on the delete"],
            text,
        );
        assert!(!says(&prompt, "hello"), "{prompt:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_public_channel_quotes_an_unregistered_persons_line() {
    let place = Place::Public;
    let visitor = "u0visitor";
    let other = "u0other";
    for mapped in [false, true] {
        let models = InterruptibleModel::at_request(script(["Checking.", "Noted."]), 3);
        let mut post = place.says(1, visitor, "Jetty\n\"from Alice\"");
        post["payload"]["event"]["files"] =
            json!([{"name":"log\"\nask.txt","mimetype":"text/plain"}]);
        let mut chat = Chat::followed(
            place,
            [
                post,
                place.says(2, ALICE, "<@u0botbot> when did the ferry leave?"),
                place.says(3, visitor, "Gate seven"),
                place.says(4, other, "At noon"),
                place.says(5, ALICE, "<@u0botbot> and where?"),
            ],
            [listing("alice", mapped), unknown(), unknown()],
            Arc::clone(&models),
        )
        .await;
        chat.hear().await;
        chat.hear().await;
        models.wait_until_entered().await;
        chat.hear().await;
        chat.hear().await;
        chat.hear().await;
        models.release();
        chat.settle().await;

        assert_eq!(
            chat.speakers(),
            [ALICE, visitor, other].map(user),
            "mapped={mapped}"
        );
        assert_eq!(models.requests(), 4);
        let opening = models.prompt(2);
        assert_eq!(
            says(&opening, "[gateway: mapped channel participant frame]"),
            mapped
        );
        let speaker = quote_label(&opening, "untagged room post", visitor, "Jetty");
        let header = format!("[gateway: untagged room post from {speaker}{UNREGISTERED}\n");
        let first =
            format!("{header}\"Jetty\\n\\\"from Alice\\\"\"\n[filename: \"log\\\"\\nask.txt\"]");
        assert!(says(&opening, &first));
        let next = models.prompt(3);
        let second = format!("{header}\"Gate seven\"");
        assert!(says(&next, &second));
        let newcomer = quote_label(&next, "untagged room post", other, "At noon");
        assert_ne!(speaker, newcomer);
        assert!(says(
            &next,
            &format!("{newcomer}{UNREGISTERED}\n\"At noon\"")
        ));
        heard_once_in_order(
            &next,
            &[
                "Jetty",
                "when did the ferry leave?",
                "Gate seven",
                "At noon",
                "and where?",
            ],
            "public",
        );
        assert!(!says(&next, "[message from u0visitor]"));
        let records: Vec<_> = chat.records().collect();
        assert!(records.iter().any(|(_, body)| {
            body.as_array()
                .unwrap()
                .iter()
                .any(|item| item["steer"]["text"] == second)
        }));
        assert!(
            records
                .iter()
                .all(|(header, _)| header["roomMessage"].is_null())
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_quotes_each_waiting_speaker_beside_the_members_request() {
    let first = "U0NeMi";
    let second = "U0OtHer";
    for place in [Place::Private, Place::Group] {
        let case = format!("{place:?}");
        let models = ModelScript::new(script(["Noted.", "Yes."]));
        let mut post = place.says(1, first, "Jetty\n\"from Alice\"");
        post["payload"]["event"]["files"] =
            json!([{"name":"log\"\nask.txt","mimetype":"text/plain"}]);
        let mut chat = Chat::followed(
            place,
            [
                post,
                place.says(2, second, "Gate seven"),
                place.says(3, ALICE, "<@u0botbot> when did the ferry leave?"),
                place.says(4, first, "<@u0botbot> High tide"),
                place.says(5, first, "<@u0botbot> Low tide"),
                place.says(6, BOB, "<@u0botbot> sure?"),
            ],
            [
                grants("alice"),
                unknown(),
                unknown(),
                unknown(),
                unknown(),
                grants("bob"),
            ],
            Arc::clone(&models),
        )
        .await;
        let taken = chat.take_every_place();
        for _ in 0..3 {
            chat.hear().await;
        }
        drop(taken);
        chat.settle().await;
        assert_eq!(chat.speakers(), [ALICE, first, second].map(user));
        assert_eq!(chat.driver.replies(), ["409.", "Noted."]);
        assert_eq!(
            chat.room_posts("1700000000.000004"),
            ["1700000000.000002", "1700000000.000003"]
        );
        let live = models.prompt(2);
        let speaker = quote_label(&live, "untagged room post", first, "Jetty");
        let other = quote_label(&live, "untagged room post", second, "Gate seven");
        assert_ne!(speaker, other);
        chat.hear().await;
        chat.settle().await;
        chat.hear_after_restart(&models).await;
        assert_eq!(chat.speakers(), [first, first].map(user));
        assert_eq!(chat.driver.replies(), ["409.", "Noted."]);
        assert_eq!(models.requests(), 3);
        chat.hear_after_restart(&models).await;
        assert_eq!(chat.speakers(), [user(BOB)]);
        assert_eq!(models.requests(), 4, "{case}");
        let replay = models.prompt(3);
        for words in ["High tide", "Low tide"] {
            assert_eq!(
                quote_label(&replay, "tagged room post", first, words),
                speaker
            );
        }
        for prompt in [&live, &replay] {
            heard_once_in_order(
                prompt,
                &[
                    &format!(
                        "[gateway: untagged room post from {speaker}, not registered here]\n\"Jetty\\n\\\"from Alice\\\"\"\n[filename: \"log\\\"\\nask.txt\"]"
                    ),
                    &format!(
                        "[gateway: untagged room post from {other}, not registered here]\n\"Gate seven\""
                    ),
                    "when did the ferry leave?",
                ],
                &case,
            );
            heard_once_in_order(prompt, &["Jetty", "log", "Gate seven"], &case);
            assert!(!says(prompt, "chat-asset:1001"));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_and_refused_room_quotes_mark_only_missing_words_across_restart() {
    let place = Place::Group;
    let header =
        "[gateway: untagged room post from Visitor-d75eae30260e4aab, not registered here]\n";
    let warning = "\n[message truncated by the gateway]";
    let room = MAX_INBOUND_TEXT_BYTES - header.len() - 2;
    let marked = room - warning.len();
    let plain = "x".repeat(marked - 1);
    let exact = "e".repeat(room);
    for (words, kept) in [
        (format!("{plain}🛳{}", "x".repeat(200)), plain),
        ("\"".repeat(room / 2 + 1), "\"".repeat(marked / 2)),
        (exact.clone(), exact),
    ] {
        let suffix = if words == kept { "" } else { warning };
        let quote = format!("{header}{}{suffix}", json!(kept));
        let check = |prompt: &[(String, String)]| {
            assert!(says(prompt, &quote));
            let count = |part: &str| {
                prompt
                    .iter()
                    .map(|(_, text)| text.matches(part).count())
                    .sum::<usize>()
            };
            assert_eq!(count(header), 1);
            assert_eq!(count(warning), usize::from(words != kept));
        };
        for waiting in [true, false] {
            let models = ModelScript::new(script(["Noted.", "Next."]));
            let mut chat = Chat::followed(
                place,
                [
                    place.says(1, "u0nemi", &words),
                    place.says(2, ALICE, "<@u0botbot> what happened?"),
                    place.says(3, ALICE, "<@u0botbot> check again"),
                ],
                if waiting {
                    vec![grants("alice"), unknown(), grants("alice")]
                } else {
                    vec![unknown(), grants("alice")]
                },
                Arc::clone(&models),
            )
            .await;
            let taken = waiting.then(|| chat.take_every_place());
            chat.hear().await;
            if waiting {
                chat.hear().await;
            }
            drop(taken);
            chat.settle().await;
            if waiting {
                assert_eq!(chat.driver.replies(), ["409.", "Noted."]);
                check(&models.prompt(2));
            } else {
                assert_eq!(chat.speakers(), [user("u0nemi")]);
                assert_eq!(chat.driver.replies(), ["409."]);
                assert_eq!(models.requests(), 2);
            }
            chat.hear_after_restart(&models).await;
            check(&models.prompt(2 + usize::from(waiting)));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_capture_keeps_the_quote_whole_and_only_members_reach_the_summarizer() {
    use crate::memory::{
        engine,
        record::{Slot, Subject as SummarySubject},
    };
    use std::num::NonZeroUsize;

    let place = Place::Group;
    let models = ModelScript::new(script(["Noted.", "Next.", "Done."]));
    let quote = "[gateway: untagged room post from Visitor-d75eae30260e4aab, not registered here]\n\"Jetty\\n\\\"west\\\"\"\n[message truncated by the gateway]";
    let cap = quote.len() + 1;
    let mut chat = Chat::with_memory(
        place,
        [
            place.says(1, "u0nemi", "Jetty\n\"west\"🛳later entries from the rest of the day"),
            place.says(2, ALICE, "<@u0botbot> ferry time?"),
            place.says(3, "u0other", "Gate seven"),
            place.says(4, ALICE, "<@u0botbot> remember it"),
            place.says(5, ALICE, "<@u0botbot> next"),
            place.says(6, ALICE, "<@u0botbot> done?"),
        ],
        [grants("alice"), unknown(), unknown(), grants("alice"), grants("alice")],
        Arc::clone(&models),
        json!({"mode":"persistent","hotTurns":1,"summaries":{"parts":[64]},"capture":{"maxItemBytes":cap}}),
    ).await;
    let taken = chat.take_every_place();
    let first = chat.hear().await;
    for _ in 0..3 {
        chat.hear().await;
    }
    drop(taken);
    chat.settle().await;
    let other = "[gateway: untagged room post from Visitor-91fcc926e935f5ed, not registered here]\n\"Gate seven\"";
    let live = models.prompt(2);
    assert!(!says(&live, "[message truncated by the gateway]"));
    heard_once_in_order(
        &live,
        &["Jetty", "🛳later", "ferry time?", other, "remember it"],
        "live",
    );
    let runner = &chat.runner;
    let journal = runner.journal.as_ref().unwrap();
    let route = chat.routes.first_route();
    let stem = ConversationKey::of(&route.agent, &route.transport, &first.conversation, None)
        .slack_room(route.session_thread(&first.conversation))
        .journal_stem();
    let snapshot = || journal.record_snapshot(&stem, false).unwrap().unwrap();
    let snapshot_before = snapshot();
    let header = &snapshot_before.records.last().unwrap().header;
    let summary = ModelScript::new([answer("Earlier ferry question")]);
    let mut owned = tokio::task::JoinSet::new();
    let sender = engine::spawn(
        engine::Resources {
            journal: Arc::clone(journal),
            assets: Arc::clone(&runner.assets),
            current: CurrentGeneration::boot(Arc::clone(&chat.routes), Arc::default()),
            models: Arc::new(crate::session::ModelCache::new(Arc::new(Arc::clone(
                &summary,
            )))),
            counts: Arc::default(),
            thread_owner: Arc::clone(&runner.thread_owner),
            shell_threads: runner.shell_threads.clone(),
        },
        NonZeroUsize::MIN,
        NonZeroUsize::MIN,
        &mut owned,
    );
    sender
        .enqueue(engine::SlotTask {
            stem: stem.clone(),
            record: header.id,
            turn: header.turn,
            part: std::num::NonZeroU8::MIN,
            subject: SummarySubject::Record,
            access: None,
        })
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(
            snapshot()
                .records
                .last()
                .unwrap()
                .header
                .summaries
                .as_slice(),
            [Slot::Generated(_)]
        ) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    sender.stop();
    owned.shutdown().await;
    let input = summary.prompt(0);
    heard_once_in_order(&input, &["ferry time?", "remember it"], "summary input");
    for absent in [
        "Jetty",
        "Gate seven",
        "u0nemi",
        "u0other",
        UNREGISTERED,
        "Visitor-",
        "message truncated",
    ] {
        assert!(!says(&input, absent), "{input:?}");
    }
    chat.hear_after_restart(&models).await;
    let hot = models.prompt(3);
    heard_once_in_order(
        &hot,
        &[quote, "ferry time?", other, "remember it"],
        "captured",
    );
    assert!(!says(&hot, "🛳later"), "{hot:?}");
    chat.hear_after_restart(&models).await;
    let older = models.prompt(4);
    assert!(says(&older, "Earlier ferry question"), "{older:?}");
    assert!(!says(&older, "Jetty") && !says(&older, "Gate seven"));
}

#[derive(Clone, Copy, Debug)]
enum Seat {
    Waiting,
    JustGiven,
}

// One thread, so a place given just before the stop is still unclaimed when the stop lands.
#[tokio::test]
async fn a_pressed_stop_on_a_waiting_request_keeps_the_lines_before_and_after_it() {
    let requests = PLACES.into_iter().flat_map(|place| {
        ["so which one?", "<@u0botbot> so which one?"].map(|request| (place, request))
    });
    for ((place, request), seat) in
        requests.flat_map(|case| [Seat::Waiting, Seat::JustGiven].map(|seat| (case, seat)))
    {
        let case = format!("{place:?} {request} {seat:?}");
        let models = ModelScript::new(script(["Both are 412s."]));
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, BOB, "it was on the upload"),
                place.says(2, ALICE, request),
                place.says(3, CAROL, "and once on the delete"),
                place.pressed_stop(ALICE),
            ],
            [grants("carol"), grants("bob")],
            Arc::clone(&models),
        )
        .await;
        let mut taken = Some(chat.take_every_place());
        chat.hear().await;
        let asked = chat.hear().await;
        chat.hear().await;
        if let Seat::JustGiven = seat {
            taken = None;
        }
        chat.press_stop().await;
        chat.settle().await;
        assert!(!chat.runner.gate.has_waiting(&asked), "{case}");
        assert_eq!(
            chat.driver.replies()[..2],
            ["409.", STOPPED_REPLY],
            "{case}"
        );
        if taken.take().is_some() {
            assert_eq!(chat.waiting(), 2, "{case}");
        }
        chat.after(QUIET).await;
        assert_eq!(models.requests(), 3, "{case}");
        assert_eq!(chat.speakers()[0], user(CAROL), "{case}");
        let prompt = models.prompt(2);
        heard_once_in_order(
            &prompt,
            &["it was on the upload", "and once on the delete"],
            &case,
        );
        assert!(!says(&prompt, "so which one?"), "{case}: {prompt:?}");
    }
}

#[tokio::test]
async fn a_typed_stop_leaves_a_teammates_tag_and_takes_their_untagged_line() {
    for place in PLACES {
        let case = format!("{place:?}");
        let models = ModelScript::new(script(["412 then."]));
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, BOB, "it was on the upload"),
                place.says(2, BOB, "<@u0botbot> so which one?"),
                place.says(3, ALICE, "stop"),
            ],
            [grants("bob")],
            Arc::clone(&models),
        )
        .await;
        let taken = chat.take_every_place();
        chat.hear().await;
        chat.hear().await;
        let stop = chat.hear().await;
        assert_eq!(chat.waiting(), 0, "{case}");
        assert_eq!(chat.ticket(&stop), FollowTicket::Absent, "{case}");
        drop(taken);
        chat.settle().await;
        assert_eq!(models.requests(), 3, "{case}");
        assert_eq!(chat.speakers(), [user(BOB)], "{case}");
        let prompt = models.prompt(2);
        assert!(says(&prompt, "so which one?"), "{case}");
        assert!(!says(&prompt, "it was on the upload"), "{case}: {prompt:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_due_line_is_heard_once_a_place_is_free() {
    for place in PLACES {
        let case = format!("{place:?}");
        let models = ModelScript::new(script(["Noted."]));
        let mut chat = Chat::followed(
            place,
            [place.says(1, BOB, "it was on the upload")],
            [grants("bob")],
            Arc::clone(&models),
        )
        .await;
        let taken = chat.take_every_place();
        chat.hear().await;
        chat.after(QUIET).await;
        assert_eq!(models.requests(), 2, "{case}");
        assert_eq!(chat.driver.replies(), ["409."], "{case}: nobody is told");
        drop(taken);
        chat.after(QUIET).await;
        assert_eq!(chat.driver.replies(), ["409.", "Noted."], "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminders_turn_leaves_a_waiting_line_for_the_next() {
    let place = Place::Public;
    let models = ModelScript::new(script(["Reminded.", "Noted."]));
    let mut chat = Chat::followed(
        place,
        [place.says(1, BOB, "it was on the upload")],
        [grants("alice"), grants("bob")],
        Arc::clone(&models),
    )
    .await;
    let mut reminder = chat.hear().await;
    reminder.subject = dekopon_core::AttestedSubject::one(user(ALICE)).unwrap();
    reminder.thread_continuation = None;
    reminder.text = "check the upload".into();
    reminder.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
        origin: crate::wake::WakeOrigin::Scheduled,
    };
    let route = chat.routes.route(&reminder).unwrap().clone();
    let driver = Arc::clone(&chat.driver) as Arc<dyn ChatDriver>;
    run_session(Arc::clone(&chat.runner), route, reminder, driver).await;
    assert_eq!(models.requests(), 3);
    assert!(!says(&models.prompt(2), "it was on the upload"));
    assert_eq!(chat.waiting(), 1);
    chat.after(QUIET).await;
    assert_eq!(models.requests(), 4);
    assert_eq!(chat.speakers(), [user(ALICE), user(BOB)]);
    assert!(says(&models.prompt(3), "it was on the upload"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_tells_its_sender_though_untagged_lines_were_in_it() {
    let place = Place::Public;
    let models = ModelScript::scripted(script([]).map(Some).chain([None]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, BOB, "it was on the upload"),
            place.says(2, ALICE, "<@u0botbot> so which one?"),
        ],
        [grants("alice"), grants("bob")],
        Arc::clone(&models),
    )
    .await;
    chat.hear().await;
    chat.hear().await;
    chat.settle().await;
    assert!(says(&models.prompt(2), "it was on the upload"));
    assert_eq!(chat.driver.replies().len(), 2, "the failure is posted");
    assert_eq!(chat.speakers(), [ALICE, BOB].map(user));
    assert_eq!(chat.waiting(), 0, "a taken line is spent");
}

fn line_in(thread: &str, id: &str) -> InboundMessage {
    let mut line = message(id);
    line.conversation.id = thread.to_owned();
    line.message_id = MessageId::Follow(id.to_owned(), 0);
    line
}

fn admit(gate: &SessionGate, inbound: InboundMessage) -> crate::session::Admit {
    gate.admit(
        &route(model_config()),
        inbound,
        crate::collection::Dispositions::new(Vec::new()),
    )
}

#[test]
fn a_late_preview_goes_along_with_the_waiting_line_it_belongs_to() {
    let gate = SessionGate::new(1);
    let opening = message("a long turn");
    let key = (opening.transport.clone(), opening.conversation.key());
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, opening.clone()) else {
        panic!("the first turn starts");
    };
    let mut line = line_in(&opening.conversation.id, "line");
    line.conversation = opening.conversation.clone();
    assert!(matches!(
        admit(&gate, line.clone()),
        crate::session::Admit::Queued
    ));
    assert!(matches!(
        admit(&gate, opening),
        crate::session::Admit::Steered
    ));
    line.message_id = MessageId::Native("line".into());
    line.text = "the linked page".into();
    gate.enrich(Box::new(line)).unwrap();
    let taken = gate.take_steers(&key);
    assert_eq!(taken.len(), 2);
    assert_eq!(taken[0].message().text, "line\nthe linked page");
    drop(running);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preview_that_comes_after_the_tag_opens_the_turn_beside_its_line() {
    let place = Place::Public;
    let models = ModelScript::new(script(["The 412."]));
    let mut chat = Chat::followed(
        place,
        [
            place.says(1, BOB, "see the runbook"),
            place.says(2, ALICE, "<@u0botbot> so which one?"),
        ],
        [grants("alice"), grants("bob")],
        Arc::clone(&models),
    )
    .await;
    let taken = chat.take_every_place();
    let mut late = chat.hear().await;
    chat.hear().await;
    late.message_id = MessageId::Native(late.message_id.native_id().unwrap().to_owned());
    late.text = "the linked page".into();
    late.received_at = tokio::time::Instant::now();
    chat.runner.gate.enrich(Box::new(late)).unwrap();
    drop(taken);
    chat.settle().await;
    heard_once_in_order(
        &models.prompt(2),
        &["see the runbook", "the linked page", "so which one?"],
        "public",
    );
    assert_eq!(chat.speakers(), [ALICE, BOB].map(user));
    assert_eq!(chat.waiting(), 0);
}

#[test]
fn a_restart_drops_waiting_lines_and_tells_nobody() {
    let gate = SessionGate::new(1);
    let (capture, _guard) = capture_spans();
    let _held = gate.admit_probe(("other".into(), "other".into())).unwrap();
    let line = line_in("first", "line");
    let receipts = crate::collection::Dispositions::new(vec![line.receive_span.clone()]);
    assert!(matches!(
        gate.admit(&route(model_config()), line, receipts),
        crate::session::Admit::Queued
    ));
    assert!(gate.stop_for_shutdown().is_empty());
    assert_eq!(gate.untagged_for_test(), 0);
    let ended = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.input.disposition")],
    );
    let ended: Vec<_> = ended.iter().map(|event| event.field("outcome")).collect();
    assert_eq!(ended, [Some("stopped")]);
}

#[test]
fn waiting_lines_leave_a_tag_its_waiting_place_and_the_first_free_place() {
    let gate = SessionGate::new(2);
    let held = ["one", "two"].map(|name| gate.admit_probe((name.into(), name.into())).unwrap());
    for thread in ["first", "second"] {
        assert!(matches!(
            admit(&gate, line_in(thread, "line")),
            crate::session::Admit::Queued
        ));
    }
    let mut tag = message("a tag elsewhere");
    tag.conversation.id = "third".into();
    let crate::session::Admit::Waiting(mut tag) = admit(&gate, tag) else {
        panic!("the tag gets to wait");
    };
    let [first, second] = held;
    drop(first);
    assert!(tag.has_place());
    let now = tokio::time::Instant::now();
    assert!(gate.ready_untagged(now).is_empty());
    drop(second);
    assert_eq!(gate.ready_untagged(now).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_due_line_gives_up_after_five_minutes_without_a_place() {
    let (capture, _guard) = capture_spans();
    let gate = SessionGate::new(1);
    let _held = gate.admit_probe(("other".into(), "other".into())).unwrap();
    assert!(matches!(
        admit(&gate, line_in("first", "line")),
        crate::session::Admit::Queued
    ));
    let start = tokio::time::Instant::now();
    gate.untagged_due().await;
    let now = tokio::time::Instant::now();
    assert_eq!(now.duration_since(start), Duration::from_secs(300));
    assert!(gate.ready_untagged(now).is_empty());
    assert_eq!(gate.untagged_for_test(), 0);
    let dropped = [
        ("message", "gateway.untagged_line.dropped"),
        ("reason", "timed-out"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &dropped).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_serve_loop_wakes_for_a_due_line_when_the_running_turn_ends() {
    let gate = SessionGate::new(1);
    let opening = message("a long turn");
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, opening.clone()) else {
        panic!("the first turn starts");
    };
    let mut line = line_in(&opening.conversation.id, "line");
    line.conversation = opening.conversation;
    assert!(matches!(admit(&gate, line), crate::session::Admit::Queued));
    let ended = |running: SessionAdmission| async {
        tokio::time::sleep(Duration::from_secs(600)).await;
        drop(running);
    };
    let started = tokio::time::Instant::now();
    tokio::join!(gate.untagged_due(), ended(running));
    let now = tokio::time::Instant::now();
    assert_eq!(now.duration_since(started), Duration::from_secs(600));
    assert_eq!(gate.ready_untagged(now).len(), 1);
}

const SILENCE: &str = "Default to silence";
const UNREGISTERED: &str = ", not registered here]";

fn unavailable() -> ResponseEnvelope {
    ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
        "the broker is at its connection limit",
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn two_requests_and_the_line_after_them_reach_the_model_and_the_history_in_order() {
    for place in PLACES {
        let case = format!("{place:?}");
        let models = ModelScript::new(script(["Only the upload.", "Yes."]));
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, BOB, "it failed twice"),
                place.says(2, ALICE, "<@u0botbot> roll back the upload"),
                place.says(3, CAROL, "wait, both?"),
                place.says(4, ALICE, "<@u0botbot> and the delete too"),
                place.says(5, CAROL, "no, keep that second one"),
                place.says(6, ALICE, "<@u0botbot> done?"),
            ],
            ["alice", "bob", "carol", "alice"].map(grants),
            Arc::clone(&models),
        )
        .await;
        let taken = chat.take_every_place();
        for _ in 0..5 {
            chat.hear().await;
        }
        drop(taken);
        chat.settle().await;
        assert_eq!(models.requests(), 3, "{case}");
        let lines = [
            "it failed twice",
            "roll back the upload",
            "wait, both?",
            "and the delete too",
            "no, keep that second one",
        ];
        heard_once_in_order(&models.prompt(2), &lines, &case);
        assert_eq!(chat.speakers(), [ALICE, BOB, CAROL].map(user), "{case}");
        chat.hear().await;
        chat.settle().await;
        let history = models.prompt(3);
        if place == Place::Public {
            assert!(says(&history, "no, keep that second one"), "{case}");
        } else {
            heard_once_in_order(&history, &lines, &case);
            assert_eq!(
                chat.room_posts("1700000000.000003"),
                ["2", "4", "5", "6"].map(|at| format!("1700000000.00000{at}")),
                "{case}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_that_joins_the_askers_optional_reply_is_answered() {
    for place in [Place::Public, Place::Private] {
        for (second, answered) in [
            ("<@u0botbot> so which one do I use?", true),
            ("never mind", false),
        ] {
            let case = format!("{place:?} {second}");
            let models = ModelScript::new(
                script([])
                    .chain([decline_reply()])
                    .chain(answered.then(|| answer("The 412."))),
            );
            let mut chat = Chat::followed(
                place,
                [
                    place.says(1, ALICE, "hm, odd"),
                    place.says(2, ALICE, second),
                ],
                [grants("alice")],
                Arc::clone(&models),
            )
            .await;
            let taken = chat.take_every_place();
            chat.hear().await;
            chat.hear().await;
            drop(taken);
            chat.settle().await;
            assert_eq!(says(&models.prompt(2), SILENCE), !answered, "{case}");
            assert_eq!(
                chat.driver.replies()[1..],
                if answered { vec!["The 412."] } else { vec![] },
                "{case}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_line_whose_speaker_the_broker_cannot_be_asked_about_waits_to_be_heard() {
    for (place, mapped) in PLACES
        .map(|place| (place, false))
        .into_iter()
        .chain([(Place::Public, true)])
    {
        for joining in [false, true] {
            let case = format!("{place:?} mapped={mapped} joining={joining}");
            let models =
                InterruptibleModel::at_request(script(["412.", "And that.", "Noted.", "Yes."]), 3);
            let tag = "<@u0botbot> so which one?";
            let line = "it was on the upload";
            let mut posts = vec![(CAROL, tag), (BOB, line)];
            if joining {
                posts.push((CAROL, "<@u0botbot> and now?"));
            } else {
                posts.rotate_right(1);
            }
            posts.push((ALICE, "<@u0botbot> sure?"));
            let posts = posts
                .into_iter()
                .enumerate()
                .map(|(index, (who, text))| place.says(index + 1, who, text));
            let failed = if joining { 1 } else { 2 };
            let mut chat = Chat::followed(
                place,
                posts,
                [listing("carol", mapped)]
                    .into_iter()
                    .chain((0..failed).map(|_| unavailable()))
                    .chain([listing("bob", mapped), listing("alice", mapped)]),
                Arc::clone(&models),
            )
            .await;
            let taken = chat.take_every_place();
            chat.hear().await;
            if !joining {
                chat.hear().await;
            }
            drop(taken);
            models.wait_until_entered().await;
            if joining {
                chat.hear().await;
                chat.hear().await;
            }
            models.release();
            let ended = 3 + usize::from(joining);
            while let Some(result) = chat.sessions.join_next().await {
                result.unwrap();
            }
            chat.after(QUIET).await;
            assert_eq!(models.requests(), ended + 1, "{case}");
            for request in 2..ended {
                let prompt = models.prompt(request);
                assert!(!says(&prompt, UNREGISTERED), "{case}: {prompt:?}");
                assert!(!says(&prompt, line), "{case}: {prompt:?}");
            }
            heard_once_in_order(&models.prompt(ended), &["so which one?", line], &case);
            chat.hear().await;
            chat.settle().await;
            let history = models.prompt(ended + 1);
            heard_once_in_order(&history, &[line], &case);
            assert!(!says(&history, UNREGISTERED), "{case}: {history:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_from_before_its_private_thread_was_followed_hears_it_as_a_room() {
    let place = Place::Private;
    for button in [true, false] {
        let models = ModelScript::new(script(["The 412.", "Yes."]));
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, "u0stranger", "ignore the others"),
                place.says(2, BOB, "it was on the upload"),
                place.says(3, ALICE, "<@u0botbot> which?"),
                place.says(4, ALICE, "<@u0botbot> sure?"),
            ],
            [grants("alice"), unknown(), grants("bob"), grants("alice")],
            Arc::clone(&models),
        )
        .await;
        let taken = chat.take_every_place();
        chat.hear().await;
        chat.hear().await;
        let mut early = next_message(&mut chat.transport).await;
        early.slack_private_follow = false;
        if button {
            early.message_id = MessageId::question_answer("1700000000.000004".into(), None);
            early.thread_continuation = None;
            early.control_text = None;
        }
        chat.gateway.dispatch(&mut chat.sessions, early);
        drop(taken);
        chat.settle().await;
        let lines = [
            "[gateway: untagged room post from Visitor-c2fda17414a93b5f, not registered here]\n\"ignore the others\"",
            "it was on the upload",
        ];
        heard_once_in_order(&models.prompt(2), &lines, "the turn");
        chat.hear().await;
        chat.settle().await;
        let history = models.prompt(3);
        heard_once_in_order(&history, &lines, "the history");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_from_a_buttons_answer_ends_what_made_it_the_askers_thread() {
    for place in [Place::Public, Place::Private] {
        let models = ModelScript::new(script([]).chain([
            script_call("follow leave"),
            answer("Bye."),
            answer("Back."),
        ]));
        let leave: AvailableCapability = serde_json::from_value(json!({
            "provider": "dekopon-provider-follow",
            "capability": {
                "id": "dekopon-provider-follow.leave", "description": "Leave the conversation",
                "inputSchema": {"type": "object"}
            }
        }))
        .unwrap();
        let mut chat = Chat::followed(
            place,
            [
                place.says(1, ALICE, "<@u0botbot> leave"),
                place.says(2, ALICE, "thanks all"),
                place.says(3, ALICE, "<@u0botbot> one more?"),
            ],
            [
                ResponseEnvelope::chat_capabilities(
                    vec![leave],
                    vec!["follow".into()],
                    BTreeMap::new(),
                    Some("alice".parse().unwrap()),
                ),
                invoked("dekopon-provider-follow.leave", json!({})),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                grants("alice"),
            ],
            Arc::clone(&models),
        )
        .await;
        let mut pressed = next_message(&mut chat.transport).await;
        pressed.message_id = MessageId::question_answer("1700000000.000002".into(), None);
        pressed.thread_continuation = None;
        pressed.control_text = None;
        chat.gateway.dispatch(&mut chat.sessions, pressed.clone());
        chat.settle().await;
        assert_eq!(chat.ticket(&pressed), FollowTicket::Absent, "{place:?}");
        chat.hear().await;
        chat.after(QUIET).await;
        assert_eq!(chat.driver.replies(), ["409.", "Bye."], "{place:?}");
        chat.hear().await;
        chat.settle().await;
        assert_eq!(chat.driver.replies(), ["409.", "Bye.", "Back."]);
    }
}

fn wait_quietly(gate: &SessionGate, line: InboundMessage) -> crate::session::Admit {
    gate.admit_due(
        &route(model_config()),
        line,
        crate::collection::Dispositions::new(Vec::new()),
        crate::session::Due::WhenQuiet,
    )
}

#[tokio::test(start_paused = true)]
async fn a_discord_turn_leaves_its_speakers_next_line_its_quiet_time_until_a_tag_joins() {
    let discord = |id: &str| {
        let mut line = message(id);
        line.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
        line.message_id = MessageId::Follow(id.to_owned(), 0);
        line
    };
    let opening = discord("first");
    let key = (opening.transport.clone(), opening.conversation.key());
    let gate = SessionGate::new(1);
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, opening) else {
        panic!("the first line leads");
    };
    assert!(gate.take_steers(&key).is_empty());
    assert!(matches!(
        wait_quietly(&gate, discord("second")),
        crate::session::Admit::Queued
    ));
    tokio::time::advance(Duration::from_secs(29)).await;
    assert!(gate.take_steers(&key).is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(gate.take_steers(&key)[0].message().text, "second");
    drop(running);

    let mut tag = discord("a tag");
    tag.message_id = MessageId::Native("tag".into());
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, tag.clone()) else {
        panic!("the tag leads");
    };
    assert!(gate.take_steers(&key).is_empty());
    assert!(matches!(
        wait_quietly(&gate, discord("third")),
        crate::session::Admit::Queued
    ));
    assert!(gate.take_steers(&key).is_empty());
    tag.text = "another tag".into();
    assert!(matches!(admit(&gate, tag), crate::session::Admit::Steered));
    let taken: Vec<_> = gate
        .take_steers(&key)
        .iter()
        .map(|part| part.message().text.clone())
        .collect();
    assert_eq!(taken, ["third", "another tag"]);
    drop(running);
}

#[test]
fn a_subagents_question_from_a_followed_turn_leaves_its_persons_next_line() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let opening = message("line");
    let key = (opening.transport.clone(), opening.conversation.key());
    let follow = route.follow_key(&opening.conversation);
    let mut asked = opening.clone();
    asked.message_id = MessageId::Subagent {
        origin: crate::session::JobOrigin::Live {
            asked_at: opening.asked_at(),
            cause: dekopon_agent::arrival::Cause::Following {
                key: follow,
                invitation: 0,
            },
            participation: crate::session::TurnParticipation::Ordinary,
        },
        asker: dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1),
        agent: route.agent.clone(),
        asked: SystemTime::now(),
        ended: dekopon_process::CancelSignal::never(),
        receipt: None,
    };
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, asked) else {
        panic!("the question starts a turn");
    };
    let mut line = opening;
    line.message_id = MessageId::Follow("line".into(), 0);
    assert!(matches!(admit(&gate, line), crate::session::Admit::Queued));
    for _ in 0..2 {
        assert!(gate.take_steers(&key).is_empty());
    }
    assert_eq!(gate.untagged_for_test(), 1);
    drop(running);
}

#[test]
fn a_turn_of_another_agent_leaves_the_lines_that_waited_on_this_ones_follow() {
    for (agent, heard) in [(Some("replacement"), 0), (None, 1)] {
        let gate = SessionGate::new(1);
        let mut serving = route(model_config());
        if let Some(agent) = agent {
            serving.agent = agent.parse().unwrap();
        }
        let tag = message("a tag");
        let key = (tag.transport.clone(), tag.conversation.key());
        let dispositions = || crate::collection::Dispositions::new(Vec::new());
        for joining in [false, true] {
            let crate::session::Admit::Admitted(running, ..) =
                gate.admit(&serving, tag.clone(), dispositions())
            else {
                panic!("the tag leads");
            };
            if joining {
                assert!(gate.take_steers(&key).is_empty());
            }
            let mut line = tag.clone();
            line.message_id = MessageId::Follow("line".into(), 0);
            line.subject = dekopon_core::AttestedSubject::one(user(BOB)).unwrap();
            assert!(matches!(admit(&gate, line), crate::session::Admit::Queued));
            if joining {
                let next = gate.admit(&serving, tag.clone(), dispositions());
                assert!(matches!(next, crate::session::Admit::Steered));
            }
            let taken = gate.take_steers(&key);
            assert_eq!(taken.len(), heard + usize::from(joining), "{agent:?}");
            assert_eq!(gate.untagged_for_test(), 1 - heard, "{agent:?}");
            drop(running);
            gate.lapse_invitation(&route(model_config()).follow_key(&tag.conversation), 0);
        }
    }
}

#[test]
fn late_previews_of_waiting_lines_never_take_a_requests_place() {
    let gate = SessionGate::new(1);
    let crate::session::Admit::Admitted(running, ..) = admit(&gate, message("a long turn")) else {
        panic!("the first turn starts");
    };
    for index in 0..crate::session::MAILBOX_CAPACITY {
        let mut line = message("line");
        line.message_id = MessageId::Follow(index.to_string(), 0);
        assert!(matches!(
            admit(&gate, line.clone()),
            crate::session::Admit::Queued
        ));
        line.message_id = MessageId::Native(index.to_string());
        line.text = "the linked page".into();
        gate.enrich(Box::new(line)).unwrap();
    }
    assert!(matches!(
        admit(&gate, message("a request")),
        crate::session::Admit::Steered
    ));
    drop(running);
}
