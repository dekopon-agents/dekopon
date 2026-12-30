use super::slack_room_journal::room_message;
use super::*;
use crate::transport::{
    SlackRoomText,
    slack::{
        SlackTransport, notification_length,
        question::{Pending, Press, Resolution},
    },
};
use dekopon_agent::prompt::Question;

const ROOT: &str = "1700000000.000001";
const PRESSED: &str = "1700000000.000200";
const LAPSED: &str = "This question has lapsed.";

#[derive(Clone, Copy, Debug)]
pub(super) enum Chat {
    Direct,
    Channel,
    Group,
    PrivateThread,
    FollowedThread,
}

pub(super) fn inbound(chat: Chat, text: &str) -> InboundMessage {
    inbound_at(chat, ROOT, ROOT, text)
}

fn inbound_at(chat: Chat, root: &str, id: &str, text: &str) -> InboundMessage {
    let mut inbound = room_message("u1", id, root, text);
    inbound.transport = "scientist-slack".into();
    inbound.assets.clear();
    let (kind, room) = match chat {
        Chat::Direct => (ConversationKind::DirectMessage, false),
        Chat::Channel => (ConversationKind::Channel, false),
        Chat::Group => (ConversationKind::GroupDirectMessage, true),
        Chat::PrivateThread | Chat::FollowedThread => (ConversationKind::Thread, true),
    };
    inbound.conversation.kind = kind;
    inbound.slack_room_text = room.then(|| SlackRoomText::Authored(text.into()));
    inbound.slack_private_follow = matches!(chat, Chat::FollowedThread);
    if matches!(chat, Chat::Direct) {
        inbound.conversation.thread = None;
        inbound.reply = ReplyTarget::Slack {
            channel: "GROOM".into(),
            thread_ts: None,
        };
    }
    inbound.liveness = Some(LivenessTarget::Slack {
        channel_id: "GROOM".into(),
        thread_ts: root.into(),
        message_ts: id.into(),
        initiator_user_id: "U1".into(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    inbound
}

async fn routes_to(agent: &str, route: Value) -> RoutingTable {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["routes"][0] = json!({"transport": "scientist-slack", "agent": agent});
    for (key, value) in route.as_object().unwrap() {
        doc["routes"][0][key] = value.clone();
    }
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")}});
    let catalog = dekopon_config::LocalCatalog::from_str(
        Path::new("dekopon.yaml"),
        &catalog_text(true, Some("reasoning")).replace("name: reviewer", &format!("name: {agent}")),
    )
    .unwrap();
    RoutingTable::bind(&resolved(directory.path(), &doc).await, &catalog).unwrap()
}

pub(super) async fn any_chat(agent: &str) -> RoutingTable {
    routes_to(
        agent,
        json!({"conversation": {"kind": "any"}, "memory": {"mode": "persistent"}}),
    )
    .await
}

pub(super) fn question_posts(http: &HttpMock) -> Vec<Value> {
    http.calls()
        .iter()
        .filter(|(path, body)| path == "/api/chat.postMessage" && body.contains("dekopon-answer-0"))
        .map(|(_, body)| serde_json::from_str(body).unwrap())
        .collect()
}

fn question_post(http: &HttpMock) -> Value {
    let posts = question_posts(http);
    let [post] = posts.as_slice() else {
        panic!("one question is posted: {posts:?}");
    };
    post.clone()
}

fn as_slack_returns(mut post: Value) -> Value {
    let escape = |text: &mut Value| {
        let escaped = text
            .as_str()
            .unwrap()
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");
        *text = json!(escaped);
    };
    for block in post["blocks"].as_array_mut().unwrap() {
        block["block_id"] = json!("b1");
        match block["type"].as_str().unwrap() {
            "section" => escape(&mut block["text"]["text"]),
            "actions" => {
                for button in block["elements"].as_array_mut().unwrap() {
                    escape(&mut button["text"]["text"]);
                }
            }
            "rich_text" => {}
            other => panic!("unexpected block {other}"),
        }
    }
    post["user"] = json!(BOT_USER);
    post["ts"] = json!("1700000000.000100");
    post
}

fn press_frame(user: &str, message: &Value, choice: usize) -> Value {
    let buttons = message["blocks"].as_array().unwrap().last().unwrap();
    let mut action = buttons["elements"][choice].clone();
    action["action_ts"] = json!(PRESSED);
    json!({"type": "interactive", "envelope_id": format!("press-{user}-{choice}"), "payload": {
        "type": "block_actions", "team": {"id": TEAM}, "user": {"id": user},
        "channel": {"id": "GROOM"}, "message": message, "actions": [action],
    }})
}

async fn gateway(frames: Vec<Value>) -> SlackTransport {
    let socket = spawn_socket_mock(frames);
    let http = spawn_http_mock(slack_handler(vec![socket.url]));
    let mut transport = slack(&http.base);
    transport.connect().await.unwrap();
    transport
}

async fn next_press(transport: &mut SlackTransport) -> Press {
    let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
        .await
        .expect("the press arrives")
        .unwrap();
    let TransportEvent::Question(press) = event else {
        panic!("expected a press, not {event:?}");
    };
    *press
}

fn resolve(
    driver: &Arc<dyn ChatDriver>,
    press: Press,
    routes: &RoutingTable,
) -> Option<Resolution> {
    driver.slack().unwrap().answer_question(press, routes)
}

fn pending(chat: Chat, question: Question) -> Box<Pending> {
    let message = inbound(chat, "Format the result");
    Box::new(Pending {
        question,
        request_name: None,
        request: message.text.clone(),
        agent: "reviewer".parse().unwrap(),
        received: std::time::Instant::now(),
        room: message.slack_room_text.is_some(),
        private_follow: message.slack_private_follow,
        subject: message.subject.name().clone(),
        user_id: None,
        conversation: message.conversation,
    })
}

fn which_format() -> Question {
    Question {
        kind: dekopon_shell::QuestionKind::Ask,
        question: "Which format?".into(),
        choices: vec!["Text".into(), "JSON".into()],
        snippet: None,
        diff_url: None,
    }
}

async fn posted(chat: Chat, question: Question) -> (Arc<dyn ChatDriver>, Value) {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let driver = slack(&http.base).driver();
    let target = inbound(chat, "").liveness.unwrap();
    driver
        .slack()
        .unwrap()
        .ask(&target, pending(chat, question))
        .await
        .unwrap();
    assert_eq!(http.calls().len(), 1);
    (driver, question_post(&http))
}

async fn asked(chat: Chat, question: Question) -> (Arc<dyn ChatDriver>, Value) {
    let (driver, post) = posted(chat, question).await;
    (driver, as_slack_returns(post))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_press_after_a_restart_goes_on_in_the_history_that_holds_the_request() {
    let routes = any_chat("reviewer").await;
    for chat in [
        Chat::Direct,
        Chat::Channel,
        Chat::Group,
        Chat::PrivateThread,
        Chat::FollowedThread,
    ] {
        let mut histories = Vec::new();
        for restarted in [false, true] {
            let case = format!("{chat:?} restarted={restarted}");
            let directory = temporary();
            let journal = temporary();
            let grant = || {
                ResponseEnvelope::chat_capabilities(
                    vec![capability("cli-probe.upper")],
                    Vec::new(),
                    BTreeMap::new(),
                    Some("alice".parse().unwrap()),
                )
            };
            let (broker, _) = host_action_responses(
                directory.path(),
                vec![grant(), grant()],
                &["gateway-actions.ask"],
            )
            .await;
            let models = ModelScript::new([
                script_call("ask 'Which format?' Text JSON"),
                answer("Here is the JSON."),
            ]);
            let runner = || {
                journaled_runner(
                    broker.clone(),
                    Arc::new(Arc::clone(&models)),
                    journal.path(),
                )
            };
            let mut route = routes.first_route().clone();
            route.follow = true;
            let http = spawn_http_mock(slack_handler(Vec::new()));
            let asker = slack(&http.base).driver();
            let before = runner();
            run_session(
                Arc::clone(&before),
                route.clone(),
                inbound(chat, "Format the r-7313 result"),
                Arc::clone(&asker),
            )
            .await;
            let post = as_slack_returns(question_post(&http));

            let mut second = gateway(vec![press_frame("U1", &post, 1)]).await;
            let press = next_press(&mut second).await;
            let (runner, driver) = if restarted {
                drop(before);
                (runner(), second.driver())
            } else {
                (before, asker)
            };
            let resolution = resolve(&driver, press, &routes).expect("the press is taken");
            let shown = resolution.edit["blocks"].as_array().unwrap();
            assert_eq!(shown[0]["text"]["text"], "Which format?", "{case}");
            assert_eq!(shown[1]["text"]["text"], "Selected: JSON", "{case}");
            assert_eq!(shown.len(), 2, "{case}");
            let message = resolution.message.expect("the press starts a turn");
            let place = format!(
                "{} {:?} {} {:?} {:?} {:?}",
                serde_json::to_string(&message.conversation).unwrap(),
                message.message_id,
                message.slack_private_follow,
                message.slack_room_text,
                message.reply,
                message.liveness,
            );
            run_session(runner, route.clone(), message, driver).await;

            assert_eq!(models.requests(), 2, "{case}: one turn");
            let prompt = models.prompt(1);
            let turn = &prompt.iter().rfind(|(role, _)| role == "user").unwrap().1;
            assert!(turn.contains("Question: Which format?"), "{case}: {turn}");
            assert!(turn.contains("Selected: JSON"), "{case}: {turn}");
            assert!(
                prompt
                    .iter()
                    .any(|(_, text)| text.contains("Format the r-7313 result")),
                "{case}: {prompt:?}"
            );
            let files = journal_files(journal.path(), &route);
            assert_eq!(files.len(), 1, "{case}: {files:?}");
            let rows = journal_records(&journal.path().join("reviewer").join(&files[0]));
            assert_eq!(rows.len(), 2, "{case}: {rows:?}");
            histories.push((place, files));
        }
        assert_eq!(histories[0], histories[1], "{chat:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_changes_nothing_a_question_showed_and_its_first_press_is_the_only_one() {
    let routes = any_chat("reviewer").await;
    let (asker, message) = asked(
        Chat::Group,
        Question {
            kind: dekopon_shell::QuestionKind::Ask,
            question: "Keep <b> & \"x\"?".into(),
            choices: vec!["Keep <b>".into(), "Drop & go".into()],
            snippet: Some("if a < b && c {\n  go();\n}".into()),
            diff_url: Some("https://example.org/7.diff?a=1&b=2".into()),
        },
    )
    .await;
    let mut restarted = gateway(vec![
        press_frame("U1", &message, 1),
        press_frame("U1", &message, 1),
        press_frame("U1", &message, 0),
    ])
    .await;
    let remembered = resolve(&asker, next_press(&mut restarted).await, &routes).unwrap();
    let driver = restarted.driver();
    let rebuilt = resolve(&driver, next_press(&mut restarted).await, &routes).unwrap();
    assert_eq!(rebuilt.edit, remembered.edit);
    let text = rebuilt.message.unwrap().text;
    assert_eq!(
        remembered.message.unwrap().text,
        format!("{text}\nOriginal request:\nFormat the result")
    );
    assert!(text.contains("Selected: Drop & go"), "{text}");
    assert!(
        resolve(&driver, next_press(&mut restarted).await, &routes).is_none(),
        "a second press"
    );
}

fn sixteen_link_watch(note: &str) -> String {
    let mut watch = String::from("Set this GitHub watch here?\n");
    for id in 1..=16 {
        watch.push_str(&format!(
            "https://github.com/acme/widget/pull/{id}: runs on the current commit ending in failure, timed_out, startup_failure, and closing, which ends this link. Passing runs stay quiet. To hear passes too, add success to --where conclusion. Check now: gh pr checks {id} -R acme/widget\n"
        ));
    }
    watch.push_str("Comments stay quiet.\n");
    watch.push_str(note);
    watch.push_str("\n\nYes also lets me set future repeating reminders and GitHub watches for you across chats. Just this once allows only this one. The other choices skip this and stop suggestions for 30 days or forever.");
    watch
}

fn long_watch() -> String {
    let mut note = String::from(
        "Report the failing checks & include the first error for each pull request.\n",
    );
    for id in 1..=16 {
        note.push_str(&format!(
            "#{id}: compare the logs with build <baseline-{id}>.\n"
        ));
    }
    let watch = sixteen_link_watch(note.trim_end());
    assert!(watch.chars().count() > 4_000);
    watch
}

const REPEAT_LABELS: [&str; 4] = ["Yes", "Just this once", "Not for 30 days", "Never"];

fn assert_repeat_offer<'a>(post: &'a Value, question: &str) -> &'a [Value] {
    let (actions, sections) = post["blocks"].as_array().unwrap().split_last().unwrap();
    let mut shown = String::new();
    for block in sections {
        assert_eq!(block["type"], "section");
        assert_eq!(block["text"]["type"], "plain_text");
        let part = block["text"]["text"].as_str().unwrap();
        let length = part.chars().count();
        assert!(
            (1..=3_000).contains(&length),
            "{length} characters in one section"
        );
        shown.push_str(part);
    }
    assert_eq!(shown, question);
    assert!(notification_length(post["text"].as_str().unwrap()) <= 3_000);
    assert_eq!(actions["type"], "actions");
    let buttons = actions["elements"].as_array().unwrap();
    assert_eq!(buttons.len(), REPEAT_LABELS.len());
    for (button, label) in buttons.iter().zip(REPEAT_LABELS) {
        assert_eq!(button["type"], "button");
        assert_eq!(button["text"]["text"], label);
    }
    sections
}

fn assert_repeat_notifications(post: &Value, edit: &Value, question: &str) {
    let labels = REPEAT_LABELS.join(" / ");
    let (proposal, consent) = question.rsplit_once("\n\n").unwrap();
    for (body, selection) in [(post, ""), (edit, "\nSelected: Just this once")] {
        let text = body["text"].as_str().unwrap();
        let full = format!("{question}\n{labels}{selection}");
        if notification_length(&full) <= 3_000 {
            assert_eq!(text, full);
        } else {
            assert!(text.starts_with(proposal.lines().next().unwrap()));
            assert!(
                text.ends_with(&format!("{consent}\n{labels}{selection}")),
                "missing consent or choices in {text}"
            );
            assert!(text.contains("[Proposal shortened.]"));
            assert!(notification_length(text) <= 3_000);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_repeat_offer_and_its_choice_survive_restart_in_one_message() {
    let routes = any_chat("reviewer").await;
    let limit = format!("{}<🔎&", "a".repeat(2_997));
    for (proposal, count) in [(long_watch(), 2), (format!("{limit}>"), 2), (limit, 1)] {
        let question = Question {
            kind: dekopon_shell::QuestionKind::ConfirmRepeat([7; 32]),
            question: proposal,
            choices: crate::wake::REPEAT_ANSWERS
                .map(|(label, _)| label.to_owned())
                .into(),
            snippet: None,
            diff_url: None,
        };
        let (asker, post) = posted(Chat::Group, question.clone()).await;
        let sections = assert_repeat_offer(&post, &question.question);
        assert_eq!(sections.len(), count);
        let message = as_slack_returns(post.clone());
        let mut transport = gateway(vec![
            press_frame("U2", &message, 0),
            press_frame("U1", &message, 1),
            press_frame("U1", &message, 1),
            press_frame("U1", &message, 0),
        ])
        .await;
        let remembered = resolve(&asker, next_press(&mut transport).await, &routes).unwrap();
        let restarted = transport.driver();
        let rebuilt = resolve(&restarted, next_press(&mut transport).await, &routes).unwrap();
        assert_eq!(rebuilt.edit, remembered.edit);
        assert!(rebuilt.choice.is_none() && remembered.choice.is_none());
        let (selected, edited) = rebuilt.edit["blocks"]
            .as_array()
            .unwrap()
            .split_last()
            .unwrap();
        assert_eq!(edited, sections);
        assert_eq!(slack_size_error("chat.update", &rebuilt.edit), None);
        let fallback = rebuilt.edit["text"].as_str().unwrap();
        assert!(fallback.ends_with("Selected: Just this once"));
        if question.question.contains('\n') {
            assert!(
                sections[0]["text"]["text"]
                    .as_str()
                    .unwrap()
                    .ends_with('\n')
            );
            assert_repeat_notifications(&post, &rebuilt.edit, &question.question);
        }
        assert_eq!(selected["type"], "section");
        assert_eq!(selected["text"]["text"], "Selected: Just this once");
        let text = rebuilt.message.unwrap().text;
        assert!(text.contains(&format!(
            "Question: {}\nSelected: Just this once",
            question.text()
        )));
        assert!(text.contains("--asked for this one only"));
        assert_eq!(
            remembered.message.unwrap().text,
            format!("{text}\nOriginal request:\nFormat the result")
        );
        assert!(resolve(&restarted, next_press(&mut transport).await, &routes).is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_questions_about_one_message_each_take_their_press_after_a_restart() {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let asker = slack(&http.base).driver();
    let target = inbound(Chat::Direct, "").liveness.unwrap();
    for _ in 0..2 {
        let question = pending(Chat::Direct, which_format());
        let asked = asker.slack().unwrap().ask(&target, question).await;
        asked.unwrap();
    }
    let frames: Vec<Value> = question_posts(&http)
        .into_iter()
        .map(|post| press_frame("U1", &as_slack_returns(post), 1))
        .collect();
    let mut restarted = gateway(frames).await;
    let routes = any_chat("reviewer").await;
    for _ in 0..2 {
        let press = next_press(&mut restarted).await;
        let resolution = resolve(&restarted.driver(), press, &routes).expect("the press is taken");
        assert!(resolution.message.is_some());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn somebody_elses_press_after_a_restart_does_nothing() {
    let (_, message) = asked(Chat::Group, which_format()).await;
    let mut restarted = gateway(vec![
        press_frame("U2", &message, 0),
        press_frame("U1", &message, 1),
    ])
    .await;
    let press = next_press(&mut restarted).await;
    let routes = any_chat("reviewer").await;
    let resolution = resolve(&restarted.driver(), press, &routes).unwrap();
    let message = resolution.message.expect("only the asked person's press");
    assert!(message.text.contains("Selected: JSON"), "{}", message.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_that_cannot_go_on_after_a_restart_lapses() {
    let (_, message) = asked(Chat::Direct, which_format()).await;
    let with_value = |value: &str| {
        let mut old = message.clone();
        for button in old["blocks"][1]["elements"].as_array_mut().unwrap() {
            button["value"] = json!(value);
        }
        old
    };
    let mut unreadable = message.clone();
    unreadable["blocks"][0] = json!({"type": "divider"});
    let mut no_label = press_frame("U1", &message, 1);
    no_label["payload"]["message"]["blocks"][1]["elements"]
        .as_array_mut()
        .unwrap()
        .truncate(1);
    let same = any_chat("reviewer").await;
    let private =
        |subject: &str| json!({"conversation": {"kind": ["directMessage"]}, "subjects": [subject]});
    let person = "drn:slack:user:t0123abc:u1";
    let cases = [
        ("unchanged", &message, &same, true),
        (
            "their own route",
            &message,
            &routes_to("reviewer", private(person)).await,
            true,
        ),
        (
            "an older version's value",
            &with_value(&format!("U1:{ROOT}")),
            &same,
            false,
        ),
        (
            "a counted value",
            &with_value(&format!("U1:{ROOT}:7")),
            &same,
            false,
        ),
        ("an unreadable message", &unreadable, &same, false),
        ("another agent", &message, &any_chat("writer").await, false),
        (
            "no route for this chat",
            &message,
            &routes_to("reviewer", json!({"conversation": {"kind": ["channel"]}})).await,
            false,
        ),
        (
            "somebody else's route",
            &message,
            &routes_to("reviewer", private("drn:slack:user:t0123abc:u2")).await,
            false,
        ),
    ];
    let cases = cases
        .into_iter()
        .map(|(case, message, routes, goes_on)| {
            (case, press_frame("U1", message, 1), routes, goes_on)
        })
        .chain([("a message without the label", no_label, &same, false)]);
    let (capture, _subscriber) = capture_spans();
    for (case, frame, routes, goes_on) in cases {
        let mut restarted = gateway(vec![frame]).await;
        let press = next_press(&mut restarted).await;
        let resolution = resolve(&restarted.driver(), press, routes).expect(case);
        assert_eq!(resolution.message.is_some(), goes_on, "{case}");
        assert_eq!(resolution.edit["text"] == LAPSED, !goes_on, "{case}");
    }
    let unreadable: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|(fields, _)| fields.contains("slack.question.unreadable"))
        .collect();
    assert_eq!(unreadable.len(), 4, "{unreadable:?}");
    for (fields, parent) in &unreadable {
        assert_eq!(parent.as_deref(), Some("transport.receive"), "{fields}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Edit {
    Shown,
    ShownMidStop,
    Refused(&'static str),
    Throttled { seconds: u8 },
    Lost,
    Unanswered,
}

impl Edit {
    fn response(self) -> Vec<u8> {
        let (status, retry, body) = match self {
            Self::Shown | Self::ShownMidStop => ("200 OK", None, json!({"ok": true})),
            Self::Refused(error) => ("200 OK", None, json!({"ok": false, "error": error})),
            Self::Throttled { seconds } => (
                "429 Too Many Requests",
                Some(seconds),
                json!({"ok": false, "error": "ratelimited"}),
            ),
            Self::Lost => ("503 Service Unavailable", None, json!({"ok": false})),
            Self::Unanswered => return Vec::new(),
        };
        let retry = retry.map_or_else(String::new, |seconds| format!("Retry-After: {seconds}\r\n"));
        let body = body.to_string();
        format!(
            "HTTP/1.1 {status}\r\n{retry}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }
}

struct Answering {
    broker: ResolvedBroker,
    routes: Arc<RoutingTable>,
    models: Arc<ModelScript>,
    question: Value,
    // The question's message as Slack holds it: an edit changes it only when Slack takes the edit.
    message: Arc<Mutex<Value>>,
    edits: Arc<Mutex<Vec<(String, usize)>>>,
    stopping: Arc<AtomicBool>,
    grace: Duration,
    journal: tempfile::TempDir,
    _directory: tempfile::TempDir,
}

impl Answering {
    async fn new() -> Self {
        let directory = temporary();
        let journal = temporary();
        let grant = ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        );
        let (broker, _) = stub_broker(directory.path(), vec![grant.clone(), grant]).await;
        let models = ModelScript::new([answer("Here is the JSON."), answer("Again.")]);
        let (_, question) = asked(Chat::Direct, which_format()).await;
        Self {
            broker,
            routes: Arc::new(any_chat("reviewer").await),
            models,
            message: Arc::new(Mutex::new(question.clone())),
            question,
            edits: Arc::default(),
            stopping: Arc::default(),
            grace: Duration::from_secs(20),
            journal,
            _directory: directory,
        }
    }

    async fn started_gateway(&self, presses: usize, edits: &[Edit]) -> SlackTransport {
        let mut frame = press_frame("U1", &self.question, 1);
        frame["payload"]["message"] = self.message.lock().clone();
        let frames = vec![frame; presses];
        let slack = slack_handler(vec![spawn_socket_mock(frames).url]);
        let left = Mutex::new(VecDeque::from(edits.to_vec()));
        let (seen, models) = (Arc::clone(&self.edits), Arc::clone(&self.models));
        let (message, stopping) = (Arc::clone(&self.message), Arc::clone(&self.stopping));
        let base = serve_http(move |path, _, body| {
            if path != "/api/chat.update" {
                let body = slack(path, body).to_string();
                return format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .into_bytes();
            }
            let edit: Value = serde_json::from_str(body).unwrap();
            let text = edit["text"].as_str().unwrap().to_owned();
            seen.lock().push((text, models.requests()));
            let answer = left.lock().pop_front().unwrap_or(Edit::Shown);
            if matches!(answer, Edit::ShownMidStop) {
                let bound = std::time::Instant::now() + Duration::from_secs(20);
                while !stopping.load(Ordering::SeqCst) && std::time::Instant::now() < bound {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            if matches!(answer, Edit::Shown | Edit::ShownMidStop) {
                message.lock()["blocks"] = edit["blocks"].clone();
            }
            answer.response()
        });
        let mut transport = super::slack(&base);
        transport.connect().await.unwrap();
        transport
    }

    async fn press(&self, transport: &mut SlackTransport) {
        self.press_and_stop(transport, None).await;
    }

    fn runner(&self) -> Arc<SessionRunner> {
        journaled_runner(
            self.broker.clone(),
            Arc::new(Arc::clone(&self.models)),
            self.journal.path(),
        )
    }

    async fn press_and_stop(
        &self,
        transport: &mut SlackTransport,
        stop_after_edits: Option<usize>,
    ) {
        self.press_and_stop_with(self.runner(), transport, stop_after_edits)
            .await;
    }

    async fn press_and_stop_with(
        &self,
        runner: Arc<SessionRunner>,
        transport: &mut SlackTransport,
        stop_after_edits: Option<usize>,
    ) {
        let press = next_press(transport).await;
        let (sender, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 2);
        let serving = serve(
            runner,
            Arc::clone(&self.routes),
            Arc::default(),
            Arc::new(BTreeMap::from([(
                "scientist-slack".to_owned(),
                transport.driver(),
            )])),
            Arc::default(),
            receiver,
            std::future::pending(),
            self.grace,
        );
        let events = async {
            sender
                .try_send(TransportEvent::Question(Box::new(press)))
                .unwrap();
            if let Some(edits) = stop_after_edits {
                yield_until("the choice's edit arrives", || {
                    self.edits.lock().len() == edits
                })
                .await;
                let asked = inbound(Chat::Direct, "stop");
                let mut stop = crate::transport::CancelRequest::of(&asked);
                stop.via = CancelVia::Button;
                sender
                    .try_send(TransportEvent::CancelRequested(stop))
                    .unwrap();
                let again = next_press(transport).await;
                sender
                    .try_send(TransportEvent::Question(Box::new(again)))
                    .unwrap();
            }
            drop(sender);
        };
        let (outcome, ()) = tokio::join!(serving, events);
        assert!(matches!(outcome, crate::ServeOutcome::TransportsLost));
    }

    fn edits(&self) -> Vec<(String, usize)> {
        self.edits.lock().clone()
    }
}

const CHOSEN: &str = "Selected: JSON";

#[tokio::test(flavor = "multi_thread")]
async fn a_choice_slack_would_not_show_runs_once_across_a_restart_and_a_new_press() {
    for refusal in [
        vec![Edit::Refused("cant_update_message")],
        vec![
            Edit::Throttled { seconds: 0 },
            Edit::Throttled { seconds: 0 },
        ],
    ] {
        let case = format!("{refusal:?}");
        let turn = Answering::new().await;
        let mut first = turn.started_gateway(2, &refusal.repeat(2)).await;
        turn.press(&mut first).await;
        assert_eq!(turn.edits().len(), refusal.len(), "{case}");
        turn.press(&mut first).await;
        assert_eq!(turn.edits().len(), 2 * refusal.len(), "{case}: still open");
        assert_eq!(turn.models.requests(), 0, "{case}: nothing started");

        let mut restarted = turn.started_gateway(2, &[]).await;
        turn.press(&mut restarted).await;
        assert_eq!(turn.models.requests(), 1, "{case}");
        turn.press(&mut restarted).await;
        assert_eq!(turn.models.requests(), 1, "{case}: a second press");
        assert_eq!(turn.edits().len(), 2 * refusal.len() + 1, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_throttled_choice_waits_and_is_shown_before_its_turn_starts() {
    let turn = Answering::new().await;
    let mut gateway = turn
        .started_gateway(1, &[Edit::Throttled { seconds: 1 }])
        .await;
    turn.press(&mut gateway).await;
    let edits = turn.edits();
    assert_eq!(edits.len(), 2, "{edits:?}");
    for (text, model_calls) in &edits {
        assert!(text.ends_with(CHOSEN), "{edits:?}");
        assert_eq!(*model_calls, 0, "{edits:?}");
    }
    assert_eq!(turn.models.requests(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_choice_whose_edit_got_no_clear_answer_is_shown_again_and_runs_once_across_a_restart() {
    for lost in [Edit::Lost, Edit::Unanswered] {
        let turn = Answering::new().await;
        let mut first = turn.started_gateway(1, &[lost]).await;
        turn.press(&mut first).await;
        let edits = turn.edits();
        assert_eq!(edits.len(), 2, "{lost:?}: {edits:?}");
        for (text, model_calls) in &edits {
            assert!(text.ends_with(CHOSEN), "{lost:?}: {edits:?}");
            assert_eq!(*model_calls, 0, "{lost:?}: {edits:?}");
        }
        assert_eq!(turn.models.requests(), 1, "{lost:?}");

        let mut restarted = turn.started_gateway(1, &[]).await;
        turn.press(&mut restarted).await;
        assert_eq!(turn.models.requests(), 1, "{lost:?}: after a restart");
        assert_eq!(turn.edits().len(), 2, "{lost:?}: after a restart");
        let shown = turn.message.lock()["blocks"][1]["text"]["text"].clone();
        assert_eq!(shown, CHOSEN, "{lost:?}: after a restart");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_choice_that_may_be_shown_or_has_no_message_left_still_starts_its_turn() {
    const THROTTLED: Edit = Edit::Throttled { seconds: 0 };
    for tries in [
        vec![Edit::Refused("message_not_found")],
        vec![Edit::Lost, Edit::Lost],
        vec![Edit::Lost, Edit::Refused("cant_update_message")],
        vec![Edit::Lost, THROTTLED, THROTTLED],
        vec![THROTTLED, Edit::Lost, Edit::Shown],
    ] {
        let turn = Answering::new().await;
        let mut gateway = turn.started_gateway(1, &tries).await;
        turn.press(&mut gateway).await;
        assert_eq!(turn.edits().len(), tries.len(), "{tries:?}");
        assert_eq!(turn.models.requests(), 1, "{tries:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_before_the_choice_is_shown_cancels_it_whatever_is_pressed_next() {
    const THROTTLED: Edit = Edit::Throttled { seconds: 1 };
    for (tries, stop_after) in [
        (vec![THROTTLED, Edit::Shown, THROTTLED], 1),
        (vec![Edit::Lost, THROTTLED, Edit::Shown], 2),
    ] {
        let turn = Answering::new().await;
        let mut gateway = turn.started_gateway(3, &tries).await;
        turn.press_and_stop(&mut gateway, Some(stop_after)).await;
        turn.press(&mut gateway).await;
        assert_eq!(turn.models.requests(), 0, "{tries:?}");
        let edits = turn.edits();
        assert_eq!(edits.len(), 4, "{tries:?}: {edits:?}");
        assert_eq!(edits[3].0, "Question cancelled.", "{tries:?}: {edits:?}");
        let message = turn.message.lock().clone();
        assert_eq!(
            message["blocks"][0]["text"]["text"], "Question cancelled.",
            "{tries:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_choice_still_throttled_when_the_gateway_stops_runs_once_when_pressed_again() {
    let mut turn = Answering::new().await;
    turn.grace = Duration::from_millis(500);
    let mut first = turn
        .started_gateway(1, &[Edit::Throttled { seconds: 30 }])
        .await;
    turn.press(&mut first).await;
    assert_eq!(turn.edits().len(), 1);
    assert_eq!(turn.models.requests(), 0);

    turn.grace = Duration::from_secs(20);
    let mut restarted = turn.started_gateway(1, &[]).await;
    turn.press(&mut restarted).await;
    assert_eq!(turn.models.requests(), 1);
}

struct StallsTheStop(Arc<AtomicBool>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StallsTheStop {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut drops_a_message = false;
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                drops_a_message |=
                    field.name() == "outcome" && format!("{value:?}") == "\"stopped\"";
            },
        );
        if drops_a_message && !self.0.swap(true, Ordering::SeqCst) {
            // The stop has looked at the running turns and not yet at the questions.
            std::thread::sleep(Duration::from_millis(300));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_under_way_as_slack_shows_the_choice_still_cancels_it() {
    use crate::session::Admit;
    use tracing_subscriber::prelude::*;
    let turn = Answering::new().await;
    let mut gateway = turn.started_gateway(2, &[Edit::ShownMidStop]).await;
    let runner = turn.runner();
    let admit = |text| {
        runner.gate.admit(
            turn.routes.first_route(),
            inbound(Chat::Direct, text),
            crate::collection::Dispositions::new(vec![tracing::Span::none()]),
        )
    };
    let Admit::Admitted(held, _, _) = admit("Count the rows") else {
        panic!("the first message has a turn");
    };
    assert!(matches!(admit("And the columns"), Admit::Steered));
    let stalls = StallsTheStop(Arc::clone(&turn.stopping));
    let subscriber = tracing_subscriber::registry().with(stalls).set_default();
    turn.press_and_stop_with(Arc::clone(&runner), &mut gateway, Some(1))
        .await;
    drop((subscriber, held));
    assert!(turn.stopping.load(Ordering::SeqCst));
    assert_eq!(turn.models.requests(), 0);
    let message = turn.message.lock().clone();
    assert_eq!(message["blocks"][0]["text"]["text"], "Question cancelled.");
}

mod repeating_wakes;
