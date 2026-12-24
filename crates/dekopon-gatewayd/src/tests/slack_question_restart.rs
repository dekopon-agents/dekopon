use super::slack_room_journal::room_message;
use super::*;
use crate::transport::{
    SlackRoomText,
    slack::{
        SlackTransport,
        question::{Pending, Press, Resolution},
    },
};
use dekopon_agent::prompt::Question;

const ROOT: &str = "1700000000.000001";
const PRESSED: &str = "1700000000.000200";
const LAPSED: &str = "This question has lapsed.";

#[derive(Clone, Copy, Debug)]
enum Chat {
    Direct,
    Channel,
    Group,
    PrivateThread,
    FollowedThread,
}

fn inbound(chat: Chat, text: &str) -> InboundMessage {
    let mut inbound = room_message("u1", ROOT, ROOT, text);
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
        thread_ts: ROOT.into(),
        message_ts: ROOT.into(),
        initiator_user_id: "U1".into(),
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

async fn any_chat(agent: &str) -> RoutingTable {
    routes_to(
        agent,
        json!({"conversation": {"kind": "any"}, "memory": {"mode": "persistent"}}),
    )
    .await
}

fn question_post(http: &HttpMock) -> Value {
    let posts: Vec<Value> = http
        .calls()
        .iter()
        .filter(|(path, body)| path == "/api/chat.postMessage" && body.contains("dekopon-answer-0"))
        .map(|(_, body)| serde_json::from_str(body).unwrap())
        .collect();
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
        request: message.text.clone(),
        agent: "reviewer".parse().unwrap(),
        received: std::time::Instant::now(),
        room: message.slack_room_text.is_some(),
        private_follow: message.slack_private_follow,
        subject: message.subject.name().clone(),
        conversation: message.conversation,
    })
}

fn which_format() -> Question {
    Question {
        question: "Which format?".into(),
        choices: vec!["Text".into(), "JSON".into()],
        snippet: None,
        diff_url: None,
    }
}

async fn asked(chat: Chat, question: Question) -> (Arc<dyn ChatDriver>, Value) {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let driver = slack(&http.base).driver();
    let target = inbound(chat, "").liveness.unwrap();
    driver
        .slack()
        .unwrap()
        .ask(&target, pending(chat, question))
        .await
        .unwrap();
    (driver, as_slack_returns(question_post(&http)))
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
                    None,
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
            let mut route = routes.routes()[0].clone();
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
    for (case, message, routes, goes_on) in cases {
        let mut restarted = gateway(vec![press_frame("U1", message, 1)]).await;
        let press = next_press(&mut restarted).await;
        let resolution = resolve(&restarted.driver(), press, routes).expect(case);
        assert_eq!(resolution.message.is_some(), goes_on, "{case}");
        assert_eq!(resolution.edit["text"] == LAPSED, !goes_on, "{case}");
    }
}
