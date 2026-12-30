use super::*;
use crate::{
    settings::{Patch, RepeatChoice, RepeatPolicy},
    tests::{
        slack_room_journal::mapped,
        wakes::{stored_wakes, wake_store},
    },
    transport::slack::question::Settled,
};
use std::time::SystemTime;

const REPEAT: &str = "wake every 1d 'Look at the open pull requests.'";
const FOLLOW: &str = "wake on https://github.com/acme/widget/pull/42 'Report the checks.'";

async fn routes() -> Arc<RoutingTable> {
    let directory = temporary();
    let mut doc = document(directory.path());
    let transport = inbound(Chat::Group, "").transport;
    doc["transports"] = json!([
        {"name":transport,"kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"},
        {"name":"github","kind":"githubWebhook","bind":"127.0.0.1:9080","secretEnv":"PATH"}
    ]);
    doc["routes"] = json!([
        {"agent":"reviewer","transport":transport,"conversation":{"kind":"any"},"memory":{"mode":"persistent"}},
        {"agent":"reviewer","transport":"github","conversation":{"kind":["channel"],"container":"acme","ids":["acme.widget"]},"githubEvents":["workflow_run"],"memory":{"mode":"oneShot"}}
    ]);
    doc["sessions"] = json!({"memory":{"path":directory.path().join("journal")},"assets":{"path":directory.path().join("assets")}});
    Arc::new(
        RoutingTable::bind(
            &resolved(directory.path(), &doc).await,
            &catalog(true, Some("reasoning")),
        )
        .unwrap(),
    )
}

struct Turn {
    driver: Arc<dyn ChatDriver>,
    http: HttpMock,
    posts: Vec<Value>,
    model: Arc<ModelScript>,
}

async fn turn(
    directory: &Path,
    routes: &Arc<RoutingTable>,
    person: &str,
    message: InboundMessage,
    command: &str,
) -> Turn {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let driver = slack(&http.base).driver();
    let model = run_with_driver(
        directory,
        routes,
        person,
        message,
        command,
        Arc::clone(&driver),
    )
    .await;
    Turn {
        posts: question_posts(&http),
        driver,
        http,
        model,
    }
}

async fn run_with_driver(
    directory: &Path,
    routes: &Arc<RoutingTable>,
    person: &str,
    mut message: InboundMessage,
    command: &str,
    driver: Arc<dyn ChatDriver>,
) -> Arc<ModelScript> {
    let socket = temporary();
    let (broker, _) = host_action_responses(
        socket.path(),
        vec![mapped(person, "cli-probe.upper")],
        FIXTURE_WAKE_ACTIONS,
    )
    .await;
    let model = ModelScript::new([script_call(command), answer("Done.")]);
    let journal = directory.join("journal");
    let mut runner = Arc::into_inner(journaled_runner(
        broker,
        Arc::new(Arc::clone(&model)),
        &journal,
    ))
    .unwrap();
    let store = wake_store(directory);
    runner.durable = store.durable_for_test().cloned();
    runner.wakes = Some(store);
    let runner = Arc::new(runner);
    let mut dispatcher = Dispatcher::new(&runner, routes)
        .with_drivers(BTreeMap::from([(message.transport.clone(), driver)]));
    message.addressed = Some(true);
    dispatcher.dispatch(NO_STOP_WORDS, message);
    dispatcher.finish_sessions().await;
    model
}

async fn settle(
    driver: &Arc<dyn ChatDriver>,
    resolution: Resolution,
    store: Arc<crate::store::DurableStore>,
) -> Settled {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
    runner.durable = Some(store);
    let slack = driver.slack().unwrap();
    let shown = slack
        .show_answer(
            resolution.key,
            resolution.edit,
            resolution.message.unwrap(),
            resolution.choice,
            &runner,
        )
        .await;
    slack.settle_answer(shown)
}

fn only_call(http: &HttpMock, method: &str) -> Value {
    let calls = http.calls();
    let mut matching = calls.iter().filter(|(path, _)| path == method);
    let (_, body) = matching
        .next()
        .unwrap_or_else(|| panic!("missing {method}"));
    assert!(matching.next().is_none(), "multiple calls to {method}");
    serde_json::from_str(body).unwrap()
}

async fn press(
    path: &Path,
    routes: &RoutingTable,
    posted: &Value,
    index: usize,
    driver: Option<Arc<dyn ChatDriver>>,
) -> InboundMessage {
    let mut transport = gateway(vec![
        press_frame("U2", posted, (index + 1) % REPEAT_LABELS.len()),
        press_frame("U1", posted, index),
        press_frame("U1", posted, index),
    ])
    .await;
    let driver = driver.unwrap_or_else(|| transport.driver());
    let resolution = resolve(&driver, next_press(&mut transport).await, routes).unwrap();
    let store = wake_store(path);
    let Settled::Start(message) = settle(
        &driver,
        resolution,
        Arc::clone(store.durable_for_test().unwrap()),
    )
    .await
    else {
        panic!("a saved decision starts the next turn");
    };
    assert_eq!(message.subject, inbound(Chat::Group, "").subject);
    assert!(resolve(&driver, next_press(&mut transport).await, routes).is_none());
    *message
}

async fn resume(
    path: &Path,
    routes: &Arc<RoutingTable>,
    message: InboundMessage,
    command: &str,
    index: usize,
) -> Turn {
    let instruction = match index {
        0 => "Set the proposed reminder or watch now",
        1 => "--asked for this one only",
        _ => "Go on without setting",
    };
    let once;
    let script = if index == 1 {
        once = format!("{command} --asked");
        &once
    } else {
        command
    };
    let resumed = turn(path, routes, "alice", message, script).await;
    assert!(resumed.posts.is_empty(), "asked again for {command}");
    let prompt = resumed.model.prompt(0);
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "user" && text.contains(instruction)),
        "{prompt:?}"
    );
    resumed
}

fn assert_repeat_policy(store: &crate::wake::WakeStore, index: usize, model: &ModelScript) {
    let saved = store
        .durable_for_test()
        .unwrap()
        .settings(&"alice".parse().unwrap(), &"reviewer".parse().unwrap())
        .unwrap();
    let now = SystemTime::now();
    let expected = match index {
        0 => RepeatPolicy::Yes,
        1 => {
            assert!(!saved.as_value().contains_key("repeatingWakes"));
            RepeatPolicy::Ask
        }
        2 => {
            let RepeatPolicy::NotUntil(date) = saved.repeating_wakes(now) else {
                panic!("no expiry")
            };
            assert!(tool_message(model, 1).contains(&date));
            assert_eq!(
                saved.repeating_wakes(humantime::parse_rfc3339(&date).unwrap()),
                RepeatPolicy::Ask
            );
            assert_eq!(
                saved.repeating_wakes(now + Duration::from_secs(31 * 86400)),
                RepeatPolicy::Ask
            );
            RepeatPolicy::NotUntil(date)
        }
        _ => RepeatPolicy::Never,
    };
    assert_eq!(
        saved.repeating_wakes(now + Duration::from_secs(29 * 86400)),
        expected
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suggested_sixteen_link_watch_honors_each_slack_choice_with_or_without_restart() {
    let routes = routes().await;
    let links: Vec<_> = (1..=16)
        .map(|id| format!("https://github.com/acme/widget/pull/{id}"))
        .collect();
    let command = format!("wake on {} check", links.join(" "));
    let question = sixteen_link_watch("check");
    for (index, label) in REPEAT_LABELS.into_iter().enumerate() {
        let selection = format!("Selected: {label}");
        let expected = format!(
            "Question: {question}\n{}\n{selection}",
            REPEAT_LABELS.join(" / ")
        );
        let mut decisions = Vec::new();
        for restarted in [false, true] {
            let directory = temporary();
            let path = directory.path();
            let offer = turn(
                path,
                &routes,
                "alice",
                inbound(Chat::Group, "Review the work"),
                &command,
            )
            .await;
            assert_eq!(offer.model.requests(), 1);
            assert!(stored_wakes(&wake_store(path)).is_empty());
            let post = only_call(&offer.http, "/api/chat.postMessage");
            let sections = assert_repeat_offer(&post, &question);
            let shown = as_slack_returns(post.clone());
            let driver = if restarted {
                drop(offer.driver);
                slack(&offer.http.base).driver()
            } else {
                offer.driver
            };
            let message = press(path, &routes, &shown, index, Some(driver)).await;
            let edit = only_call(&offer.http, "/api/chat.update");
            assert_eq!(edit["channel"], post["channel"]);
            assert_eq!(edit["ts"], shown["ts"]);
            assert_eq!(slack_size_error("chat.update", &edit), None);
            let (selected, edited) = edit["blocks"].as_array().unwrap().split_last().unwrap();
            assert_eq!(edited, sections);
            assert_eq!(selected["type"], "section");
            assert_eq!(selected["text"]["text"], selection);
            let decision = if restarted {
                message.text.as_str()
            } else {
                message.text.split_once("\nOriginal request:\n").unwrap().0
            };
            assert!(decision.contains(&expected));
            decisions.push(decision.to_owned());
            let resumed = resume(path, &routes, message, &command, index).await;
            assert!(
                resumed
                    .model
                    .prompt(0)
                    .iter()
                    .any(|(role, text)| role == "user" && text.contains(&expected))
            );
            let store = wake_store(path);
            assert_repeat_policy(&store, index, &resumed.model);
            let rows = stored_wakes(&store);
            assert_eq!(rows.len(), usize::from(index < 2), "{label}");
            if let [watch] = rows.as_slice() {
                assert_eq!(watch["note"], "check");
                assert_eq!(watch["kind"]["target"], json!(links));
                assert_eq!(
                    watch["kind"]["conclusions"],
                    json!(["failure", "timed_out", "startup_failure"])
                );
            }
        }
        assert_eq!(decisions[0], decisions[1], "{label}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn repeat_reminder_notifications_keep_consent_when_emoji_fill_the_budget() {
    let routes = routes().await;
    for note in [
        "Review the checks.".to_owned(),
        format!("{}\n\n{}", "🔎".repeat(44), "&".repeat(10)),
        "🔎".repeat(50),
    ] {
        let directory = temporary();
        let offer = turn(
            directory.path(),
            &routes,
            "alice",
            inbound(Chat::Group, "Review the work"),
            &format!("wake every 1d '{note}'"),
        )
        .await;
        let [post] = offer.posts.as_slice() else {
            panic!("expected one reminder offer")
        };
        let question = post["blocks"][0]["text"]["text"].as_str().unwrap();
        assert!(question.starts_with(&format!(
            "Remind you here every day until cancelled?\n{note}"
        )));
        let message = as_slack_returns(post.clone());
        let mut restarted = gateway(vec![press_frame("U1", &message, 1)]).await;
        let press = next_press(&mut restarted).await;
        let resolution = resolve(&restarted.driver(), press, &routes).unwrap();
        assert_eq!(resolution.edit["blocks"][0], post["blocks"][0]);
        assert_repeat_notifications(post, &resolution.edit, question);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_repeat_answer_survives_restart_and_applies_to_follows_in_another_chat() {
    let routes = routes().await;
    for (index, label) in REPEAT_LABELS.into_iter().enumerate() {
        let directory = temporary();
        let path = directory.path();
        let offer = turn(
            path,
            &routes,
            "alice",
            inbound(Chat::Group, "Review the work"),
            REPEAT,
        )
        .await;
        assert_eq!(offer.model.requests(), 1);
        assert!(stored_wakes(&wake_store(path)).is_empty());
        let [post] = offer.posts.as_slice() else {
            panic!("expected one offer: {:?}", offer.posts)
        };
        let text = post["text"].as_str().unwrap();
        for detail in [
            "every day",
            "Look at the open pull requests.",
            "across chats",
            "Yes / Just this once / Not for 30 days / Never",
        ] {
            assert!(text.contains(detail), "{text}");
        }
        let message = press(path, &routes, &as_slack_returns(post.clone()), index, None).await;
        assert!(message.text.contains(&format!("Selected: {label}")));
        let resumed = resume(path, &routes, message, REPEAT, index).await;
        let store = wake_store(path);
        assert_eq!(
            stored_wakes(&store).len(),
            usize::from(index < 2),
            "{label}"
        );
        assert_repeat_policy(&store, index, &resumed.model);
        drop(store);
        let another = turn(
            path,
            &routes,
            "alice",
            inbound(Chat::Direct, "Check the build"),
            FOLLOW,
        )
        .await;
        assert_eq!(another.posts.len(), usize::from(index == 1), "{label}");
        if index == 1 {
            let question = another.posts[0]["text"].as_str().unwrap();
            assert!(
                question.contains("https://github.com/acme/widget/pull/42")
                    && question.contains("failure, timed_out, startup_failure")
                    && question.contains("Report the checks."),
                "{question}"
            );
        } else {
            let result = tool_message(&another.model, 1);
            if index == 0 {
                assert!(
                    result.contains("Following https://github.com/acme/widget/pull/42"),
                    "{result}"
                );
            } else {
                assert!(
                    result.contains(label) && result.contains("Go on without it"),
                    "{result}"
                );
            }
        }
        let explicit = turn(
            path,
            &routes,
            "alice",
            inbound(Chat::Direct, "Set both"),
            &format!("{REPEAT} --asked; {FOLLOW} --asked"),
        )
        .await;
        if index >= 2 {
            assert_eq!(explicit.posts.len(), 1);
            assert!(stored_wakes(&wake_store(path)).is_empty());
            continue;
        }
        assert!(explicit.posts.is_empty());
        let result = tool_message(&explicit.model, 1);
        assert!(
            result.contains("Repeating until cancelled.")
                && result.contains("Following https://github.com/acme/widget/pull/42"),
            "{result}"
        );
        assert_eq!(stored_wakes(&wake_store(path)).len(), 3);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn buttonless_chats_explain_why_requested_reminders_and_watches_need_confirmation() {
    let routes = routes().await;
    for choice in [
        None,
        Some(RepeatChoice::Never),
        Some(RepeatChoice::NotFor30Days),
    ] {
        let directory = temporary();
        let path = directory.path();
        if let Some(choice) = choice {
            save_choice(path, &routes, choice);
        }
        let model = run_with_driver(
            path,
            &routes,
            "alice",
            inbound(Chat::Direct, "Set both"),
            &format!("{REPEAT} --asked; {FOLLOW} --asked"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result = tool_message(&model, 1);
        let stored = stored_wakes(&wake_store(path));
        if choice.is_some() {
            let refusal = "wake: This person's saved choice requires a button press to confirm this request. This turn cannot show confirmation buttons. Continue without setting it.";
            assert_eq!(
                result,
                format!("{refusal}\n{refusal}\n[exit code: 2]"),
                "{choice:?}"
            );
            assert!(stored.is_empty(), "{stored:?}");
        } else {
            assert!(result.contains("Repeating until cancelled."), "{result}");
            assert!(
                result.contains("Following https://github.com/acme/widget/pull/42"),
                "{result}"
            );
            assert_eq!(stored.len(), 2);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requested_reminders_need_a_fresh_answer_after_a_no() {
    requested_after_no(Chat::Direct, "wake every 1d review").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requested_watches_need_a_fresh_answer_after_a_no() {
    requested_after_no(Chat::Group, FOLLOW).await;
}

fn saved_policy(path: &Path, routes: &RoutingTable) -> RepeatPolicy {
    wake_store(path)
        .durable_for_test()
        .unwrap()
        .settings(&"alice".parse().unwrap(), &routes.first_route().agent)
        .unwrap()
        .repeating_wakes(SystemTime::now())
}

fn save_choice(path: &Path, routes: &RoutingTable, choice: RepeatChoice) {
    wake_store(path)
        .durable_for_test()
        .unwrap()
        .patch_settings(
            &"alice".parse().unwrap(),
            &routes.first_route().agent,
            Patch::repeating_wakes(choice),
        )
        .unwrap();
}

async fn confirm_after_no(
    path: &Path,
    routes: &Arc<RoutingTable>,
    chat: Chat,
    choice: RepeatChoice,
    requested: &str,
    index: usize,
) -> InboundMessage {
    save_choice(path, routes, choice);
    let before = saved_policy(path, routes);
    let post = offer(path, routes, inbound(chat, "Please set it"), requested).await;
    assert!(
        stored_wakes(&wake_store(path)).is_empty(),
        "{choice:?} {requested}"
    );
    let message = press(path, routes, &post, index, None).await;
    assert!(stored_wakes(&wake_store(path)).is_empty());
    let saved = saved_policy(path, routes);
    match index {
        0 => assert_eq!(saved, RepeatPolicy::Yes),
        1 => {
            assert!(message.text.contains("--asked for this one only"));
            assert_eq!(saved, before);
        }
        2 => assert!(matches!(saved, RepeatPolicy::NotUntil(_))),
        _ => assert_eq!(saved, RepeatPolicy::Never),
    }
    message
}

async fn offer(
    path: &Path,
    routes: &Arc<RoutingTable>,
    message: InboundMessage,
    requested: &str,
) -> Value {
    let offer = turn(path, routes, "alice", message, requested).await;
    let [post] = offer.posts.as_slice() else {
        panic!("expected one offer: {:?}", offer.posts);
    };
    repeat_offer(post)
}

fn repeat_offer(post: &Value) -> Value {
    let buttons = post["blocks"][1]["elements"].as_array().unwrap();
    assert_eq!(
        buttons
            .iter()
            .map(|b| b["text"]["text"].as_str().unwrap())
            .collect::<Vec<_>>(),
        REPEAT_LABELS
    );
    as_slack_returns(post.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn repeat_buttons_without_a_proposal_id_still_start_the_answer_turn_after_restart() {
    let routes = routes().await;
    for (index, label) in REPEAT_LABELS.into_iter().enumerate().rev() {
        let directory = temporary();
        let path = directory.path();
        let mut shown = offer(path, &routes, inbound(Chat::Group, "Review"), REPEAT).await;
        for button in shown["blocks"][1]["elements"].as_array_mut().unwrap() {
            button["value"] = json!(
                r#"U1:1700000000.000001:0:{"agent":"reviewer","kind":"groupDirectMessage","privateFollow":false,"questionKind":"repeatingWakes","room":true}"#
            );
        }
        let message = press(path, &routes, &shown, index, None).await;
        assert!(message.text.contains(&format!("Selected: {label}")));
        assert_eq!(
            message.message_id,
            MessageId::question_answer(PRESSED.into(), None)
        );
        let resumed = resume(path, &routes, message, REPEAT, index).await;
        assert_repeat_policy(&wake_store(path), index, &resumed.model);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn just_this_once_honors_a_pending_suggestion_after_another_thread_saves_a_refusal() {
    let routes = routes().await;
    let link = "https://github.com/acme/widget/actions/workflows/ci.yml";
    let watch = format!("wake on {link} check --where branch=main");
    let other = "1700000000.000002";
    let in_thread = |id| inbound_at(Chat::Group, other, id, "Review the work");
    for (first, second, changed) in [
        (watch.as_str(), REPEAT, REPEAT.replace("1d", "1h")),
        (REPEAT, watch.as_str(), watch.replace("main", "next")),
    ] {
        let requested = format!("{second} --asked");
        let changed = format!("{changed} --asked");
        let twice = format!("{requested}; {requested}");
        for (refusal, restarted) in [(2, false), (3, true)] {
            for (command, prompts, count) in [(&requested, 0, 1), (&changed, 1, 0), (&twice, 1, 1)]
            {
                let directory = temporary();
                let path = directory.path();
                assert_eq!(saved_policy(path, &routes), RepeatPolicy::Ask);
                let declined = offer(path, &routes, inbound(Chat::Group, "Review"), first).await;
                let pending = turn(path, &routes, "alice", in_thread(other), second).await;
                let [post] = pending.posts.as_slice() else {
                    panic!("expected one suggestion: {:?}", pending.posts);
                };
                let shown = repeat_offer(post);
                assert_eq!(declined["thread_ts"], ROOT);
                assert_eq!(shown["thread_ts"], other);
                press(path, &routes, &declined, refusal, None).await;
                let saved = saved_policy(path, &routes);
                assert!(matches!(
                    (refusal, &saved),
                    (2, RepeatPolicy::NotUntil(_)) | (3, RepeatPolicy::Never)
                ));
                let driver = (!restarted).then_some(pending.driver);
                let answer = press(path, &routes, &shown, 1, driver).await;
                assert!(answer.text.contains("--asked for this one only"));
                assert!(stored_wakes(&wake_store(path)).is_empty());
                let resumed = turn(path, &routes, "alice", answer, command).await;
                assert_eq!(resumed.posts.len(), prompts, "{command}");
                let rows = stored_wakes(&wake_store(path));
                assert_eq!(rows.len(), count, "{command}");
                assert_eq!(saved_policy(path, &routes), saved);
                if let [row] = rows.as_slice() {
                    assert_eq!(row["anchor"]["conversation"]["thread"], other);
                    if second == REPEAT {
                        assert_eq!(row["note"], "Look at the open pull requests.");
                        assert_eq!(row["kind"]["everySeconds"], 86400);
                    } else {
                        assert_eq!(row["note"], "check");
                        assert_eq!(row["kind"]["target"], json!([link]));
                        assert_eq!(row["kind"]["branches"], json!(["main"]));
                    }
                }
                if prompts == 0 {
                    offer(path, &routes, in_thread("1700000000.000300"), &requested).await;
                    assert_eq!(stored_wakes(&wake_store(path)), rows);
                    assert_eq!(saved_policy(path, &routes), saved);
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn just_this_once_sets_the_reminder_after_a_watch_answer_changes_the_refusal() {
    let routes = routes().await;
    for initial in [RepeatChoice::Never, RepeatChoice::NotFor30Days] {
        let row = change_refusal(&routes, initial, FOLLOW, REPEAT, None).await;
        assert_eq!(row["note"], "Look at the open pull requests.");
        assert_eq!(row["kind"]["everySeconds"], 86400);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn just_this_once_sets_or_renews_the_watch_after_a_reminder_answer_changes_the_refusal() {
    let routes = routes().await;
    let link = "https://github.com/acme/widget/actions/workflows/ci.yml";
    let watch = format!("wake on {link} check --where branch=main");
    let previous = format!("wake on {link} review --asked");
    for initial in [RepeatChoice::Never, RepeatChoice::NotFor30Days] {
        for existing in [None, Some(previous.as_str())] {
            let row = change_refusal(&routes, initial, REPEAT, &watch, existing).await;
            assert_eq!(row["note"], "check");
            assert_eq!(row["kind"]["target"], json!([link]));
            assert_eq!(row["kind"]["branches"], json!(["main"]));
        }
    }
}

async fn change_refusal(
    routes: &Arc<RoutingTable>,
    initial: RepeatChoice,
    first: &str,
    second: &str,
    existing: Option<&str>,
) -> Value {
    let directory = temporary();
    let path = directory.path();
    let other = "1700000000.000002";
    let in_thread = |id| inbound_at(Chat::Group, other, id, "Set it here");
    if let Some(command) = existing {
        turn(path, routes, "alice", in_thread(other), command).await;
    }
    let before = stored_wakes(&wake_store(path));
    assert_eq!(before.len(), usize::from(existing.is_some()));
    save_choice(path, routes, initial);
    let first = offer(
        path,
        routes,
        inbound(Chat::Group, "Set it"),
        &format!("{first} --asked"),
    )
    .await;
    let requested = format!("{second} --asked");
    let pending = offer(path, routes, in_thread("1700000000.000003"), &requested).await;
    assert_eq!(first["thread_ts"], ROOT);
    assert_eq!(pending["thread_ts"], other);
    let change = match initial {
        RepeatChoice::Never => 2,
        RepeatChoice::NotFor30Days => 3,
        RepeatChoice::Yes => panic!("expected a refusal"),
    };
    press(path, routes, &first, change, None).await;
    let saved = saved_policy(path, routes);
    assert!(matches!(
        (&saved, initial),
        (RepeatPolicy::NotUntil(_), RepeatChoice::Never)
            | (RepeatPolicy::Never, RepeatChoice::NotFor30Days)
    ));
    let answer = press(path, routes, &pending, 1, None).await;
    assert_eq!(stored_wakes(&wake_store(path)), before);
    resume(path, routes, answer, second, 1).await;
    let [row]: [Value; 1] = stored_wakes(&wake_store(path)).try_into().unwrap();
    assert_eq!(row["anchor"]["conversation"]["thread"], other);
    if let [previous] = before.as_slice() {
        assert_eq!(row["id"], previous["id"]);
    }
    assert_eq!(saved_policy(path, routes), saved);

    offer(path, routes, in_thread("1700000000.000300"), &requested).await;
    assert_eq!(stored_wakes(&wake_store(path)), std::slice::from_ref(&row));
    assert_eq!(saved_policy(path, routes), saved);
    row
}

async fn requested_after_no(chat: Chat, command: &str) {
    let routes = routes().await;
    let requested = format!("{command} --asked");
    for choice in [RepeatChoice::Never, RepeatChoice::NotFor30Days] {
        for index in 0..4 {
            let directory = temporary();
            let path = directory.path();
            let message = confirm_after_no(path, &routes, chat, choice, &requested, index).await;
            let saved = saved_policy(path, &routes);
            let rerun = if index == 1 { &requested } else { command };
            let resumed = turn(path, &routes, "alice", message, rerun).await;
            assert!(resumed.posts.is_empty());
            assert_eq!(
                stored_wakes(&wake_store(path)).len(),
                usize::from(index < 2)
            );
            assert_eq!(saved_policy(path, &routes), saved);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn just_this_once_covers_only_one_matching_command_in_the_answer_turn() {
    let routes = routes().await;
    let repeat = "wake every 1d review --asked";
    let check = "wake every 1d review --asked --script 'echo ready'";
    let follow = format!("{FOLLOW} --asked");
    for (proposal, rerun, count) in [
        (repeat, format!("{repeat}; {repeat}"), 1),
        (repeat, repeat.replace("1d", "1h"), 0),
        (repeat, repeat.replace("review", "stretch"), 0),
        (repeat, format!("{repeat} --from 5m"), 0),
        (&follow, follow.replace("/42", "/43"), 0),
        (&follow, follow.replace("Report", "Summarize"), 0),
        (&follow, format!("{follow} --where conclusion=success"), 0),
        (
            &follow,
            format!("{follow} https://github.com/acme/widget/pull/43"),
            0,
        ),
        (check, format!("{check} --post"), 0),
        (check, check.replace("ready", "changed"), 0),
    ] {
        let directory = temporary();
        let path = directory.path();
        let message =
            confirm_after_no(path, &routes, Chat::Group, RepeatChoice::Never, proposal, 1).await;
        let resumed = turn(path, &routes, "alice", message, &rerun).await;
        assert_eq!(resumed.posts.len(), 1, "{rerun}");
        assert_eq!(stored_wakes(&wake_store(path)).len(), count, "{rerun}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn just_this_once_matches_all_workflow_branches_on_creation_and_renewal() {
    let routes = routes().await;
    let workflow = "wake on https://github.com/acme/widget/actions/workflows/ci.yml check --asked";
    let release = format!("{workflow} --where branch=release/1.2");
    let main = format!("{workflow} --where branch=main");
    let multiple = format!("{release},main");
    let other = format!("{release},next");
    for (proposal, changed, branches) in [
        (release.as_str(), main.as_str(), json!(["release/1.2"])),
        (&release, workflow, json!(["release/1.2"])),
        (&multiple, &other, json!(["release/1.2", "main"])),
        (workflow, &release, Value::Null),
    ] {
        let directory = temporary();
        let path = directory.path();
        let message =
            confirm_after_no(path, &routes, Chat::Group, RepeatChoice::Never, proposal, 1).await;
        let refused = turn(path, &routes, "alice", message, changed).await;
        assert_eq!(refused.posts.len(), 1, "{changed}");
        assert!(stored_wakes(&wake_store(path)).is_empty());
        assert_eq!(saved_policy(path, &routes), RepeatPolicy::Never);

        let directory = temporary();
        let path = directory.path();
        let message = confirm_after_no(
            path,
            &routes,
            Chat::Group,
            RepeatChoice::NotFor30Days,
            proposal,
            1,
        )
        .await;
        let paused = saved_policy(path, &routes);
        let twice = format!("{proposal}; {proposal}");
        let resumed = turn(path, &routes, "alice", message, &twice).await;
        let rows = stored_wakes(&wake_store(path));
        assert_eq!(rows.len(), 1, "{proposal}");
        assert_eq!(rows[0]["kind"]["branches"], branches);
        assert_eq!(resumed.posts.len(), 1, "{twice}");
        assert_eq!(saved_policy(path, &routes), paused);

        let shown = as_slack_returns(resumed.posts[0].clone());
        let mut message = press(path, &routes, &shown, 1, None).await;
        let MessageId::QuestionAnswer(answer) = &mut message.message_id else {
            panic!("expected a renewal answer")
        };
        answer.id = "1700000000.000400".into();
        let refused = turn(path, &routes, "alice", message, changed).await;
        assert_eq!(refused.posts.len(), 1, "{changed}");
        assert_eq!(stored_wakes(&wake_store(path)), rows);
        assert_eq!(saved_policy(path, &routes), paused);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_question_with_the_same_buttons_never_changes_repeat_settings() {
    let routes = routes().await;
    let prefix = "🔎".repeat(50);
    let (_, shown) = asked(
        Chat::Direct,
        Question {
            kind: dekopon_shell::QuestionKind::Ask,
            question: format!("{prefix}\n\nKeep checking?"),
            choices: REPEAT_LABELS.map(str::to_owned).into(),
            snippet: None,
            diff_url: None,
        },
    )
    .await;
    assert_eq!(shown["text"], prefix);
    let directory = temporary();
    let message = press(directory.path(), &routes, &shown, 0, None).await;
    let offer = turn(directory.path(), &routes, "alice", message, REPEAT).await;
    assert_eq!(offer.posts.len(), 1);
    assert!(stored_wakes(&wake_store(directory.path())).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_press_saves_only_the_speakers_choice_and_its_turn_respects_a_later_edit() {
    let routes = routes().await;
    let directory = temporary();
    let path = directory.path();
    let offer = turn(
        path,
        &routes,
        "alice",
        inbound(Chat::Group, "Check the build"),
        FOLLOW,
    )
    .await;
    let alice = "alice".parse::<dekopon_core::PrincipalId>().unwrap();
    let agent = &routes.first_route().agent;
    wake_store(path)
        .durable_for_test()
        .unwrap()
        .patch_settings(
            &alice,
            agent,
            serde_json::from_value(json!({"set":{"progressDetail":"off"}})).unwrap(),
        )
        .unwrap();
    let message = press(
        path,
        &routes,
        &as_slack_returns(offer.posts.into_iter().next().unwrap()),
        0,
        None,
    )
    .await;
    {
        let store = wake_store(path);
        assert!(stored_wakes(&store).is_empty());
        let durable = store.durable_for_test().unwrap();
        let saved = durable.settings(&alice, agent).unwrap();
        assert_eq!(saved.repeating_wakes(SystemTime::now()), RepeatPolicy::Yes);
        assert_eq!(
            saved.progress_detail(),
            Some(crate::progress::ProgressDetail::Off)
        );
        assert_eq!(
            durable
                .settings(&alice, &"writer".parse().unwrap())
                .unwrap()
                .repeating_wakes(SystemTime::now()),
            RepeatPolicy::Ask
        );
        durable
            .patch_settings(
                &alice,
                agent,
                serde_json::from_value(json!({"set":{"repeatingWakes":"never"}})).unwrap(),
            )
            .unwrap();
    }
    let delayed = turn(path, &routes, "alice", message, FOLLOW).await;
    let result = tool_message(&delayed.model, 1);
    assert!(result.contains("chose Never"), "{result}");
    let mut second = inbound(Chat::Group, "Review the work");
    second.subject = group_turn("u2", PRESSED).subject;
    second.message_id = MessageId::Native("1700000000.000300".into());
    let Some(LivenessTarget::Slack {
        initiator_user_id, ..
    }) = &mut second.liveness
    else {
        panic!("Slack turn")
    };
    *initiator_user_id = "U2".into();
    let other = turn(path, &routes, "bob", second, REPEAT).await;
    let button = &other.posts[0]["blocks"][1]["elements"][0];
    assert!(button["value"].as_str().unwrap().starts_with("U2:"));
    assert!(stored_wakes(&wake_store(path)).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_choice_write_leaves_the_buttons_for_a_retry_after_restart() {
    use crate::store::{DurableSettings, DurableStore, StoreError, SyncMode};
    let routes = routes().await;
    let directory = temporary();
    let path = directory.path();
    let initial = turn(
        path,
        &routes,
        "alice",
        inbound(Chat::Direct, "Review"),
        REPEAT,
    )
    .await;
    let posted = as_slack_returns(initial.posts[0].clone());
    let mut transport = gateway(vec![
        press_frame("U1", &posted, 0),
        press_frame("U1", &posted, 0),
    ])
    .await;
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let driver = slack(&http.base).driver();
    let resolution = resolve(&driver, next_press(&mut transport).await, &routes).unwrap();
    let mut acquired = DurableStore::acquire(&DurableSettings {
        path: path.join("wakes/state.sqlite"),
        sync: SyncMode::Normal,
    })
    .unwrap();
    acquired
        .store
        .hold_for_test()
        .execute_batch(
            "CREATE TEMP TRIGGER deny_choice BEFORE INSERT ON personal_settings
             BEGIN SELECT RAISE(ABORT, 'denied'); END;",
        )
        .unwrap();
    assert!(matches!(
        settle(&driver, resolution, Arc::clone(&acquired.store)).await,
        Settled::Refused
    ));
    assert!(http.calls().is_empty());
    assert!(resolve(&driver, next_press(&mut transport).await, &routes).is_some());
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), acquired.fatal.failed())
            .await
            .unwrap(),
        StoreError::Sqlite { code: Some(_), .. }
    ));
    drop(acquired);
    drop(press(path, &routes, &posted, 0, None).await);
    let store = wake_store(path);
    let saved = store
        .durable_for_test()
        .unwrap()
        .settings(&"alice".parse().unwrap(), &routes.first_route().agent)
        .unwrap();
    assert_eq!(saved.repeating_wakes(SystemTime::now()), RepeatPolicy::Yes);
    assert!(stored_wakes(&store).is_empty());
}
