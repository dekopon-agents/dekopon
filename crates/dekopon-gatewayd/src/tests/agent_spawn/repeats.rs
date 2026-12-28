use super::*;
use crate::tests::{
    participants::speaker,
    slack_question_restart::question_posts,
    wakes::{stored_wakes, wake_store},
};

const REFUSAL: &str = "Ask in your reply and use --asked";
const OTHER: &str = "Another person's request";
const EVERY: &str = "wake every 1d review --asked";
const PR: &str = "wake on https://github.com/acme/widget/pull/42 review --asked";
const REQUEST: &str = "Remind me daily to review and follow acme/widget#42.";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Chat {
    Direct,
    Mapped,
    Queued,
}

pub(super) async fn slack_routes(root: &Path, chat: Chat) -> Arc<RoutingTable> {
    let mut doc = document(root);
    let mut model = doc["models"][0].clone();
    model["name"] = json!("second-model");
    doc["models"].as_array_mut().unwrap().push(model);
    doc["transports"] = json!([
        {"name":"dev","kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"},
        {"name":"github","kind":"githubWebhook","bind":"127.0.0.1:9080","secretEnv":"PATH"}
    ]);
    doc["routes"] = json!([
        {"agent":"writer","model":"second-model","transport":"dev","conversation":{"kind":"any"},"memory":{"mode":"persistent"}},
        {"agent":"writer","transport":"github","conversation":{"kind":["channel"],"container":"acme","ids":["acme.widget"]},"githubEvents":["workflow_run"],"memory":{"mode":"oneShot"}}
    ]);
    if chat == Chat::Queued {
        doc["routes"][0]["steering"] = json!("queue");
    }
    doc["sessions"] =
        json!({"memory":{"path":root.join("journal")},"assets":{"path":root.join("assets")}});
    let catalog = LocalCatalog::from_str(
        Path::new("catalog.yaml"),
        &catalog_text(true, Some("reasoning")).replace("name: reviewer", "name: writer"),
    )
    .unwrap();
    Arc::new(RoutingTable::bind(&resolved(root, &doc).await, &catalog).unwrap())
}

pub(super) fn post(chat: Chat, user: usize, id: &str, text: &str) -> InboundMessage {
    let mut post = speaker(user, text);
    post.transport = "dev".into();
    post.message_id = MessageId::Native(id.into());
    if chat != Chat::Mapped {
        post.conversation = direct("d0123abc");
        post.conversation.container = Some("t0123abc".into());
        post.reply = ReplyTarget::Slack {
            channel: post.conversation.id.clone(),
            thread_ts: None,
        };
    }
    post.liveness = Some(LivenessTarget::Slack {
        channel_id: post.conversation.id.to_uppercase(),
        thread_ts: "1700000000.000001".into(),
        message_ts: id.into(),
        initiator_user_id: format!("U{user}XYZ"),
        initiator_team_id: "T0123ABC".into(),
        conversation_id: post.conversation.key(),
    });
    post
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_openers_request_read_in_the_question_turn_allows_requested_repeats() {
    for (chat, command) in [
        (Chat::Queued, EVERY),
        (Chat::Direct, EVERY),
        (Chat::Direct, PR),
        (Chat::Mapped, EVERY),
        (Chat::Mapped, PR),
    ] {
        let directory = temporary();
        let root = directory.path();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let policy = format!(
            r#"{}
            @id("space-message") permit(principal == Dekopon::Principal::"space",
                action in [Dekopon::Action::"{MESSAGE}", Dekopon::Action::"secret.use"], resource);
            @id("repeat") permit(principal, action in [Dekopon::Action::"gateway-actions.repeat",
                Dekopon::Action::"gateway-actions.subscribe"], resource);"#,
            asking_policy()
        );
        let mut room = AskingRoom::open_on(
            root,
            &writer,
            &reviewer,
            post(chat, 9, "1700000000.000001", "Write the notes."),
            slack_routes(root, chat).await,
            &policy,
        )
        .await;
        let store = wake_store(root);
        let runner = Arc::get_mut(&mut room.runner).unwrap();
        runner.durable = store.durable_for_test().cloned();
        runner.wakes = Some(Arc::clone(&store));
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let settled = {
            let (gate, inbound, writer) = (
                room.runner.gate.clone(),
                room.inbound.clone(),
                Arc::clone(&writer),
            );
            move |steps| {
                wait_for("the parent's turn ends", || {
                    writer.asked() >= steps && !gate.has_session(&inbound)
                })
            }
        };
        let join = {
            let gate = room.runner.gate.clone();
            let bound = room.routes.route(&room.inbound).unwrap().clone();
            move |message| gate.admit(&bound, message, Dispositions::new(Vec::new()))
        };
        let early = join.clone();
        writer
            .then(|_| script_call("dekopon agent spawn --model local-qwen 'Write them.' &"))
            .then(|_| answer("Started."))
            .then(move |_| {
                let waiting = match chat {
                    Chat::Direct => None,
                    Chat::Mapped => Some((8, OTHER)),
                    Chat::Queued => Some((9, REQUEST)),
                };
                if let Some((user, text)) = waiting {
                    assert!(matches!(early(post(chat, user, "1700000000.000002", text)), Admit::Queued));
                }
                script_call("true")
            })
            .then(|_| script_call(&format!("{EVERY}; {PR}")))
            .then(move |_| {
                if chat == Chat::Queued {
                    return answer("Waiting.");
                }
                assert!(matches!(
                    join(post(chat, 9, "1700000000.000003", REQUEST)),
                    Admit::Steered
                ));
                script_call("true")
            })
            .then(move |_| {
                if chat == Chat::Queued {
                    script_call(command)
                } else {
                    script_call(&format!(
                        "wake every 1d suggestion; wake every 1d background --asked & wait; {command}"
                    ))
                }
            })
            .then(|_| answer("Set."))
            .then(|_| answer("Posted."));
        let started = settled.clone();
        let finished = settled.clone();
        reviewer
            .then(move |_| {
                started(2);
                script_call("wake every 1d child --asked")
            })
            .then(|_| script_call("dekopon agent message parent 'which release?'"))
            .then(move |_| {
                finished(7);
                answer("Notes.")
            });
        room.converse_with(slack(&http.base).driver(), move || settled(8))
            .await;
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("POST", "/v1/arrivals/message/parent"),
            ])
            .await;
        assert!(reviewer.last(1).contains(REFUSAL), "{}", reviewer.last(1));
        assert!(writer.last(2).contains("which release?"));
        let before = writer.last(3);
        assert!(!before.contains(REQUEST));
        if chat == Chat::Mapped {
            assert!(
                before.contains(OTHER) && before.contains("handle p2"),
                "{before}"
            );
        }
        let refused = writer.last(4);
        assert_eq!(refused.matches(REFUSAL).count(), 2, "{chat:?}: {refused}");
        let read = writer.last(5);
        assert!(read.contains(REQUEST), "{read}");
        assert_eq!(
            read.contains("sent while you were working"),
            chat != Chat::Queued,
            "{read}"
        );
        if chat == Chat::Mapped {
            assert!(read.contains("handle p1"), "{read}");
        }
        let prompt = writer.prompt(6);
        let [_, (call, _), (role, result)] = prompt
            .array_windows::<3>()
            .find(|[(role, text), ..]| role == "user" && text == &read)
            .unwrap_or_else(|| panic!("{chat:?}: missing exchange after {read}"));
        assert_eq!(call, "assistant");
        assert_eq!(role, "tool");
        assert!(result.ends_with("[exit code: 0]"), "{chat:?}: {result}");
        if chat != Chat::Queued {
            let (suggestion, waited) = result
                .split_once("\n[2]\n")
                .unwrap_or_else(|| panic!("{chat:?}: missing background job in {result}"));
            assert_eq!(suggestion.matches(REFUSAL).count(), 1, "{result}");
            assert_eq!(waited.matches(REFUSAL).count(), 1, "{result}");
        }
        assert!(question_posts(&http).is_empty());
        assert_stored(&store, chat, command);
    }
}

fn assert_stored(store: &crate::wake::WakeStore, chat: Chat, command: &str) {
    let rows = stored_wakes(store);
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(
        row["anchor"]["subject"],
        if chat == Chat::Mapped { SPACE } else { SUBJECT }
    );
    assert_eq!(row["note"], "review");
    if command == EVERY {
        assert_eq!(row["kind"]["type"], "repeat");
        assert_eq!(row["kind"]["everySeconds"], 86400);
    } else {
        assert_eq!(row["kind"]["type"], "subscription");
        assert_eq!(
            row["kind"]["target"],
            json!({"repository":"acme/widget","number":42})
        );
    }
}
