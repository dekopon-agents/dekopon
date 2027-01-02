use super::*;
use crate::session::PickUp;
use serde::Deserialize as _;

#[cfg(target_os = "linux")]
#[path = "power_cut.rs"]
mod power_cut;

const GOES_ON: &str = "A restart cut this off. I'll pick it up again in a minute.";
const WHEN_TOLD: &str = "A restart cut this off. Write \"go on\" and I'll pick it up.";
const SEND_AGAIN: &str = "A restart cut this off. Please send it again.";
const STEP: &str = "echo first-step-$((40 + 2))";
const CUT: &str = "echo second-$((40 + 3)); sleep 60; echo third-$((40 + 4))";
const NOTE: &str = "[gateway: this request began at ";
const BEFORE_ANSWER: &str =
    " and cut it here, before you answered. Nothing was run again, and your files are still there.";
const GO_ON: &str = "[gateway: go on with the request above.";

impl World {
    fn native_stop(&self, root: &str) {
        self.deliver(&json!({"type": "agent_session_stopped", "channel": DIRECT,
            "thread_ts": root, "user": ASKER, "ts": ago(0), "text": ""}));
    }

    async fn wait_for_stop_commit(&self) {
        self.until("the silent Stop commits", |world| {
            let (_snapshot, db) = store_copy(&world.directory.path().join("state"));
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM meta WHERE name GLOB 'follow-stop/*')",
                [],
                |row| row.get(0),
            )
            .unwrap()
        })
        .await;
    }

    fn rows(&self) -> BTreeMap<String, String> {
        let dir = self.directory.path().join("state");
        if self.config["sessions"]["durable"].is_null() {
            assert!(!dir.join("state.sqlite").exists());
            return BTreeMap::new();
        }
        running_rows(&dir)
    }

    fn running(&self) -> Vec<String> {
        self.rows().into_keys().collect()
    }

    fn replace(&self, name: &str, lines: &str) {
        put_running(&durable_store(self.directory.path()), name, lines);
    }

    fn age(&self, name: &str, seconds: i64) {
        durable_store(self.directory.path())
            .hold_for_test()
            .execute(
                "UPDATE running SET written_ms=written_ms-?2 WHERE name=?1",
                rusqlite::params![name, seconds * 1000],
            )
            .unwrap();
    }

    async fn turn_closed(&self) {
        self.until("the turn and job files are gone", |world| {
            world.running().is_empty()
        })
        .await;
    }

    fn written(&self) -> String {
        self.rows().into_values().collect()
    }

    fn lines(&self) -> Vec<Value> {
        assert_eq!(self.running().len(), 1);
        self.written()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn say(&self, message: &Value) {
        self.post(message);
        self.deliver(message);
    }

    async fn asleep_in(&self, message: &Value) {
        let before = self.asked().len();
        self.script_the_cut();
        self.say(message);
        self.asleep(before + 2).await;
    }

    fn script_the_cut(&self) {
        dekopon_test_support::supply_worker();
        self.see(|chats| {
            chats.scripted.extend([script_call(STEP), script_call(CUT)]);
        });
    }

    async fn asleep(&self, asked: usize) {
        self.until("the second script runs", |world| {
            world.asked().len() == asked && world.written().contains("sleep 60")
        })
        .await;
        self.observation_window().await;
    }

    async fn cut_in(&self, how: End, message: &Value) {
        let gateway = self.begin(how).await;
        self.asleep_in(message).await;
        gateway.end().await;
        assert_eq!(self.running().len(), 1);
    }

    async fn uploading(&self, request: &Value, delivery: AssistantTurn) {
        self.see(|chats| {
            chats.scripted.extend([
                script_call("gpt-image edit --prompt bars"),
                script_call(SEND_PICTURE),
                delivery,
            ]);
        });
        self.say(request);
        self.until("Slack receives the upload request", |world| {
            world.see(|chats| chats.calls.iter().any(|(method, _)| method == UPLOAD_URL))
        })
        .await;
    }

    fn told(&self) -> Vec<PickUp> {
        self.lines()
            .iter()
            .filter_map(|line| line.get("told"))
            .map(|line| PickUp::deserialize(line).unwrap())
            .collect()
    }

    fn posted(&self) -> Vec<String> {
        self.see(|chats| {
            chats
                .posts
                .iter()
                .map(|post| post["text"].as_str().unwrap().to_owned())
                .collect()
        })
    }

    fn shown(&self) -> String {
        self.see(|chats| shown(chats.asked.last().unwrap()))
    }

    fn scripts_here(&self) -> usize {
        self.logs
            .events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.tool.script")],
            )
            .len()
    }

    fn marks(&self) -> Value {
        durable_store(self.directory.path())
            .read_meta("slack-marks/fixture-slack")
            .unwrap()
            .unwrap()
    }

    fn set_marks(&self, marks: Value) {
        durable_store(self.directory.path())
            .write_meta("slack-marks/fixture-slack", || Some(marks))
            .unwrap();
    }

    fn append(&self, lines: &[Value]) {
        let [name] = &self.running()[..] else {
            panic!("one turn was cut");
        };
        let record = durable_store(self.directory.path()).running(name.clone());
        for line in lines {
            record.append(line);
        }
    }
}

fn files_in(directory: &Path) -> Vec<PathBuf> {
    match fs::read_dir(directory) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(_) => Vec::new(),
    }
}

fn shown(messages: &[Value]) -> String {
    messages
        .iter()
        .flat_map(|message| {
            let content = match message["content"].as_str() {
                Some(text) => text.to_owned(),
                None => message["content"].to_string(),
            };
            let calls = message["tool_calls"].as_array().into_iter().flatten();
            std::iter::once(content).chain(calls.map(|call| {
                call["function"]["arguments"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            }))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn a_confirmed_restart_notice_survives_abandoned_cleanup() {
    enum During {
        Script,
        Answer,
    }
    dekopon_test_support::supply_worker();
    for (during, resumed) in [(During::Script, "answer 3"), (During::Answer, "answer 4")] {
        let mut world = World::granted(Grant::PicturesOnly).await;
        world.config["routes"][SLACK_FOLDER]["indicators"] = json!({
            "reaction": {"working": "on"}
        });
        world.see(|chats| chats.parked.insert(("reactions.remove", "")));
        let request = said(DIRECT, None, ASKER, "file the release notes");
        let first = world.start().await;
        match during {
            During::Script => world.asleep_in(&request).await,
            During::Answer => {
                world.see(|chats| {
                    chats
                        .refused
                        .insert((UPLOAD_URL, ""), Refusal::RateLimited { seconds: 60 });
                });
                world.uploading(&request, answer("here")).await;
            }
        }
        first.stop().await;
        assert_eq!(world.posted(), [GOES_ON]);
        assert_eq!(world.events("gateway.turns.abandoned"), 1);
        assert_eq!(
            world
                .logs
                .events_where(
                    "dekopon_gatewayd::summary",
                    &[("summary.outcome", "cancelled")]
                )
                .len(),
            1
        );
        assert_eq!(world.told(), [PickUp::ByItself]);
        assert!(!world.lines().iter().any(|line| line.get("cut").is_some()));
        assert_eq!(world.scripts_here(), 2);
        world.see(|chats| {
            let calls: Vec<_> = chats
                .calls
                .iter()
                .map(|(method, args)| (method.as_str(), args))
                .filter(|(method, _)| matches!(*method, "chat.postMessage" | "reactions.remove"))
                .collect();
            let target = HashMap::from([
                ("channel".into(), DIRECT.into()),
                ("timestamp".into(), ts(&request).into()),
                ("name".into(), "tangerine".into()),
            ]);
            let post = ("chat.postMessage", &HashMap::new());
            let remove = ("reactions.remove", &target);
            assert!(
                calls == [post, remove] || calls == [post, remove, remove],
                "{calls:?}"
            );
            chats.parked.clear();
        });
        world.observation_window().await;
        world.logs.clear();
        let second = world.start().await;
        world.answers(2).await;
        assert_eq!(world.posted(), [GOES_ON, resumed]);
        assert!(world.see(|chats| {
            chats
                .posts
                .iter()
                .all(|post| post["channel"] == DIRECT && post["thread_ts"] == ts(&request))
        }));
        assert_eq!(world.scripts_here(), 0);
        match during {
            During::Script => in_order(&world.shown(), &["first-step-42", "sleep 60", NOTE, GO_ON]),
            During::Answer => in_order(
                &world.shown(),
                &["here", NOTE, "It may not have arrived.", GO_ON],
            ),
        }
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn a_streamed_restart_notice_survives_a_stalled_formatting_edit() {
    let mut world = World::new().await;
    world.config["models"]["local-qwen"]["stream"] = json!(true);
    world.config["routes"][SLACK_FOLDER]["indicators"] = json!({"stream": true});
    let partial = "The release includes several changes. ".repeat(8);
    world.see(|chats| {
        chats.scripted.push_back(answer(&partial));
        chats.parked.insert(("chat.update", ""));
    });
    let request = said(DIRECT, None, ASKER, "summarize the release");
    let first = world.start().await;
    world.say(&request);
    world
        .until("the answer appears in the thread", |world| {
            world.see(|chats| !chats.replies(DIRECT, ts(&request)).is_empty())
        })
        .await;
    first.stop().await;
    assert_eq!(world.events("gateway.turns.abandoned"), 1);
    world.see(|chats| {
        let messages = chats.replies(DIRECT, ts(&request));
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["text"], format!("{partial}\n\n{GOES_ON}"));
        assert!(
            chats
                .calls
                .iter()
                .any(|(method, _)| method == "chat.update")
        );
        chats.parked.clear();
    });
    let told = world.told();
    world.observation_window().await;
    world.config["models"]["local-qwen"]["stream"] = json!(false);
    let second = world.start().await;
    world.answers(1).await;
    assert_eq!(world.posted(), ["answer 2"]);
    assert_eq!(told, [PickUp::ByItself]);
    in_order(
        &world.shown(),
        &[
            partial.trim_end(),
            NOTE,
            "[gateway: finish the answer above.",
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn an_unconfirmed_restart_notice_is_still_owed() {
    let world = World::new().await;
    world.see(|chats| {
        chats
            .refused
            .insert(("chat.postMessage", ""), Refusal::Once("internal_error"));
    });
    let request = said(DIRECT, None, ASKER, "file the release notes");
    world.cut_in(End::Stop, &request).await;
    assert_eq!(world.events("gateway.reply.failed"), 1);
    assert!(world.told().is_empty());
    assert!(world.posted().is_empty());
    let second = world.start().await;
    world.answers(2).await;
    assert_eq!(world.posted(), [GOES_ON, "answer 3"]);
    second.stop().await;
}

#[tokio::test]
async fn a_refused_continuation_never_announces_pickup() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["indicators"] = json!({"progress":"card"});
    world
        .cut_in(End::Stop, &said(DIRECT, None, ASKER, "Review"))
        .await;
    world.age(&world.running()[0], 60);
    world.config["metering"]["budgets"]["reviewer"]["meters"] =
        json!([{"kind": "rolling", "limit": 10, "period": "1h"}]);
    let second = world.start().await;
    world.wait_for_posts(3).await;
    world.settled().await;
    second.stop().await;
    assert_eq!(world.asked().len(), 2);
    let posts = world.posted();
    assert!(
        posts.last().unwrap().contains("10-token budget"),
        "{posts:?}"
    );
    assert!(!posts.join(" ").contains("Resumed"), "{posts:?}");
    assert_eq!(posts.len(), 3, "{posts:?}");
}

#[tokio::test]
async fn restart_closes_the_old_card_and_pickup_belongs_to_the_running_continuation() {
    for age in [60, 3700] {
        let mut world = World::new().await;
        world.config["routes"][SLACK_FOLDER]["indicators"] = json!({"progress":"card"});
        let cards = || {
            world.see(|chats| {
                chats
                    .messages
                    .iter()
                    .filter_map(|msg| msg["blocks"][0]["title"].as_str().map(str::to_owned))
                    .collect::<Vec<_>>()
            })
        };
        let request = said(DIRECT, None, ASKER, "file the release notes");
        world.cut_in(End::Stop, &request).await;
        let interrupted = cards();
        assert_eq!(interrupted.len(), 1, "{:?}", world.posted());
        assert!(
            interrupted[0].starts_with("Interrupted by restart at step 2"),
            "{interrupted:?}"
        );
        assert!(!world.posted().join(" ").contains("Resumed"));
        world.age(&world.running()[0], age);
        world.see(|chats| chats.parked.insert(("model", "")));
        let second = world.start().await;
        if age == 3700 {
            world.answers(3).await;
            assert_eq!(world.asked().len(), 2);
            assert_eq!(cards(), interrupted);
            second.stop().await;
            continue;
        }
        world
            .until("the continuation asks the model", |w| w.asked().len() == 3)
            .await;
        world.wait_for_posts(3).await;
        let running = cards();
        assert_eq!(running.len(), 2);
        assert_eq!(running[0], interrupted[0]);
        assert!(
            running[1].starts_with("Resumed after restart"),
            "{running:?}"
        );
        world.see(|chats| chats.parked.remove(&("model", "")));
        world.answers(4).await;
        assert_eq!(world.asked().len(), 3);
        second.stop().await;
    }
}

#[tokio::test]
async fn a_cut_turn_goes_on_once_with_its_finished_steps_and_no_command_runs_again() {
    for how in [End::Kill, End::Stop] {
        let world = World::new().await;
        let request = said(DIRECT, None, ASKER, "file the release notes");
        world.cut_in(how, &request).await;
        match how {
            End::Kill => {
                assert!(world.told().is_empty());
                assert!(world.posted().is_empty());
            }
            End::Stop => {
                assert_eq!(world.told(), [PickUp::ByItself]);
                assert_eq!(world.posted(), [GOES_ON]);
                assert_eq!(world.scripts_here(), 2);
            }
        }
        world.append(&[json!({"helper": 7})]);
        world.logs.clear();
        let second = world.start().await;
        world.wait_for_catchup_reports(1).await;
        world.answers(2).await;
        assert_eq!(world.scripts_here(), 0, "a command ran again after {how:?}");
        assert_eq!(world.posted(), [GOES_ON, "answer 3"]);
        assert_eq!(world.asked().len(), 3, "{:#?}", world.asked());
        let shown = world.shown();
        let cut = match how {
            End::Kill => "[gateway: dekopon restarted at ",
            End::Stop => "second-43",
        };
        in_order(
            &shown,
            &[
                "file the release notes",
                "first-step-42",
                "sleep 60",
                cut,
                NOTE,
                BEFORE_ANSWER,
                GO_ON,
                "Check what the cut script did before you repeat any of it. The person has been told you're picking it up.]",
            ],
        );
        assert_eq!(
            shown.matches("s7 has no saved history").count(),
            1,
            "{shown}"
        );
        assert!(!shown.contains("third-44"), "{shown}");
        assert_eq!(shown.matches(NOTE).count(), 1);
        assert_eq!(shown.matches("file the release notes").count(), 1);
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn restart_replays_only_whole_script_arguments() {
    const CAP: usize = 4096;
    const WARNING: &str = "Any of its commands may have taken effect.";
    const SHORTENED: &str = "The script's arguments were shortened";
    const CHECK: &str = "Check what the cut script did before you repeat any of it.";
    for (channel, padding, bytes) in [
        (DIRECT, "x".repeat(5000), 5025),
        (DIRECT, "x".repeat(4071), CAP),
        (DIRECT, "x".repeat(4072), CAP + 1),
        (ROOM, "界".repeat(1500), 4525),
    ] {
        let mut world = World::new().await;
        let memory = &mut world.config["routes"][SLACK_FOLDER]["memory"];
        memory["capture"] = json!({"maxItemBytes": CAP});
        memory["maxBytes"] = json!(65536);
        let completed = if bytes == CAP {
            format!("{STEP} # {}", "x".repeat(5000))
        } else {
            STEP.to_owned()
        };
        let done = json!({"command": completed});
        let interrupted = json!({"command": format!("sleep 60 # {padding}")});
        assert_eq!(interrupted.to_string().len(), bytes);
        let first = world.begin(End::Kill).await;
        world.see(|chats| {
            chats.scripted.extend([
                tool_call("done", "bash", done.clone()),
                tool_call("sleep", "bash", interrupted.clone()),
            ]);
        });
        world.say(&said(channel, None, ASKER, "<@U0BOTBOT> file the notes"));
        world.asleep(2).await;
        first.end().await;
        world.append(&[
            json!({"helper": 7}),
            json!({"took": [{"steer": "notice", "shown": "pending update"}]}),
        ]);
        let second = world.start().await;
        world.answers(2).await;
        assert_eq!(world.scripts_here(), 0);
        assert_eq!(world.posted(), [GOES_ON, "answer 3"]);
        world.see(|chats| {
            assert_eq!(chats.asked.len(), 3);
            let messages = chats.asked.last().unwrap();
            let calls: Vec<_> = messages
                .iter()
                .filter_map(|m| m["tool_calls"].as_array())
                .flatten()
                .collect();
            let results: Vec<_> = messages.iter().filter(|m| m["role"] == "tool").collect();
            let mut expected = vec![("done", done)];
            if bytes == CAP {
                expected.push(("sleep", interrupted));
            }
            assert_eq!(calls.len(), expected.len(), "{calls:?}");
            assert_eq!(results.len(), expected.len());
            for ((call, result), (id, arguments)) in calls.iter().zip(&results).zip(expected) {
                assert_eq!(call["id"], id);
                assert_eq!(call["function"]["name"], "bash");
                assert_eq!(
                    serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap())
                        .unwrap(),
                    arguments
                );
                assert_eq!(result["tool_call_id"], id);
            }
            assert!(
                results[0]["content"]
                    .as_str()
                    .unwrap()
                    .contains("first-step-42")
            );
            let warning = messages
                .iter()
                .find(|m| m["content"].as_str().is_some_and(|s| s.contains(WARNING)))
                .unwrap();
            assert_eq!(warning["role"], if bytes == CAP { "tool" } else { "user" });
            let text = shown(messages);
            for line in [
                "pending update",
                "and cut this script.",
                WARNING,
                "s7 has no saved history",
                NOTE,
                GO_ON,
                CHECK,
            ] {
                assert_eq!(text.matches(line).count(), 1, "{line}: {text}");
            }
            assert_eq!(text.matches(SHORTENED).count(), usize::from(bytes > CAP));
        });
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn a_turn_that_went_on_and_is_cut_again_waits_for_the_person() {
    for how in [End::Kill, End::Stop] {
        let world = World::new().await;
        let request = said(DIRECT, None, ASKER, "file the release notes");
        world.cut_in(End::Kill, &request).await;
        world.see(|chats| {
            chats
                .scripted
                .push_back(script_call("echo again; sleep 50"))
        });
        let second = world.begin(how).await;
        world
            .until("the turn that goes on is at work", |world| {
                world.asked().len() == 3 && world.written().contains("sleep 50")
            })
            .await;
        world.observation_window().await;
        second.end().await;
        match how {
            End::Kill => {
                assert!(world.told().is_empty());
                assert_eq!(world.posted(), [GOES_ON]);
            }
            End::Stop => {
                assert_eq!(world.told(), [PickUp::WhenTold]);
                assert_eq!(world.posted(), [GOES_ON, WHEN_TOLD]);
            }
        }
        let third = world.start().await;
        world.answers(2).await;
        assert_eq!(world.posted(), [GOES_ON, WHEN_TOLD]);
        assert_eq!(world.asked().len(), 3);
        assert!(world.running().is_empty());
        world.say(&said(DIRECT, Some(ts(&request)), ASKER, "go on"));
        world.answers(3).await;
        let shown = world.shown();
        in_order(
            &shown,
            &[
                "file the release notes",
                "sleep 60",
                NOTE,
                GO_ON,
                "sleep 50",
                NOTE,
                "go on",
            ],
        );
        assert_eq!(shown.matches(NOTE).count(), 2);
        third.stop().await;
    }
}

#[tokio::test]
async fn a_kill_on_either_side_of_the_mark_gets_one_answer() {
    for channel in [DIRECT, ROOM] {
        for mark_moved in [false, true] {
            let world = World::new().await;
            let first = world.start().await;
            let root = match channel {
                DIRECT => world.seed_direct().await,
                _ => world.followed(channel).await,
            };
            first.stop().await;
            let before = world.marks();
            let request = said(channel, Some(&root), ASKER, "<@U0BOTBOT> file the notes");
            world.cut_in(End::Kill, &request).await;
            assert!(world.marks().to_string().contains(ts(&request)));
            if !mark_moved {
                world.set_marks(before);
            }
            let second = world.start().await;
            world.wait_for_catchup_reports(2).await;
            world.answers(3).await;
            assert_eq!(world.posted()[1..], [GOES_ON, "answer 4"], "{channel}");
            assert_eq!(world.shown().matches("file the notes").count(), 1);
            second.stop().await;
            assert!(world.marks().to_string().contains(ts(&request)));
        }
    }
}

#[tokio::test]
async fn a_turn_cut_too_long_ago_waits_for_the_person() {
    for how in [End::Kill, End::Stop] {
        let world = World::new().await;
        let request = said(DIRECT, None, ASKER, "file the release notes");
        world.cut_in(how, &request).await;
        world.age(&world.running()[0], 3700);
        let second = world.start().await;
        let expected = match how {
            End::Kill => vec![WHEN_TOLD],
            End::Stop => vec![GOES_ON, WHEN_TOLD],
        };
        world.answers(expected.len()).await;
        assert_eq!(world.posted(), expected);
        assert_eq!(world.asked().len(), 2);
        world.say(&said(DIRECT, Some(ts(&request)), ASKER, "go on"));
        world.answers(expected.len() + 1).await;
        in_order(&world.shown(), &["file the release notes", NOTE, "go on"]);
        second.stop().await;
    }
}

#[tokio::test]
async fn another_agent_in_the_chat_neither_goes_on_nor_sees_the_cut_turn() {
    let mut world = World::new().await;
    let request = said(DIRECT, None, ASKER, "file the release notes");
    world.cut_in(End::Kill, &request).await;
    let catalog = world.directory.path().join("dekopon.yaml");
    let reviewer = fs::read_to_string(&catalog).unwrap();
    let writer = reviewer.replace("name: reviewer", "name: writer");
    fs::write(&catalog, format!("{reviewer}---\n{writer}")).unwrap();
    world.config["routes"][SLACK_FOLDER]["agent"] = json!("writer");
    let second = world.start().await;
    world.answers(1).await;
    assert_eq!(world.posted(), [WHEN_TOLD]);
    assert_eq!(world.asked().len(), 2);
    world.say(&said(DIRECT, Some(ts(&request)), ASKER, "go on"));
    world.answers(2).await;
    let shown = world.shown();
    assert!(!shown.contains("file the release notes"), "{shown}");
    second.stop().await;
}

#[tokio::test]
async fn a_turn_cut_while_the_model_thinks_is_not_told_of_a_script() {
    let world = World::new().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    let first = world.begin(End::Kill).await;
    world.say(&said(DIRECT, None, ASKER, "file the release notes"));
    world
        .until("the model is asked", |world| {
            world.asked().len() == 1 && !world.running().is_empty()
        })
        .await;
    first.end().await;
    world.see(|chats| chats.parked.clear());
    let second = world.start().await;
    world.answers(2).await;
    let shown = world.shown();
    in_order(
        &shown,
        &[
            "file the release notes",
            NOTE,
            "[gateway: go on with the request above. The person has been told you're picking it up.]",
        ],
    );
    assert!(!shown.contains("script"), "{shown}");
    second.stop().await;
}

#[tokio::test]
async fn an_answer_the_journal_had_not_yet_is_in_the_history_and_nothing_is_posted() {
    let world = World::new().await;
    let request = said(DIRECT, None, ASKER, "file the release notes");
    world.cut_in(End::Kill, &request).await;
    world.append(&[
        json!({"item": {"assistant": {"text": "Filed as 12.", "original_bytes": 12}}}),
        json!({"answer": "Filed as 12."}),
        json!({"over": {"delivered": true, "said": "Filed as 12."}}),
    ]);
    let second = world.start().await;
    world.settled().await;
    assert!(world.posted().is_empty());
    assert_eq!(world.asked().len(), 2);
    assert!(world.running().is_empty());
    world.say(&said(
        DIRECT,
        Some(ts(&request)),
        ASKER,
        "which number was it",
    ));
    world.answers(1).await;
    let shown = world.shown();
    in_order(
        &shown,
        &[
            "file the release notes",
            "Filed as 12.",
            "which number was it",
        ],
    );
    assert!(!shown.contains(NOTE), "{shown}");
    second.stop().await;
}

#[tokio::test]
async fn an_answer_that_may_have_arrived_is_kept_with_that_said() {
    let world = World::new().await;
    world.see(|chats| chats.parked.insert(("chat.postMessage", "")));
    let first = world.begin(End::Kill).await;
    world.say(&said(DIRECT, None, ASKER, "file the release notes"));
    world
        .until("the answer is on its way", |world| {
            world.see(|chats| {
                chats
                    .calls
                    .iter()
                    .any(|(method, _)| method == "chat.postMessage")
            })
        })
        .await;
    first.end().await;
    world.see(|chats| chats.parked.clear());
    let second = world.start().await;
    world
        .until("the turn goes on", |world| {
            world.posted().contains(&"answer 2".to_owned())
        })
        .await;
    assert!(world.posted().contains(&GOES_ON.to_owned()));
    in_order(
        &world.shown(),
        &[
            "file the release notes",
            "answer 1",
            " and cut it here while your answer above was being posted. It may not have arrived.",
            GO_ON,
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn a_cut_followed_line_goes_on_in_its_shared_history_and_no_line_is_posted() {
    for channel in [ROOM, CHANNEL, PRIVATE] {
        for how in [End::Stop, End::Kill] {
            let world = World::new().await;
            let gateway = world.start().await;
            let root = world.followed(channel).await;
            gateway.stop().await;
            world.script_the_cut();
            world.post(&said(channel, Some(&root), COLLEAGUE, "is the build green"));
            let first = world.begin(how).await;
            world.asleep(3).await;
            first.end().await;
            assert_eq!(world.posted().len(), 1, "{channel} {how:?}");
            let second = world.start().await;
            world.answers(2).await;
            assert_eq!(world.posted()[1], "answer 4");
            in_order(
                &world.shown(),
                &[
                    "is the build green",
                    "first-step-42",
                    NOTE,
                    "[gateway: go on with the request above. Check what the cut script did before you repeat any of it.]",
                ],
            );
            assert!(!world.shown().contains("The person has been told"));
            world
                .next_speaker_reads(channel, &root, "is the build green")
                .await;
            second.stop().await;
        }
    }
}

const MARKER: &str = "[gateway: Slack supplied a link preview]";
const TITLE: &str = "PRIVATE-TITLE";

fn add_preview(post: &mut Value) {
    post["attachments"] = json!([{"is_msg_unfurl": true, "is_share": true,
        "author_id": "UORIGINAL", "channel_id": "CORIGINAL", "ts": "1700000000.000100",
        "text": TITLE}]);
}

#[tokio::test]
async fn only_a_late_preview_taken_by_the_model_marks_its_post_after_a_cut() {
    enum Finish {
        Staged,
        Sent,
        Answered,
    }

    for finish in [Finish::Staged, Finish::Sent, Finish::Answered] {
        let (cut, sent) = match finish {
            Finish::Staged => (true, false),
            Finish::Sent => (true, true),
            Finish::Answered => (false, true),
        };
        let mut world = World::new().await;
        world.config["routes"][SLACK_FOLDER]["steering"] = json!("boundary");
        let first = world.begin(End::Kill).await;
        let root = world.followed(ROOM).await;
        world.see(|chats| {
            chats.scripted.push_back(script_call(STEP));
            chats.parked.insert(("model", ""));
        });
        let request = |text| said(ROOM, Some(&root), COLLEAGUE, text);
        world.say(&request("<@U0BOTBOT> check the build"));
        world
            .until("the model sees the result", |w| w.asked().len() == 3)
            .await;
        let mut post = request("<@U0BOTBOT> review the link");
        world.say(&post);
        world.acknowledged(&post).await;
        add_preview(&mut post);
        let late = json!({"type": "message", "subtype": "message_changed", "channel": ROOM,
            "ts": ago(0), "message": post});
        world.deliver(&late);
        world.acknowledged(&late).await;
        world.observation_window().await;
        assert!(!world.shown().contains(TITLE));
        world.see(|chats| {
            chats.parked.clear();
            if cut {
                chats.scripted.push_back(script_call(CUT));
            }
        });
        if cut {
            world.asleep(4).await;
        } else {
            world.answers(2).await;
            world.turn_closed().await;
        }
        in_order(
            &world.shown(),
            &[
                "first-step-42",
                "review the link",
                "link preview to Slack post",
                TITLE,
            ],
        );
        first.end().await;
        if !sent {
            let written = world.written();
            let staged = written
                .lines()
                .find(|line| {
                    let row: Value = serde_json::from_str(line).unwrap();
                    row["item"]["steer"]["text"]
                        .as_str()
                        .is_some_and(|text| text.contains(TITLE))
                })
                .unwrap();
            let (before, _) = written.split_once(staged).unwrap();
            world.replace(&world.running()[0], &format!("{before}{staged}\n"));
        }
        let check = |replay: String| {
            in_order(
                &replay,
                &["check the build", "first-step-42", "review the link"],
            );
            assert_eq!(
                replay.matches(MARKER).count(),
                usize::from(sent),
                "{replay}"
            );
            if sent {
                in_order(&replay, &["first-step-42", MARKER, "review the link"]);
            }
            assert!(
                !replay.contains(TITLE) && !replay.contains("quoted Slack forward"),
                "{replay}"
            );
        };
        let second = world.start().await;
        if cut {
            world.answers(3).await;
            in_order(&world.shown(), &["first-step-42", NOTE, GO_ON]);
            check(world.shown());
        }
        let posts = world.posted().len();
        world.say(&said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> and now"));
        world.answers(posts + 1).await;
        check(world.shown());
        second.stop().await;
    }
}

impl World {
    async fn next_speaker_reads(&self, channel: &str, root: &str, request: &str) {
        let posts = self.posted();
        self.say(&said(channel, Some(root), ASKER, "<@U0BOTBOT> and now"));
        self.answers(posts.len() + 1).await;
        let shown = self.shown();
        in_order(
            &shown,
            &[
                request,
                "first-step-42",
                NOTE,
                posts.last().unwrap(),
                "and now",
            ],
        );
        assert_eq!(shown.matches(request).count(), 1, "{shown}");
        assert_eq!(shown.matches(NOTE).count(), 1, "{shown}");
    }
}

#[tokio::test]
async fn a_cut_request_in_a_shared_chat_goes_on_in_the_same_history() {
    for channel in [ROOM, PRIVATE] {
        for how in [End::Kill, End::Stop] {
            let world = World::new().await;
            let first = world.begin(how).await;
            let root = world.followed(channel).await;
            let request = said(
                channel,
                Some(&root),
                COLLEAGUE,
                "<@U0BOTBOT> file the notes",
            );
            world.asleep_in(&request).await;
            first.end().await;
            world.append(&[json!({"helper": 7})]);
            let second = world.start().await;
            world.answers(3).await;
            assert_eq!(world.posted()[1..], [GOES_ON, "answer 4"]);
            let shown = world.shown();
            assert_eq!(
                shown.matches("s7 has no saved history").count(),
                1,
                "{shown}"
            );
            world
                .next_speaker_reads(channel, &root, "file the notes")
                .await;
            second.stop().await;
        }
    }
}

#[tokio::test]
async fn a_line_written_while_dekopon_was_down_joins_the_turn_that_goes_on() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["steering"] = json!("boundary");
    let request = said(DIRECT, None, ASKER, "file the release notes");
    world.cut_in(End::Kill, &request).await;
    world.post(&said(DIRECT, Some(ts(&request)), ASKER, "and tag it 1.2"));
    world.see(|chats| chats.parked.insert(("model", "")));
    let second = world.start().await;
    world.dispatched_while_parked(1).await;
    world
        .until("the turn that goes on is at work", |world| {
            world.asked().len() == 3
        })
        .await;
    world.see(|chats| chats.parked.clear());
    world.answers(2).await;
    let shown = world.shown();
    in_order(&shown, &["file the release notes", GO_ON, "and tag it 1.2"]);
    second.stop().await;
}

#[tokio::test]
async fn a_follow_the_cut_turn_asked_for_holds() {
    for (channel, how) in [
        (CHANNEL, End::Kill),
        (CHANNEL, End::Stop),
        (PRIVATE, End::Kill),
    ] {
        let world = World::new().await;
        dekopon_test_support::supply_worker();
        let first = world.begin(how).await;
        world.see(|chats| {
            chats
                .scripted
                .extend([script_call("follow stay"), script_call(CUT)]);
        });
        let mut request = said(channel, None, ASKER, "<@U0BOTBOT> watch this release");
        if channel == PRIVATE {
            add_preview(&mut request);
        }
        world.say(&request);
        world
            .until("the second script runs", |world| {
                world.asked().len() == 2 && world.written().contains("sleep 60")
            })
            .await;
        world.observation_window().await;
        first.end().await;
        if channel == PRIVATE {
            assert!(world.shown().contains(TITLE));
            let previews: Vec<_> = world
                .written()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .filter(|row| row.get("previewsSent").is_some())
                .collect();
            assert_eq!(previews, [json!({"previewsSent": [ts(&request)]})]);
        }
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        world.post(&said(
            channel,
            Some(ts(&request)),
            COLLEAGUE,
            "it is out now",
        ));
        let third = world.start().await;
        world.answers(3).await;
        in_order(
            &world.shown(),
            &["watch this release", NOTE, "answer 3", "it is out now"],
        );
        if channel == PRIVATE {
            let shown = world.shown();
            assert_eq!(shown.matches(MARKER).count(), 1, "{shown}");
            assert!(!shown.contains(TITLE), "{shown}");
        }
        third.stop().await;
    }
}

#[tokio::test]
async fn a_turn_that_ends_leaves_no_file() {
    let world = World::new().await;
    let gateway = world.start().await;
    let mut posts = 0;
    for user in [ASKER, STRANGER] {
        world.say(&said(CHANNEL, None, user, "<@U0BOTBOT> what is new"));
        posts += 1;
        world.answers(posts).await;
        world.turn_closed().await;
    }
    let journal = world.directory.path().join("journal");
    let sealed = |mode| {
        for path in files_in(&journal).iter().chain([&journal]) {
            if path.is_dir() {
                fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
            }
        }
    };
    sealed(0o500);
    world.say(&said(CHANNEL, None, ASKER, "<@U0BOTBOT> what else"));
    posts += 1;
    world.answers(posts).await;
    world.turn_closed().await;
    sealed(0o700);
    gateway.stop().await;
}

#[tokio::test]
async fn a_request_nothing_kept_is_asked_for_again() {
    for (memory, durable) in [(true, false), (false, true)] {
        let mut world = World::new().await;
        if !memory {
            world.config["routes"][SLACK_FOLDER]["memory"] = json!({"mode": "oneShot"});
        }
        if !durable {
            world.config["sessions"]
                .as_object_mut()
                .unwrap()
                .remove("durable");
        }
        world.see(|chats| chats.parked.insert(("model", "")));
        let first = world.start().await;
        world.say(&said(DIRECT, None, ASKER, "file the release notes"));
        world
            .until("the model is asked", |world| world.asked().len() == 1)
            .await;
        world.observation_window().await;
        assert!(!world.written().contains("file the release notes"));
        first.stop().await;
        world.see(|chats| chats.parked.clear());
        assert_eq!(world.posted(), [SEND_AGAIN]);
        let second = world.start().await;
        world.settled().await;
        assert_eq!(world.posted(), [SEND_AGAIN]);
        assert_eq!(world.asked().len(), 1);
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn a_picture_the_cut_turn_made_is_still_there_to_send() {
    let mut world = World::granted(Grant::PicturesWithPost).await;
    let first = world.begin(End::Kill).await;
    dekopon_test_support::supply_worker();
    let (draw, send) = (
        script_call("gpt-image edit --prompt bars"),
        script_call("gpt-image send chat-asset:1"),
    );
    world.see(|chats| chats.scripted.extend([draw, script_call(CUT), send]));
    world.say(&said(DIRECT, None, ASKER, "draw the bars"));
    world.asleep(2).await;
    first.end().await;
    drop(world.broker.recorded());
    let second = world.start().await;
    world.answers(2).await;
    let mut sent = Vec::new();
    for request in world.broker.recorded() {
        if let BrokerRequest::Run { assets, .. } = request.request {
            sent.extend(assets.iter().map(|asset| (asset.id, asset.bytes)));
        }
    }
    assert_eq!(sent, [(1, Some(12))]);
    second.stop().await;
}

#[tokio::test]
async fn a_removed_upload_from_an_earlier_turn_stays_removed_after_a_cut() {
    cut_after_removal(1, 2, false, End::Kill).await;
}

#[tokio::test]
async fn a_removed_upload_from_the_cut_turn_keeps_its_number_retired() {
    cut_after_removal(2, 1, false, End::Kill).await;
}

#[tokio::test]
async fn forgetting_the_old_record_does_not_restore_a_removed_upload_from_the_cut_turn() {
    for how in [End::Kill, End::Stop] {
        cut_after_removal(1, 2, true, how).await;
    }
}

impl World {
    fn draft(&self, thread: Option<&str>, contents: &str) -> Value {
        let mut message = said(DIRECT, thread, ASKER, "check the draft");
        let base = self.config["transports"][0]["endpoint"].as_str().unwrap();
        message["files"] = json!([{
            "id": format!("F{contents}"), "name": "draft.csv", "mimetype": "text/csv",
            "size": contents.len() + 1, "url_private_download": format!("{base}/files/{contents}")
        }]);
        message
    }

    fn journal(&self) -> crate::memory::journal::Journal {
        crate::memory::journal::Journal::open(
            &self.directory.path().join("journal"),
            Duration::from_secs(3600),
        )
        .unwrap()
    }

    fn asset_index(&self) -> Value {
        serde_json::from_reader(
            fs::File::open(self.directory.path().join("assets/index.json")).unwrap(),
        )
        .unwrap()
    }

    fn assert_index_removal(&self, stem: &str, id: u64) {
        let index = self.asset_index();
        assert!(
            index["removed"]
                .as_array()
                .unwrap()
                .iter()
                .any(|file| file["stem"] == stem && file["id"] == id)
        );
    }

    fn downloads(&self) -> Vec<String> {
        self.see(|chats| {
            chats
                .calls
                .iter()
                .filter_map(|(path, _)| path.strip_prefix("/files/").map(str::to_owned))
                .collect()
        })
    }

    fn assert_commands(&mut self, expected: &[&str]) {
        let commands: Vec<_> = self
            .broker
            .recorded()
            .into_iter()
            .filter_map(|request| {
                if let BrokerRequest::Run { argv, .. } = request.request {
                    Some(argv.into_iter().next().unwrap())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            commands,
            expected
                .iter()
                .map(|word| dekopon_broker_protocol::Arg::Text((*word).into()))
                .collect::<Vec<_>>()
        );
    }

    fn last_tool(&self) -> String {
        self.see(|chats| {
            let tool = chats.asked.last().unwrap().last().unwrap();
            assert_eq!(tool["role"], "tool");
            tool["content"].as_str().unwrap().to_owned()
        })
    }
}

fn after_removal(forget: bool) -> AssistantTurn {
    if forget {
        let script = format!(
            "record find draft moonquartz copperfinch; record forget --topic draft 1; {CUT}"
        );
        tool_call("remove-draft", "bash", json!({"command": script}))
    } else {
        script_call(CUT)
    }
}

async fn cut_after_removal(removed: u64, kept: u64, forget: bool, how: End) {
    dekopon_test_support::supply_worker();
    let mut world = World::granted(Grant::Assets).await;
    world.config["routes"][SLACK_FOLDER]["memory"]["forgetting"] = json!("on");
    let first = world.begin(how).await;
    let mut root = world.draft(None, "row1");
    if forget {
        root["text"] = json!("check the moonquartz copperfinch draft");
    }
    world.say(&root);
    world.answers(1).await;
    let thread = Some(ts(&root));
    world.see(|chats| {
        chats.scripted.extend([
            script_call(&format!("asset rm chat-asset:{removed}; asset ls")),
            after_removal(forget),
        ])
    });
    world.say(&world.draft(thread, "row2"));
    world.asleep(3).await;
    if forget {
        world
            .until("forget recorded", |world| {
                world.written().contains("\"forgot\"")
            })
            .await;
    }
    let live = world.last_tool();
    let survivor = format!("chat-asset:{kept} — draft.csv");
    let gone = format!("chat-asset:{removed} — draft.csv");
    assert_eq!(
        serde_json::from_str::<Value>(live.lines().next().unwrap()).unwrap(),
        json!({"removed": format!("chat-asset:{removed}")})
    );
    assert!(live.contains(&survivor) && !live.contains(&gone), "{live}");
    assert_eq!(world.downloads(), [format!("row{removed}")]);
    first.end().await;
    check_removal_restarts(world, thread, removed, kept, forget).await;
}

impl World {
    fn import_and_remove(&self, thread: Option<&str>) -> String {
        let mut reply = self.draft(thread, "row2");
        reply["files"][0]["id"] = json!("F0002");
        self.post(&reply);
        format!(
            "chat slack import {} F0002; asset cat chat-asset:2; asset rm chat-asset:2; asset ls",
            ts(&reply)
        )
    }
}

fn assert_import_and_removal(live: &str) {
    assert!(live.contains("row2"), "{live}");
    let mut output = live.lines();
    assert_eq!(
        serde_json::from_str::<Value>(output.next().unwrap()).unwrap(),
        json!({"asset": "chat-asset:2"})
    );
    assert_eq!(output.next(), Some("row2"));
    assert_eq!(
        serde_json::from_str::<Value>(output.next().unwrap()).unwrap(),
        json!({"removed": "chat-asset:2"})
    );
    assert!(
        live.contains("chat-asset:1 — draft.csv") && !live.contains("chat-asset:2 — draft.csv"),
        "{live}"
    );
}

#[tokio::test]
async fn an_upload_imported_and_removed_in_one_script_keeps_its_number_retired() {
    dekopon_test_support::supply_worker();
    let mut world = World::granted(Grant::Assets).await;
    let first = world.begin(End::Kill).await;
    let root = world.draft(None, "row1");
    world.say(&root);
    world.answers(1).await;
    let thread = Some(ts(&root));
    let script = world.import_and_remove(thread);
    world.see(|chats| {
        chats
            .scripted
            .extend([script_call(&script), script_call(CUT)]);
    });
    world.say(&said(DIRECT, thread, ASKER, "remove the obsolete draft"));
    world.asleep(3).await;
    let live = world.last_tool();
    assert_import_and_removal(&live);
    assert_eq!(world.downloads(), ["row2"]);
    first.end().await;
    world.assert_commands(&["slack", "cat", "rm", "ls"]);
    let lines = world.lines();
    assert!(
        lines
            .iter()
            .any(|line| line["item"]["exchange"]["result"]["text"]["text"] == live)
    );
    assert_eq!(
        lines
            .iter()
            .filter_map(|line| line.get("file"))
            .map(|file| file["id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1]
    );
    let stem = lines[0]["turn"]["history"]["stem"].as_str().unwrap();
    world.assert_index_removal(stem, 2);
    check_removal_restarts(world, thread, 2, 1, false).await;
}

async fn check_removal_restarts(
    mut world: World,
    thread: Option<&str>,
    removed: u64,
    kept: u64,
    forget: bool,
) {
    drop(world.broker.recorded());
    let survivor = format!("chat-asset:{kept} — draft.csv");
    let gone = format!("chat-asset:{removed} — draft.csv");
    let lines = world.lines();
    let stem = lines[0]["turn"]["history"]["stem"].as_str().unwrap();
    for restart in 1..=2 {
        world.see(|chats| {
            chats.scripted.push_back(script_call(&format!(
                "asset ls; asset cat chat-asset:{removed}; asset cat chat-asset:{kept}"
            )))
        });
        let gateway = world.start().await;
        if restart == 2 {
            world.say(&world.draft(thread, "row3"));
        }
        world.answers(2 + restart).await;
        let result = world.last_tool();
        assert!(
            result.contains(&survivor) && !result.contains(&gone),
            "{result}"
        );
        assert!(
            result.contains(&format!(
                "chat-asset:{removed}: the conversation has no attachment"
            )),
            "{result}"
        );
        let contents = format!("row{kept}");
        assert!(result.lines().any(|line| line == contents), "{result}");
        if restart == 2 {
            assert!(result.contains("chat-asset:3 — draft.csv"), "{result}");
        }
        assert_eq!(
            world.downloads(),
            [format!("row{removed}"), format!("row{kept}")]
        );
        world.assert_commands(&["ls", "cat"]);
        gateway.stop().await;
        if forget {
            let journal = world.directory.path().join("journal");
            let stored = fs::read_to_string(journal.join(format!("{stem}.jsonl"))).unwrap();
            let request =
                world.see(|chats| serde_json::to_string(chats.asked.last().unwrap()).unwrap());
            for text in [stored, request] {
                for term in ["moonquartz", "copperfinch"] {
                    assert!(!text.contains(term), "recovered {term}");
                }
                assert!(text.contains("taken effect."));
                assert!(text.contains("remove-draft"));
            }
        }
        let history = world
            .journal()
            .record_snapshot(stem, true)
            .unwrap()
            .unwrap();
        let recovered = &history.records[usize::from(!forget)].header;
        assert_eq!(
            recovered
                .assets
                .iter()
                .map(|file| file.id)
                .collect::<Vec<_>>(),
            [kept]
        );
        assert_eq!(recovered.next_asset_id, 3);
    }
}

#[tokio::test]
async fn a_refused_upload_removal_leaves_the_file_readable_after_a_cut() {
    dekopon_test_support::supply_worker();
    let world = World::granted(Grant::Assets).await;
    let first = world.begin(End::Kill).await;
    let pending = world.directory.path().join("assets/index.pending");
    world.see(|chats| {
        chats.block_unbind = Some(pending.clone());
        chats.scripted.extend([
            script_call("asset rm chat-asset:1; asset ls"),
            script_call(CUT),
            script_call("asset cat chat-asset:1"),
        ]);
    });
    world.say(&world.draft(None, "kept"));
    world.asleep(2).await;
    let live = world.last_tool();
    assert!(
        live.contains("asset removal refused") && live.contains("InvalidData"),
        "{live}"
    );
    assert!(live.contains("chat-asset:1 — draft.csv"), "{live}");
    first.end().await;
    fs::remove_dir(pending).unwrap();
    let second = world.start().await;
    world.answers(2).await;
    assert_eq!(world.last_tool(), "kept\n[exit code: 0]");
    assert_eq!(world.downloads(), ["kept"]);
    second.stop().await;
}

#[tokio::test]
async fn a_record_the_cut_turn_forgot_does_not_come_back_from_its_file() {
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["memory"]["forgetting"] = json!("on");
    let first = world.begin(End::Kill).await;
    forget_during_script(&world).await;
    first.end().await;
    check_forgotten(&world).await;
}

const DECISION: &str = "the friday deploy is approved";

async fn forget_during_script(world: &World) {
    let decided = said(DIRECT, None, ASKER, DECISION);
    world.say(&decided);
    world.answers(1).await;
    dekopon_test_support::supply_worker();
    world.see(|chats| {
        chats.scripted.extend([
            script_call("record find deploy; echo filed"),
            script_call("record read 1 native"),
            script_call(&format!(
                "record forget --topic 'that decision' 1; {CUT}; record find unstarted"
            )),
        ]);
    });
    world.say(&said(
        DIRECT,
        Some(ts(&decided)),
        ASKER,
        "forget that decision",
    ));
    world.asleep(4).await;
    assert!(world.written().contains(DECISION));
    world
        .until("forget recorded", |w| w.written().contains("\"forgot\""))
        .await;
}

async fn check_forgotten(world: &World) {
    let second = world.start().await;
    world.answers(3).await;
    let shown = world.shown();
    let warning = "Other commands may already have taken effect. Check before repeating them.";
    in_order(&shown, &["forget that decision", warning, CUT, NOTE, GO_ON]);
    assert!(shown.contains("record find unstarted"));
    assert!(!shown.contains("filed"), "{shown}");
    assert!(!shown.contains(DECISION), "{shown}");
    second.stop().await;
}

#[tokio::test]
async fn a_part_of_the_answer_on_the_screen_is_finished_below_it() {
    let world = World::new().await;
    let request = said(DIRECT, None, ASKER, "file the release notes");
    world.cut_in(End::Kill, &request).await;
    world.append(&[json!({"cut": {"part": "The first half"}})]);
    let second = world.start().await;
    world.answers(2).await;
    in_order(
        &world.shown(),
        &[
            "file the release notes",
            "The first half",
            " and cut it here while your answer was being posted. The person sees the part above. Nothing was run again, and your files are still there.",
            "[gateway: finish the answer above. What you write next is a new message below that part.]",
        ],
    );
    second.stop().await;
}

// Written by the release that began these files, and kept so that no later one stops reading them.
const STORED: &str = include_str!("cut-turn.jsonl");

#[tokio::test]
async fn a_stored_file_is_read_with_a_field_and_a_line_that_this_release_does_not_know() {
    let world = World::new().await;
    let folder = world.directory.path().join("state").join("running");
    let first = world.start().await;
    first.stop().await;
    let mut lines = STORED.lines().map(str::to_owned).collect::<Vec<_>>();
    let mut opening: Value = serde_json::from_str(&lines[0]).unwrap();
    opening["turn"]["later"] = json!({"new": true});
    lines[0] = opening.to_string();
    lines.insert(1, json!({"later": 7}).to_string());
    fs::create_dir(&folder).unwrap();
    fs::write(folder.join("turn-stored.jsonl"), lines.join("\n")).unwrap();
    let old = folder.join("turn-old.jsonl");
    fs::write(&old, STORED).unwrap();
    fs::File::options()
        .append(true)
        .open(&old)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(25 * 60 * 60))
        .unwrap();
    fs::write(folder.join("job-3.jsonl"), "{}").unwrap();
    let second = world.start().await;
    world.answers(2).await;
    assert_eq!(world.posted(), [GOES_ON, "answer 1"]);
    in_order(
        &world.shown(),
        &[
            "file the release notes",
            "first-step-42",
            "sleep 60",
            "and in French too",
            NOTE,
            GO_ON,
        ],
    );
    world
        .until("the turn is over", |world| world.running().len() == 1)
        .await;
    assert_eq!(world.running(), ["job-3.jsonl"]);
    let counted: Vec<_> = world
        .logs
        .events_where("dekopon_gatewayd", &[("message", "gateway.cut_turns")])
        .iter()
        .map(|event| {
            [
                "turns.cut",
                "turns.going_on",
                "lines.unread",
                "files.expired",
            ]
            .map(|name| event.field(name).unwrap().to_owned())
        })
        .collect();
    assert_eq!(counted, [["0", "0", "0", "0"], ["1", "1", "1", "1"]]);
    second.stop().await;
}

#[tokio::test]
async fn a_persons_stop_ends_the_turn_that_went_on_for_good() {
    for (main_box, stored) in [(false, false), (true, false), (true, true)] {
        let world = World::new().await;
        let request = said(DIRECT, None, ASKER, "file the release notes");
        if stored {
            dekopon_test_support::supply_worker();
            world.start().await.stop().await;
            fs::create_dir(world.directory.path().join("state/running")).unwrap();
            fs::write(
                world
                    .directory
                    .path()
                    .join("state/running/turn-stored.jsonl"),
                STORED,
            )
            .unwrap();
        } else {
            world.cut_in(End::Kill, &request).await;
        }
        let asked = world.asked().len() + 1;
        world.see(|chats| chats.scripted.push_back(script_call("sleep 50")));
        let second = world.start().await;
        world
            .until("the turn that goes on is at work", |world| {
                world.asked().len() == asked && world.written().contains("sleep 50")
            })
            .await;
        world.observation_window().await;
        world.say(&said(
            DIRECT,
            (!main_box).then(|| ts(&request)),
            ASKER,
            "stop",
        ));
        world.answers(if main_box { 3 } else { 2 }).await;
        world.turn_closed().await;
        second.stop().await;
        let third = world.start().await;
        world.settled().await;
        let posted = world.posted();
        assert_eq!(posted.len(), if main_box { 3 } else { 2 }, "{posted:?}");
        assert_eq!(posted[0], GOES_ON);
        assert!(
            posted.iter().any(|text| text.starts_with("Stopped.")),
            "{posted:?}"
        );
        if main_box {
            let summary = "Stopped 1 answer:\n• \"file the release notes\"\nAnything I already did was not undone.";
            assert!(posted.iter().any(|text| text == summary), "{posted:?}");
        }
        assert_eq!(world.asked().len(), asked);
        third.stop().await;
    }
}

#[tokio::test]
async fn a_missed_stop_cuts_the_askers_resumed_direct_message() {
    stop_resumed(DIRECT, "conversations.history", StopDelivery::Missed).await;
}

#[tokio::test]
async fn a_missed_stop_cuts_the_askers_resumed_group_message() {
    stop_resumed(ROOM, "conversations.history", StopDelivery::Missed).await;
}

#[tokio::test]
async fn a_missed_stop_cuts_the_askers_resumed_channel_thread() {
    stop_resumed(CHANNEL, "conversations.replies", StopDelivery::Missed).await;
}

#[tokio::test]
async fn a_live_stop_during_startup_cuts_the_askers_resumed_group_message() {
    stop_resumed(ROOM, "conversations.history", StopDelivery::Live).await;
}

#[tokio::test]
async fn a_live_stop_during_startup_cuts_the_askers_resumed_channel_thread() {
    stop_resumed(CHANNEL, "conversations.replies", StopDelivery::Live).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopDelivery {
    Missed,
    Live,
}

async fn stop_resumed(channel: &'static str, read: &'static str, delivery: StopDelivery) {
    let world = World::new().await;
    let first = world.start().await;
    let root = if channel == DIRECT {
        None
    } else {
        Some(world.followed(channel).await)
    };
    let request = said(
        channel,
        root.as_deref(),
        ASKER,
        "<@U0BOTBOT> file the notes",
    );
    world.asleep_in(&request).await;
    first.stop().await;
    let thread = Some(root.as_deref().unwrap_or_else(|| ts(&request)));
    let posts = world.posted();
    assert_eq!(posts.last().unwrap(), GOES_ON);
    let asked = world.asked().len();
    world.logs.clear();
    let stop = said(channel, thread, ASKER, "stop");
    world.see(|chats| {
        chats.scripted.push_back(script_call(
            "echo resumed-$((40+2)); sleep 4; echo finished-$((40+3))",
        ));
    });
    let (second, table) = world
        .hold_history(channel, read, Some((delivery, &stop)))
        .await;
    world
        .until("the resumed script starts", |world| {
            world
                .logs
                .records()
                .iter()
                .any(|record| record.field("shell.command.name") == Some("sleep"))
        })
        .await;
    world.see(|chats| chats.parked.clear());
    world.caught_up(1).await;
    world.turn_closed().await;
    assert!(table.active_invitations(SystemTime::now()).is_empty());
    drop(table);
    second.stop().await;
    let stopped = world.posted();
    if delivery == StopDelivery::Live || stopped.len() > posts.len() {
        assert_eq!(&stopped[posts.len()..], [crate::session::STOPPED_REPLY]);
    }
    let third = world.restart_without_follow().await;
    assert_eq!(world.posted(), stopped);
    assert_eq!(world.asked().len(), asked + 1);
    let records = world.logs.records();
    let commands: Vec<_> = records
        .iter()
        .filter_map(|record| record.field("shell.command.name"))
        .collect();
    assert_eq!(commands, ["echo", "sleep"]);
    let output = world.logs.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.tool.output")],
    );
    assert_eq!(output.len(), 1);
    let text = output[0].field("output").unwrap();
    assert!(
        text.contains("resumed-42") && !text.contains("finished-43"),
        "{text}"
    );
    if channel != DIRECT {
        world.say(&said(channel, thread, ASKER, "<@U0BOTBOT> watch again"));
        world.answers(stopped.len() + 1).await;
        assert!(world.shown().contains("watch again"));
        assert_eq!(
            world.posted().last().unwrap(),
            &format!("answer {}", asked + 2)
        );
    }
    third.stop().await;
}

#[tokio::test]
async fn a_missed_stop_cancels_the_resumed_scripts_background_job() {
    let world = World::new().await;
    let request = said(DIRECT, None, ASKER, "run both checks");
    world.cut_in(End::Stop, &request).await;
    world.logs.clear();
    world.post(&said(DIRECT, Some(ts(&request)), ASKER, "stop"));
    world.see(|chats| {
        chats.scripted.push_back(script_call(
            "{ echo started-$((40+2)); sleep 4; echo finished; } & sleep 30",
        ));
    });
    let (second, _) = world
        .hold_history(DIRECT, "conversations.history", None)
        .await;
    world
        .until("the resumed job writes its first line", |world| {
            world.written().contains("started-42")
        })
        .await;
    finish_missed_stop(&world, second).await;
    let jobs = world
        .logs
        .events_where("job", &[("message", "job.finished")]);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].field("job.outcome"), Some("cancelled"));
}

#[tokio::test]
async fn a_missed_stop_cancels_the_resumed_questions_retry_after_a_429() {
    let world = World::with_repeats().await;
    let request = said(DIRECT, None, ASKER, "review the build");
    world.cut_in(End::Stop, &request).await;
    world.logs.clear();
    world.post(&said(DIRECT, Some(ts(&request)), ASKER, "stop"));
    world.see(|chats| {
        chats
            .scripted
            .push_back(script_call("wake every 1d 'Review the build.'"));
        chats.refused.insert(
            ("chat.postMessage", ""),
            Refusal::RateLimited { seconds: 2 },
        );
    });
    let (second, _) = world
        .hold_history(DIRECT, "conversations.history", None)
        .await;
    world
        .until("Slack rate limits the question", |world| {
            world.events("gateway.reply.rate.limited") == 1
        })
        .await;
    finish_missed_stop(&world, second).await;
}

async fn finish_missed_stop(world: &World, second: Running) {
    world.see(|chats| {
        chats.refused.clear();
        chats.parked.clear();
    });
    world.caught_up(1).await;
    world.turn_closed().await;
    second.stop().await;
    assert_eq!(world.asked().len(), 3);
    let posts = world.posted();
    assert_eq!(posts[0], GOES_ON);
    assert!(
        posts[1..]
            .iter()
            .all(|text| text == crate::session::STOPPED_REPLY),
        "{posts:?}"
    );
}

#[tokio::test]
async fn a_missed_stop_withdraws_a_resumed_request_waiting_for_a_place() {
    stop_waiting(DIRECT, "conversations.history", StopDelivery::Missed).await;
}

#[tokio::test]
async fn a_live_stop_during_startup_withdraws_a_resumed_request_waiting_for_a_place() {
    for (channel, read) in [
        (ROOM, "conversations.history"),
        (CHANNEL, "conversations.replies"),
    ] {
        stop_waiting(channel, read, StopDelivery::Live).await;
    }
}

async fn stop_waiting(channel: &'static str, read: &'static str, delivery: StopDelivery) {
    let mut world = World::new().await;
    let first = world.start().await;
    let root = if channel == DIRECT {
        None
    } else {
        Some(world.followed(channel).await)
    };
    world
        .asleep_in(&said(DIRECT, None, ASKER, "keep working"))
        .await;
    let waiting = match root.as_deref() {
        Some(thread) => said(channel, Some(thread), ASKER, "<@U0BOTBOT> withdraw this"),
        None => said(DIRECT, None, ASKER, "withdraw this"),
    };
    world.asleep_in(&waiting).await;
    first.stop().await;
    assert_eq!(world.running().len(), 2);
    let posts = world.posted().len();
    let asked = world.asked().len();
    world.logs.clear();
    world.config["sessions"]["maxConcurrent"] = json!(1);
    let thread = root.as_deref().unwrap_or_else(|| ts(&waiting));
    let target = format!("{}:{thread}", channel.to_ascii_lowercase());
    let stop = said(channel, Some(thread), ASKER, "stop");
    world.see(|chats| chats.parked.insert(("model", "")));
    let (second, table) = world
        .hold_history(channel, read, Some((delivery, &stop)))
        .await;
    world
        .until("one turn runs and one waits for a place", |world| {
            world.asked().len() == asked + 1
                && !world
                    .logs
                    .events_where(
                        "dekopon_gatewayd::audit",
                        &[
                            ("audit.event", "gateway.admission"),
                            ("outcome", "queued"),
                            ("conversation.id", &target),
                        ],
                    )
                    .is_empty()
        })
        .await;
    in_order(&world.shown(), &["keep working", GO_ON]);
    world.see(|chats| chats.parked.remove(&(read, channel)));
    world.dispatched_while_parked(1).await;
    if delivery == StopDelivery::Live {
        world.wait_for_posts(posts + 1).await;
        assert_eq!(&world.posted()[posts..], [crate::session::STOPPED_REPLY]);
    }
    world.see(|chats| chats.parked.clear());
    world.settled().await;
    world.turn_closed().await;
    assert!(table.active_invitations(SystemTime::now()).is_empty());
    drop(table);
    second.stop().await;
    assert_eq!(world.asked().len(), asked + 1);
    let completed = world.posted();
    assert_eq!(
        completed.len(),
        posts + 1 + usize::from(delivery == StopDelivery::Live)
    );
    assert_eq!(completed.last().unwrap(), &format!("answer {}", asked + 1));
    let third = world.restart_without_follow().await;
    third.stop().await;
    assert_eq!(world.asked().len(), asked + 1);
    assert_eq!(world.posted(), completed);
}

#[tokio::test]
async fn a_missed_stop_older_than_the_resumed_request_leaves_it_running() {
    let world = World::new().await;
    let first = world.start().await;
    let root = world.seed_direct().await;
    let stop = said_at(DIRECT, None, ASKER, "stop", &ago(60));
    world
        .asleep_in(&said(DIRECT, Some(&root), ASKER, "keep working"))
        .await;
    first.stop().await;
    world.logs.clear();
    world.post(&stop);
    world.see(|chats| chats.parked.insert(("model", "")));
    let (second, _) = world
        .hold_history(DIRECT, "conversations.history", None)
        .await;
    world
        .until("the newer request resumes", |world| {
            world.asked().len() == 4
        })
        .await;
    world.see(|chats| chats.parked.remove(&("conversations.history", DIRECT)));
    world.dispatched_while_parked(1).await;
    world.see(|chats| chats.parked.clear());
    world.answers(3).await;
    second.stop().await;
    assert_eq!(world.marks()["chats"][DIRECT]["top"], ts(&stop));
    assert_eq!(world.posted(), ["answer 1", GOES_ON, "answer 4"]);
    in_order(&world.shown(), &["keep working", GO_ON]);
}

const QUEUE_NOTE: &str = "The previous reply's attachment queue is empty after restart. Queue a retained, unsent file again if still needed. An earlier upload may have succeeded.]";
const SEND_PICTURE: &str = "gpt-image send chat-asset:1";
const UPLOAD_URL: &str = "files.getUploadURLExternal";

async fn cut_queued_picture(how: End, grant: Grant) -> World {
    let world = World::granted(grant).await;
    let first = world.begin(how).await;
    dekopon_test_support::supply_worker();
    world.see(|chats| {
        chats.scripted.extend([
            script_call("gpt-image edit --prompt bars"),
            script_call(SEND_PICTURE),
            script_call(CUT),
        ])
    });
    world.say(&said(DIRECT, None, ASKER, "draw the bars"));
    world.asleep(3).await;
    assert!(
        world.shown().contains("chat-asset:1 will be attached"),
        "{}",
        world.shown()
    );
    first.end().await;
    assert!(world.see(|chats| chats.uploads.is_empty()));
    world
}

#[tokio::test]
async fn a_resumed_reply_explains_the_empty_queue_and_does_not_start_an_upload() {
    for how in [End::Kill, End::Stop] {
        for (grant, promise) in [
            (
                Grant::PicturesWithPost,
                "will be attached to your next `chat slack message post` or final answer (1 of 10); not sent yet",
            ),
            (
                Grant::PicturesOnly,
                "will be attached to your final answer (1 of 10); not sent yet",
            ),
        ] {
            let world = cut_queued_picture(how, grant).await;
            let before = world.shown();
            let receipt = before
                .lines()
                .find(|line| line.contains("chat-asset:1 will be attached"))
                .unwrap();
            assert!(receipt.contains(promise), "{receipt}");
            let second = world.start().await;
            world.answers(2).await;
            second.stop().await;
            assert_eq!(world.posted(), [GOES_ON, "answer 4"]);
            world.see(|chats| {
                in_order(
                    &shown(&chats.asked[3]),
                    &[receipt, "sleep 60", NOTE, BEFORE_ANSWER, QUEUE_NOTE, GO_ON],
                );
                assert!(!chats.calls.iter().any(|(method, _)| method == UPLOAD_URL));
            });
        }
    }
}

#[tokio::test]
async fn a_queued_picture_can_be_sent_once_after_a_cut() {
    for how in [End::Kill, End::Stop] {
        let world = cut_queued_picture(how, Grant::PicturesWithPost).await;
        world.see(|chats| chats.scripted.push_back(script_call(SEND_PICTURE)));
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        let uploads = world.see(|chats| chats.uploads.clone());
        assert_eq!(uploads.len(), 1, "{}", world.shown());
        assert_eq!(uploads[0]["channel_id"], DIRECT);
        assert_eq!(uploads[0]["files"].as_array().unwrap().len(), 1);
        assert_eq!(uploads[0]["files"][0]["id"], "F1");
    }
}

#[tokio::test]
async fn a_picture_is_marked_sent_before_the_first_upload_request() {
    for delivery in [answer("here"), script_call("chat slack message post bars")] {
        let world = World::granted(Grant::PicturesWithPost).await;
        let first = world.begin(End::Kill).await;
        world.see(|chats| chats.parked.insert((UPLOAD_URL, "")));
        world
            .uploading(&said(DIRECT, None, ASKER, "draw the bars"), delivery)
            .await;
        first.end().await;
        assert_eq!(world.asked().len(), 3);
        let index: Value = serde_json::from_slice(
            &fs::read(world.directory.path().join("assets/index.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(index["bindings"][0]["sent"], true);
    }
}

async fn cut_job_report(channel: &str, how: End) -> World {
    let world = World::new().await;
    let first = world.begin(how).await;
    let root = world.followed(channel).await;
    world.see(|chats| {
        chats.scripted.extend([
            script_call("build && echo built-$((20 + 3)) &"),
            answer("started"),
        ])
    });
    world.script_the_cut();
    world.say(&said(
        channel,
        Some(&root),
        ASKER,
        "<@U0BOTBOT> build the release",
    ));
    world
        .until(
            "the starting turn closed with the build still running",
            |world| {
                world.see(|chats| chats.build_stdout.is_some() && chats.posts.len() == 2)
                    && matches!(&world.running()[..], [job] if job.ends_with("job-1.jsonl"))
            },
        )
        .await;
    assert_eq!(world.posted()[1], "started");
    assert_eq!(world.asked().len(), 3);
    drop(world.see(|chats| chats.build_stdout.take().unwrap()));
    world.asleep(5).await;
    assert!(world.shown().contains("built-23"), "{}", world.shown());
    first.end().await;
    world
}

#[tokio::test]
async fn a_cut_job_report_finds_its_first_steps_in_the_shared_chat() {
    for channel in [ROOM, PRIVATE] {
        for how in [End::Kill, End::Stop] {
            let world = cut_job_report(channel, how).await;
            let second = world.start().await;
            world.answers(3).await;
            assert_eq!(world.asked().len(), 6);
            in_order(
                &world.shown(),
                &["build the release", "built-23", "first-step-42", CUT, NOTE],
            );
            second.stop().await;
        }
    }
}

#[tokio::test]
async fn a_cut_job_report_keeps_its_shared_history_while_waiting_for_budget() {
    for channel in [ROOM, PRIVATE] {
        for how in [End::Kill, End::Stop] {
            let mut world = cut_job_report(channel, how).await;
            world.config["metering"]["budgets"]["reviewer"]["meters"] = json!([{
                "kind": "credit", "capacity": 720_000, "refill": 720_000,
                "per": "1m", "initial": 0
            }]);
            let second = world.start().await;
            world.answers(4).await;
            second.stop().await;
            assert_eq!(world.asked().len(), 6);
            in_order(
                &world.shown(),
                &[
                    "build the release",
                    "built-23",
                    "first-step-42",
                    CUT,
                    NOTE,
                    "It waited because a token budget was spent.",
                ],
            );
        }
    }
}

#[tokio::test]
async fn a_different_jobs_cut_report_does_not_restore_the_room() {
    let world = cut_job_report(PRIVATE, End::Kill).await;
    let running = world
        .running()
        .into_iter()
        .filter(|path| path.starts_with("turn-"))
        .collect::<Vec<_>>();
    let [path] = &running[..] else {
        panic!("one report was cut");
    };
    let written = &world.rows()[path];
    let (opening, rest) = written.split_once('\n').unwrap();
    let mut opening: Value = serde_json::from_str(opening).unwrap();
    let id = &mut opening["turn"]["origin"]["job"]["id"];
    assert_eq!(*id, 1);
    *id = json!(2);
    world.replace(path, &format!("{opening}\n{rest}"));
    let job = "job-1.jsonl";
    let written = &world.rows()[job];
    let (header, rest) = written.split_once('\n').unwrap();
    let mut header: Value = serde_json::from_str(header).unwrap();
    assert_eq!(header["room"], "followed");
    header["room"] = json!("outside");
    world.replace(job, &format!("{header}\n{rest}"));
    let second = world.start().await;
    world.answers(3).await;
    let shown = world.shown();
    assert!(shown.contains("job 1, ended before that"), "{shown}");
    assert!(!shown.contains("first-step-42"), "{shown}");
    second.stop().await;
}

#[tokio::test]
async fn a_restart_returns_both_jobs_to_the_cut_turn_without_running_them_again() {
    dekopon_test_support::supply_worker();
    for how in [End::Kill, End::Stop] {
        let world = World::new().await;
        let first = world.begin(how).await;
        both_jobs(&world).await;
        first.end().await;
        check_both_jobs(&world, how).await;
    }
}

const FINISHED: &str = "echo finished-$((10 + 1))";
const CUT_JOB: &str = "{ echo first-$((20 + 2)); echo second-$((30 + 3)); sleep 60; echo never; }";
async fn both_jobs(world: &World) {
    world.see(|chats| {
        chats
            .scripted
            .push_back(script_call(&format!("{FINISHED} & {CUT_JOB} & sleep 60")));
    });
    world.say(&said(DIRECT, None, ASKER, "run both checks"));
    world
        .until("both jobs wrote their output", |world| {
            let written = world.written();
            written.contains("finished-11")
                && written.contains("Succeeded")
                && written.contains("second-33")
        })
        .await;
}

async fn check_both_jobs(world: &World, how: End) {
    world.logs.clear();
    world.see(|chats| {
        chats.scripted.extend([
            script_call("jobs; jobs --result 1; jobs --result 2"),
            script_call("echo fresh & wait"),
            answer("only the second check needs work"),
        ]);
    });
    let second = world.start().await;
    world.answers(2).await;
    let shown = world.shown();
    in_order(
        &shown,
        &[
            "run both checks",
            NOTE,
            GO_ON,
            "1 was cut and 1 had ended without your seeing it. Nothing was run again.",
            "job 1, ended before that: `jobs --result 1`",
            "job 2, cut after",
            "`jobs --result 2` has its script and what it had printed",
            "[1] succeeded exit 0",
            "[2] interrupted",
            "[3]",
            "fresh",
        ],
    );
    assert_eq!(
        shown
            .matches("Of the jobs you had started in this chat")
            .count(),
        1,
        "{shown}"
    );
    let results = shown
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|value| value.get("outcome").is_some())
        .collect::<Vec<_>>();
    let [one, two] = &results[..] else {
        panic!("{shown}")
    };
    assert_eq!(one["script"], FINISHED);
    assert_eq!(one["outcome"], "succeeded");
    assert_eq!(one["exit"], 0);
    assert_eq!(one["output"], "finished-11");
    assert_eq!(two["script"], CUT_JOB);
    assert_eq!(two["outcome"], "interrupted");
    assert_eq!(two.get("exit"), Some(&Value::Null));
    let output = two["output"].as_str().unwrap();
    let printed = match how {
        End::Kill => output,
        End::Stop => output
            .strip_suffix("\ndekopon-shell: script cancelled")
            .unwrap_or(output),
    };
    assert_eq!(printed, "first-22\nsecond-33");
    assert_eq!(world.scripts_here(), 2);
    assert_eq!(
        world.posted(),
        [GOES_ON, "only the second check needs work"]
    );
    world.turn_closed().await;
    second.stop().await;
}

async fn legacy_folder(world: &World) -> PathBuf {
    dekopon_test_support::supply_worker();
    let first = world.begin(End::Kill).await;
    both_jobs(world).await;
    first.end().await;
    let state = world.directory.path().join("state");
    let folder = state.join("running");
    fs::create_dir(&folder).unwrap();
    let rows = world.rows();
    assert_eq!(rows.len(), 3);
    for (name, lines) in rows {
        fs::write(folder.join(name), lines).unwrap();
    }
    rusqlite::Connection::open(state.join("state.sqlite"))
        .unwrap()
        .execute_batch("DROP TABLE running; PRAGMA user_version=8;")
        .unwrap();
    folder
}

async fn check_import(world: &World, folder: &Path) {
    check_both_jobs(world, End::Kill).await;
    assert_eq!(fs::read_dir(folder).unwrap().count(), 0);
    world.logs.clear();
    let third = world.start().await;
    world.caught_up(1).await;
    third.stop().await;
    assert_eq!(world.asked().len(), 4);
    assert_eq!(
        world.posted(),
        [GOES_ON, "only the second check needs work"]
    );
}

fn waiting_quote(world: &World, root: &str) {
    use crate::wake::{Anchor, WakeStore};
    let message = main_box_stop::direct((ASKER, "d0123abc"), root, root, "watch");
    let anchor = Anchor::from_inbound(&message, &journal_route()).unwrap();
    let (store, _) = WakeStore::restored(
        Some(&durable_store(world.directory.path())),
        vec![],
        None,
        vec![],
        Default::default(),
    );
    let now = SystemTime::now();
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", 17),
        "watch".into(),
    );
    watch.comments = true;
    store
        .subscribe(anchor, watch, now, subscriptions::FOLLOWED)
        .unwrap();
    store.quote(&subscriptions::visitor(7), now).unwrap();
}

#[tokio::test]
async fn a_failed_quote_write_leaves_the_comment_on_the_subscription() {
    let world = World::with_repeats().await;
    let request = said(DIRECT, None, ASKER, "check the notes");
    waiting_quote(&world, ts(&request));
    durable_store(world.directory.path())
        .hold_for_test()
        .execute_batch(
            "CREATE TRIGGER refuse_quote BEFORE INSERT ON running
         WHEN instr(CAST(NEW.line AS TEXT), 'ferry-7') > 0
         BEGIN SELECT RAISE(ABORT, 'quote refused'); END;",
        )
        .unwrap();
    let running = world.start().await;
    world.say(&request);
    assert_store_failure(running).await;
    let rows = durable_store(world.directory.path())
        .restore(SystemTime::now())
        .unwrap();
    let crate::store::WakeRowKind::Subscription(watch) = &rows.wakes[0].1.kind else {
        panic!("subscription lost");
    };
    assert_eq!(watch.quotes.len(), 1);
    assert_eq!(watch.quotes[0].body, "ferry-7");
}

async fn assert_store_failure(running: Running) {
    let ended = tokio::time::timeout(Duration::from_secs(20), running.task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        ended,
        Err(crate::GatewaydError::Store(
            crate::store::StoreError::Sqlite { .. }
        ))
    ));
}

#[tokio::test]
async fn a_failed_opening_stops_the_gateway_before_the_model_runs() {
    let world = World::new().await;
    durable_store(world.directory.path())
        .hold_for_test()
        .execute_batch(
            "CREATE TRIGGER refuse_open BEFORE INSERT ON running
         BEGIN SELECT RAISE(ABORT, 'opening refused'); END;",
        )
        .unwrap();
    let running = world.start().await;
    world.say(&said(DIRECT, None, ASKER, "check the notes"));
    assert_store_failure(running).await;
    assert!(world.asked().is_empty());
    assert!(world.running().is_empty());
}

#[tokio::test]
async fn upgrading_imports_both_jobs_and_the_cut_turn_once() {
    let world = World::new().await;
    let folder = legacy_folder(&world).await;
    check_import(&world, &folder).await;
}

#[tokio::test]
async fn a_joined_or_waited_result_stays_until_the_turn_that_read_it_is_saved() {
    dekopon_test_support::supply_worker();
    for finish in ["sleep 1", "wait"] {
        let world = World::new().await;
        let first = world.begin(End::Kill).await;
        world.see(|chats| {
            chats.scripted.extend([
                script_call(&format!("echo arrived-$((4 + 8)) & {finish}")),
                script_call("sleep 60"),
            ]);
        });
        world.say(&said(DIRECT, None, ASKER, "keep the result"));
        world.asleep(2).await;
        let shown = world.shown();
        assert!(shown.contains("arrived-12"), "{shown}");
        assert_eq!(
            shown.contains("[gateway: job 1 finished"),
            finish != "wait",
            "{shown}"
        );
        first.end().await;
        world.see(|chats| {
            chats
                .scripted
                .extend([script_call("jobs --result 1"), answer("kept")]);
        });
        let second = world.start().await;
        world.answers(2).await;
        let shown = world.shown();
        assert!(shown.contains("job 1, ended before that"), "{shown}");
        assert!(shown.contains(r#""output":"arrived-12""#), "{shown}");
        second.stop().await;
        assert!(world.running().is_empty());
    }
}

#[tokio::test]
async fn a_nested_job_keeps_complete_lines_and_an_old_cut_expires() {
    dekopon_test_support::supply_worker();
    let world = World::new().await;
    let first = world.begin(End::Kill).await;
    world.see(|chats| {
        chats.scripted.push_back(script_call(
            "{ { echo nested-$((40+2)); sleep 60; } & sleep 60; } & sleep 60",
        ));
    });
    world.say(&said(DIRECT, None, ASKER, "start a nested check"));
    world
        .until("nested output", |world| {
            assert!(
                world.see(|chats| chats.asked.len()) <= 1,
                "script returned before nested output:\n{}",
                world.shown()
            );
            world.written().contains("nested-42")
        })
        .await;
    first.end().await;
    let parent = "job-1.jsonl";
    world.age(parent, 86_401);
    let child = "job-2.jsonl";
    world.replace(
        child,
        &format!(r#"{}{{"Printed":"unfinished"#, world.rows()[child]),
    );
    world.see(|chats| {
        chats
            .scripted
            .extend([script_call("jobs; jobs --result 2"), answer("nested")]);
    });
    let second = world.start().await;
    world.answers(2).await;
    let shown = world.shown();
    assert!(!world.rows().contains_key(parent));
    assert!(!shown.contains("job 1, cut after"), "{shown}");
    in_order(
        &shown,
        &[
            "job 2, cut after",
            "[2] interrupted",
            r#""output":"nested-42""#,
        ],
    );
    second.stop().await;
}

#[tokio::test]
async fn jobs_stay_in_memory_without_both_durable_sessions_and_chat_history() {
    dekopon_test_support::supply_worker();
    for durable in [false, true] {
        let mut world = World::new().await;
        if durable {
            world.config["routes"][SLACK_FOLDER]["memory"] = json!({"mode": "oneShot"});
        } else {
            world.config["sessions"]
                .as_object_mut()
                .unwrap()
                .remove("durable");
        }
        let first = world.start().await;
        world.see(|chats| {
            chats
                .scripted
                .extend([script_call("sleep 60 & jobs"), answer("started")]);
        });
        world.say(&said(DIRECT, None, ASKER, "run a check"));
        world.answers(1).await;
        assert!(world.shown().contains("[1] running"), "{}", world.shown());
        assert!(world.running().is_empty());
        first.stop().await;
        let second = world.start().await;
        world.settled().await;
        assert_eq!(world.asked().len(), 2);
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn a_background_wait_does_not_acknowledge_the_child_before_the_chat_hears() {
    dekopon_test_support::supply_worker();
    let world = World::new().await;
    let first = world.begin(End::Kill).await;
    world.see(|chats| {
        chats.scripted.push_back(script_call(
            "{ echo child-$((20+3)) & wait; echo held-$((40+2)); sleep 60; } & sleep 60",
        ));
    });
    world.say(&said(DIRECT, None, ASKER, "run both checks"));
    world
        .until("the background wait returned", |world| {
            world.written().contains("held-42")
        })
        .await;
    first.end().await;
    world.see(|chats| {
        chats
            .scripted
            .extend([script_call("jobs --result 2"), answer("child done")]);
    });
    let second = world.start().await;
    world.answers(2).await;
    in_order(
        &world.shown(),
        &[
            "job 1, cut after",
            "job 2, ended before that",
            r#""output":"child-23""#,
        ],
    );
    second.stop().await;
    assert!(world.running().is_empty());
}

#[tokio::test]
async fn a_second_restart_reoffers_the_cut_report_in_a_shared_chat() {
    for channel in [ROOM, PRIVATE] {
        for how in [End::Kill, End::Stop] {
            let world = cut_job_report(channel, how).await;
            world.script_the_cut();
            let second = world.begin(how).await;
            world.asleep(7).await;
            second.end().await;
            world.see(|chats| chats.scripted.push_back(answer("read the report")));
            let third = world.start().await;
            world.answers(3).await;
            assert_eq!(world.asked().len(), 8, "{}", world.logs.events_text());
            assert_eq!(world.posted().last().unwrap(), "read the report");
            assert!(world.shown().contains("job 1, ended before that"));
            world.turn_closed().await;
            third.stop().await;
        }
    }
}

#[tokio::test]
async fn a_job_removal_before_the_report_keeps_its_number_retired() {
    dekopon_test_support::supply_worker();
    let mut world = World::granted(Grant::Assets).await;
    let first = world.begin(End::Kill).await;
    let root = world.draft(None, "row1");
    world.say(&root);
    world.answers(1).await;
    let thread = Some(ts(&root));
    let script = world.import_and_remove(thread);
    world.see(|chats| {
        chats.scripted.extend([
            script_call(&format!(
                "{{ build wait; {script}; echo done-$((20 + 3)); sleep 60; }} &"
            )),
            answer("started"),
        ]);
    });
    world.say(&said(DIRECT, thread, ASKER, "remove the obsolete draft"));
    world
        .until("only the blocked job remains", |world| {
            world.see(|chats| chats.build_stdout.is_some() && chats.posts.len() == 2)
                && world.running() == ["job-1.jsonl"]
        })
        .await;
    drop(world.see(|chats| chats.build_stdout.take().unwrap()));
    world
        .until("the job saved its output", |world| {
            world.written().contains("done-23")
        })
        .await;
    first.end().await;
    assert_eq!(world.running(), ["job-1.jsonl"]);
    world.assert_commands(&["wait", "slack", "cat", "rm", "ls"]);
    assert_eq!(world.downloads(), ["row2"]);
    let index = world.asset_index();
    let stem = index["removed"][0]["stem"].as_str().unwrap();
    assert_eq!(index["removed"][0]["id"], 2);

    world.see(|chats| chats.scripted.push_back(script_call("jobs --result 1")));
    let second = world.start().await;
    world.answers(3).await;
    let result = world.last_tool();
    let job: Value = serde_json::from_str(result.lines().next().unwrap()).unwrap();
    assert_eq!(job["outcome"], "interrupted");
    assert_import_and_removal(job["output"].as_str().unwrap());
    second.stop().await;
    let history = world
        .journal()
        .record_snapshot(stem, true)
        .unwrap()
        .unwrap();
    assert_eq!(history.records.last().unwrap().header.next_asset_id, 3);

    world.see(|chats| {
        chats.scripted.push_back(script_call(
            "asset ls; asset cat chat-asset:2; asset cat chat-asset:1",
        ))
    });
    let third = world.start().await;
    world.say(&world.draft(thread, "row3"));
    world.answers(4).await;
    let result = world.last_tool();
    assert!(result.contains("chat-asset:3 — draft.csv"), "{result}");
    assert!(!result.contains("chat-asset:2 — draft.csv"), "{result}");
    assert!(
        result.contains("chat-asset:2: the conversation has no attachment"),
        "{result}"
    );
    assert!(result.lines().any(|line| line == "row1"), "{result}");
    assert_eq!(world.downloads(), ["row2", "row1"]);
    world.assert_commands(&["ls", "cat"]);
    third.stop().await;
}

#[tokio::test]
async fn a_job_removal_outlives_its_starting_turn_and_a_cut_report() {
    dekopon_test_support::supply_worker();
    for (channel, id, forget) in [
        (DIRECT, 1, false),
        (ROOM, crate::asset::FIRST_ROOM_ASSET_ID, false),
        (DIRECT, 1, true),
    ] {
        let mut world = World::granted(Grant::Assets).await;
        if forget {
            world.config["routes"][SLACK_FOLDER]["memory"]["forgetting"] = json!("on");
        }
        let first = world.begin(End::Kill).await;
        world.see(|chats| {
            chats.scripted.extend([
                script_call(&format!("build && asset rm chat-asset:{id} &")),
                answer("started"),
                script_call("asset ls"),
                after_removal(forget),
            ]);
        });
        let mut draft = world.draft(None, "gone");
        draft["channel"] = json!(channel);
        draft["text"] = json!("<@U0BOTBOT> remove the draft");
        world.say(&draft);
        world
            .until("only the blocked job remains", |world| {
                world.see(|chats| chats.build_stdout.is_some() && chats.posts.len() == 1)
                    && matches!(&world.running()[..], [job] if job.ends_with("job-1.jsonl"))
            })
            .await;
        drop(world.see(|chats| chats.build_stdout.take().unwrap()));
        world.asleep(4).await;
        if forget {
            world
                .until("forget recorded", |w| w.written().contains("\"forgot\""))
                .await;
        }
        assert!(
            world
                .shown()
                .contains(&format!(r#""removed":"chat-asset:{id}""#)),
            "{}",
            world.shown()
        );
        let live = world.last_tool();
        assert!(
            live.contains("[exit code: 0]") && !live.contains("draft.csv"),
            "{live}"
        );
        assert_eq!(world.downloads(), ["gone"]);
        first.end().await;
        let lines: Vec<Value> = world
            .written()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let stem = lines
            .iter()
            .find_map(|line| line["turn"]["history"]["stem"].as_str())
            .unwrap();
        if forget {
            assert!(lines.contains(&json!("forgot")));
            assert!(lines.iter().all(|line| line.get("file").is_none()));
            assert!(
                world
                    .journal()
                    .record_snapshot(stem, true)
                    .unwrap()
                    .is_none()
            );
            world.assert_index_removal(stem, id);
        }
        drop(world.broker.recorded());

        world.see(|chats| {
            chats
                .scripted
                .push_back(script_call(&format!("asset ls; asset cat chat-asset:{id}")));
        });
        let second = world.start().await;
        world.answers(2).await;
        let result = world.last_tool();
        assert!(!result.contains("draft.csv"), "{result}");
        assert!(
            result.contains(&format!(
                "chat-asset:{id}: the conversation has no attachment"
            )),
            "{result}"
        );
        assert_eq!(world.downloads(), ["gone"]);
        world.assert_commands(&["ls"]);
        second.stop().await;
        let history = world
            .journal()
            .record_snapshot(stem, true)
            .unwrap()
            .unwrap();
        let recovered = &history.records[usize::from(!forget)].header;
        assert!(recovered.assets.is_empty());
        assert_eq!(recovered.next_asset_id, id + 1);
    }
}

#[tokio::test]
async fn saving_an_answer_after_a_kill_retires_the_jobs_that_turn_read() {
    dekopon_test_support::supply_worker();
    for finish in ["wait", "sleep 1", "echo started"] {
        let world = World::new().await;
        let first = world.begin(End::Kill).await;
        world.see(|chats| {
            if finish == "echo started" {
                chats.scripted.extend([
                    script_call("sleep 1 && echo arrived-12 &"),
                    answer("started"),
                ]);
            } else {
                chats
                    .scripted
                    .push_back(script_call(&format!("echo arrived-12 & {finish}")));
            }
            chats.scripted.push_back(script_call("sleep 60"));
        });
        world.say(&said(DIRECT, None, ASKER, "keep the result"));
        let requests = if finish == "echo started" { 3 } else { 2 };
        world.asleep(requests).await;
        assert!(world.shown().contains("arrived-12"));
        first.end().await;
        let turn = world
            .running()
            .into_iter()
            .find(|path| path.starts_with("turn-"))
            .unwrap();
        let file = durable_store(world.directory.path()).running(turn);
        for line in [
            json!({"item": {"assistant": {"text": "Done.", "original_bytes": 5}}}),
            json!({"answer": "Done."}),
            json!({"over": {"delivered": true, "said": "Done."}}),
        ] {
            file.append(&line);
        }
        drop(file);
        let posts = world.posted();
        let second = world.start().await;
        world.settled().await;
        assert_eq!(world.asked().len(), requests);
        assert_eq!(world.posted(), posts);
        assert!(world.running().is_empty());
        second.stop().await;
    }
}

#[tokio::test]
async fn a_failed_resumption_keeps_the_message_and_file_that_joined_its_job_report() {
    dekopon_test_support::supply_worker();
    let mut world = World::new().await;
    world.config["routes"][SLACK_FOLDER]["steering"] = json!("boundary");
    let request = said(DIRECT, None, ASKER, "file the release notes");
    let first = world.begin(End::Kill).await;
    world.see(|chats| {
        chats
            .scripted
            .push_back(script_call("{ echo started; sleep 60; } & sleep 60"))
    });
    world.say(&request);
    world
        .until("the background job started", |world| {
            world.written().contains("Printed")
        })
        .await;
    world.observation_window().await;
    first.end().await;
    let mut added = said(DIRECT, Some(ts(&request)), ASKER, "and tag it 1.2");
    added["files"] = json!([{"id":"F0123", "name":"tags.txt", "mimetype":"text/plain", "size":9,
        "url_private_download":"https://files.slack.com/files-pri/tags.txt"}]);
    world.post(&added);
    world.see(|chats| {
        chats.parked.insert(("model", ""));
        chats.refused.insert(("model", ""), Refusal::Once("login"));
    });
    let second = world.start().await;
    world.dispatched_while_parked(1).await;
    world
        .until("the resumed request reached the model", |world| {
            world.asked().len() == 2
        })
        .await;
    world.see(|chats| chats.parked.clear());
    world.answers(2).await;
    in_order(
        &world.shown(),
        &[GO_ON, "job 1, cut after", "and tag it 1.2", "tags.txt"],
    );
    second.stop().await;
    let third = world.start().await;
    world.answers(3).await;
    let shown = world.shown();
    in_order(&shown, &["and tag it 1.2", "tags.txt", "job 1, cut after"]);
    assert_eq!(shown.matches("and tag it 1.2").count(), 1);
    third.stop().await;
}

impl World {
    async fn with_repeats() -> Self {
        let mut world = Self::granted(Grant::Repeat).await;
        world.config["sessions"]["wakes"] = json!({});
        world.config["sessions"]["maxConcurrent"] = json!(1);
        world
    }
}

#[tokio::test]
async fn a_resumed_chat_can_set_a_requested_repeat_and_offer_another() {
    for how in [End::Kill, End::Stop] {
        let world = World::with_repeats().await;
        world
            .cut_in(
                how,
                &said(
                    DIRECT,
                    None,
                    ASKER,
                    "File the notes, then remind me daily to check them.",
                ),
            )
            .await;
        world.see(|chats| {
            chats.scripted.extend([
                script_call("wake every 1d 'Check the notes.' --asked"),
                script_call("wake every 1d 'Review the build.' --from 'in 2h'"),
            ])
        });
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        assert!(
            world.shown().contains("Repeating until cancelled."),
            "{}",
            world.shown()
        );
        let posts = world.posted();
        assert!(
            posts[1].contains("Review the build.")
                && posts[1].contains("2h after you agree")
                && posts[1].contains("Just this once"),
            "{posts:?}"
        );
    }
}

#[tokio::test]
async fn a_finished_jobs_report_can_set_a_requested_repeat() {
    dekopon_test_support::supply_worker();
    let world = World::with_repeats().await;
    world.see(|chats| {
        chats.scripted.extend([
            script_call("sleep 1 && echo built-$((20 + 3)) &"),
            answer("started"),
            script_call("wake every 1d 'Check the build.' --asked"),
        ])
    });
    let gateway = world.start().await;
    world.say(&said(
        DIRECT,
        None,
        ASKER,
        "Build it, then remind me daily to check it.",
    ));
    world.answers(2).await;
    gateway.stop().await;
    in_order(&world.shown(), &["built-23", "Repeating until cancelled."]);
}

impl World {
    async fn offer_repeat(&self) -> GatewayChild {
        let gateway = self.start_child().await;
        self.see(|chats| {
            chats
                .scripted
                .push_back(script_call("wake every 1d review"))
        });
        self.say(&said(DIRECT, None, ASKER, "Review the work"));
        self.answers(1).await;
        gateway
    }

    fn press_never(&self) {
        let question = self.see(|chats| {
            chats
                .messages
                .iter()
                .find(|msg| msg["blocks"][1]["elements"][3]["text"]["text"] == "Never")
                .unwrap()
                .clone()
        });
        let mut button = question["blocks"][1]["elements"][3].clone();
        button["action_ts"] = json!(ago(0));
        let frame = json!({"type": "interactive", "envelope_id": "press", "payload": {
            "type": "block_actions", "team": {"id": WORKSPACE}, "user": {"id": ASKER},
            "channel": {"id": DIRECT}, "message": question, "actions": [button],
        }});
        self.see(|chats| {
            chats
                .line
                .as_ref()
                .unwrap()
                .send(Push::Frame(frame))
                .unwrap()
        });
    }

    fn check_never(&self) {
        let saved = durable_store(self.directory.path())
            .settings(&"alice".parse().unwrap(), &"reviewer".parse().unwrap())
            .unwrap();
        assert_eq!(
            saved.repeating_wakes(SystemTime::now()),
            crate::settings::RepeatPolicy::Never
        );
    }
}

#[tokio::test]
async fn a_repeat_choice_is_durable_before_slack_takes_the_buttons_away() {
    let world = World::with_repeats().await;
    let gateway = world.offer_repeat().await;
    world.see(|chats| {
        chats.parked.insert(("chat.update", ""));
        chats.calls.clear();
    });
    world.press_never();
    world
        .until("Slack receives the edit", |w| {
            w.see(|chats| {
                chats
                    .calls
                    .iter()
                    .any(|(method, _)| method == "chat.update")
            })
        })
        .await;
    gateway.terminate().unwrap();
    assert_eq!(world.asked().len(), 1);
    world.check_never();
}

#[tokio::test]
async fn a_repeat_choice_survives_a_full_queue_and_a_killed_gateway() {
    let world = World::with_repeats().await;
    let gateway = world.offer_repeat().await;
    world.see(|chats| chats.parked.insert(("model", "")));
    world.say(&said(CHANNEL, None, ASKER, "<@U0BOTBOT> working"));
    world
        .until("the only slot is busy", |w| w.asked().len() == 2)
        .await;
    let waiting = said(ROOM, None, ASKER, "<@U0BOTBOT> waiting");
    world.say(&waiting);
    world.acknowledged(&waiting).await;
    world.observation_window().await;
    world.press_never();
    world
        .until("the press cannot start a turn", |w| {
            w.posted()
                .iter()
                .any(|text| text == crate::session::CAPACITY_REPLY)
        })
        .await;
    gateway.terminate().unwrap();
    assert_eq!(world.asked().len(), 2);
    assert!(world.see(|chats| chats.messages.iter().any(|message| {
        message["text"]
            .as_str()
            .unwrap_or_default()
            .contains("Selected: Never")
    })));
    world.check_never();
}

#[tokio::test]
async fn a_main_box_stop_after_a_choice_names_the_original_request() {
    for waiting in [false, true] {
        let world = World::with_repeats().await;
        let gateway = world.offer_repeat().await;
        world.see(|chats| chats.parked.insert(("model", "")));
        if waiting {
            world.say(&said(CHANNEL, None, ASKER, "<@U0BOTBOT> working"));
            world
                .until("the only slot is busy", |w| w.asked().len() == 2)
                .await;
        }
        world.press_never();
        if waiting {
            world
                .until("the choice is recorded", |w| {
                    w.see(|chats| {
                        chats.messages.iter().any(|message| {
                            message["text"]
                                .as_str()
                                .is_some_and(|text| text.contains("Selected: Never"))
                        })
                    })
                })
                .await;
            world.observation_window().await;
        } else {
            world
                .until("the choice is running", |w| w.asked().len() == 2)
                .await;
        }
        world.say(&said(DIRECT, None, ASKER, "stop"));
        world.answers_during_work(3).await;
        gateway.terminate().unwrap();
        assert_eq!(world.asked().len(), 2);
        let posted = world.posted();
        assert!(
            posted.iter().any(|text| text
                == "Stopped 1 answer:\n• \"Review the work\"\nAnything I already did was not undone."),
            "{posted:?}"
        );
    }
}

#[tokio::test]
async fn native_stop_during_opening_survives_a_kill_before_the_first_step() {
    stop_while_opening(false).await;
}

#[tokio::test]
async fn native_stop_during_opening_retires_the_previous_pickup() {
    stop_while_opening(true).await;
}

async fn stop_while_opening(resuming: bool) {
    let world = World::granted(Grant::Memory).await;
    let request = said(DIRECT, None, ASKER, "review the draft");
    if resuming {
        world.cut_in(End::Kill, &request).await;
    }
    world.see(|chats| chats.parked.insert(("memory", "")));
    let child = world.begin(End::Kill).await;
    if !resuming {
        world.say(&request);
    }
    world
        .until("the opening lookup is held", |world| {
            world.see(|chats| chats.memory_stdout.is_some())
        })
        .await;
    assert_eq!(world.running().len(), usize::from(resuming));
    let calls = if resuming { 2 } else { 0 };
    assert_eq!(world.asked().len(), calls);
    let mut expected = Vec::new();
    if resuming {
        expected.push(GOES_ON);
    }
    expected.push(crate::session::STOPPED_REPLY);
    world.see(|chats| {
        chats.parked.insert((
            "chat.postMessage.response",
            if resuming { "2" } else { "1" },
        ))
    });
    world.native_stop(ts(&request));
    world.wait_for_posts(expected.len()).await;
    assert_eq!(world.posted(), expected);
    child.end().await;
    world.see(|chats| {
        chats.parked.clear();
        drop(chats.memory_stdout.take().unwrap());
    });

    let next = world.start().await;
    world.caught_up(1).await;
    world.turn_closed().await;
    next.stop().await;
    assert_eq!(world.posted(), expected);
    assert_eq!(world.asked().len(), calls);
}

#[tokio::test]
async fn native_stop_between_posts_keeps_only_the_confirmed_prefix_after_a_kill() {
    let world = World::new().await;
    let child = world.begin(End::Kill).await;
    let request = said(DIRECT, None, ASKER, "write the review");
    let long = format!("{}unposted ending.", "word ".repeat(2_600));
    world.see(|chats| {
        chats.scripted.push_back(answer(&long));
        chats.parked.insert(("chat.postMessage.response", "1"));
        chats.parked.insert(("chat.postMessage.response", "2"));
    });
    world.say(&request);
    world.wait_for_posts(1).await;
    let prefix = world.posted().remove(0);
    assert!(!prefix.is_empty() && prefix.len() < long.len() && long.starts_with(&prefix));
    world.native_stop(ts(&request));
    world.wait_for_delivery(|_| true).await;
    world.see(|chats| chats.parked.remove(&("chat.postMessage.response", "1")));
    world.wait_for_posts(2).await;
    assert_eq!(world.posted()[1], crate::session::STOPPED_REPLY);
    child.end().await;
    world.see(|chats| chats.parked.clear());

    let next = world.start().await;
    world.caught_up(1).await;
    world.turn_closed().await;
    world.assert_answers(2);
    assert_eq!(world.asked().len(), 1);
    world.say(&said(
        DIRECT,
        Some(ts(&request)),
        ASKER,
        "what did you send?",
    ));
    world.answers(3).await;
    world.see(|chats| {
        let messages = chats.asked.last().unwrap();
        let replies: Vec<_> = messages
            .iter()
            .filter(|message| message["role"] == "assistant")
            .map(|message| message["content"].as_str().unwrap().trim_end())
            .collect();
        assert_eq!(replies, [prefix.trim_end()]);
        let history = shown(messages);
        assert!(!history.contains("unposted ending."));
        in_order(
            &history,
            &["write the review", prefix.trim_end(), "what did you send?"],
        );
    });
    next.stop().await;
}

#[tokio::test]
async fn a_failed_native_stop_write_never_claims_the_request_stopped() {
    let world = World::new().await;
    durable_store(world.directory.path())
        .hold_for_test()
        .execute_batch(
            r#"CREATE TRIGGER refuse_stop BEFORE INSERT ON running
               WHEN json_type(CAST(NEW.line AS TEXT), '$.over') IS NOT NULL
               BEGIN SELECT RAISE(ABORT, 'stop refused'); END;"#,
        )
        .unwrap();
    let running = world.start().await;
    let request = said(DIRECT, None, ASKER, "run both checks");
    world.asleep_in(&request).await;
    world.native_stop(ts(&request));
    assert_store_failure(running).await;
    assert!(world.posted().is_empty());
}

#[tokio::test]
async fn a_kill_at_the_native_stop_reply_leaves_the_request_stopped() {
    kill_during_script(Interruption::NativeStop).await;
}

#[tokio::test]
async fn a_kill_at_the_native_stop_reply_leaves_no_job_or_request_to_resume() {
    kill_during_script(Interruption::WithJob).await;
}

#[tokio::test]
async fn a_kill_at_the_native_stop_reply_resumes_only_the_other_dm() {
    kill_during_script(Interruption::WithOtherDm).await;
}

#[tokio::test]
async fn a_kill_without_native_stop_resumes_the_request_once() {
    kill_during_script(Interruption::KillOnly).await;
}

#[derive(PartialEq)]
enum Interruption {
    NativeStop,
    WithJob,
    WithOtherDm,
    KillOnly,
}

async fn kill_during_script(how: Interruption) {
    use crate::session::STOPPED_REPLY;
    let world = World::new().await;
    let first = world.begin(End::Kill).await;
    let root = world.seed_direct().await;
    let request = "run both checks";
    let other = "review the notes";
    if how == Interruption::WithOtherDm {
        world.see(|chats| chats.scripted.push_back(script_call("sleep 45")));
        world.say(&said(DIRECT, None, ASKER, other));
        world
            .until("the other DM runs", |w| w.written().contains("sleep 45"))
            .await;
    }
    let job = how == Interruption::WithJob;
    if job {
        world.see(|chats| chats.scripted.push_back(script_call("sleep 90 &")));
    }
    let calls = world.asked().len() + usize::from(job) + 2;
    world.script_the_cut();
    world.say(&said(DIRECT, Some(&root), ASKER, request));
    world.asleep(calls).await;
    assert_eq!(world.rows().contains_key("job-1.jsonl"), job);
    let stopped = how != Interruption::KillOnly;
    if stopped {
        world.see(|chats| chats.parked.insert(("chat.postMessage.response", "2")));
        world.native_stop(&root);
        world.wait_for_posts(2).await;
        assert_eq!(world.posted(), ["answer 1", STOPPED_REPLY]);
    }
    first.end().await;
    world.see(|chats| chats.parked.clear());
    assert!(!world.running().iter().any(|name| name.starts_with("job-")));
    let second = world.start().await;
    world.caught_up(1).await;
    world.turn_closed().await;
    second.stop().await;
    let mut expected = vec!["answer 1".to_owned()];
    if stopped {
        expected.push(STOPPED_REPLY.to_owned());
    }
    let resumed = match how {
        Interruption::NativeStop | Interruption::WithJob => None,
        Interruption::WithOtherDm => Some(other),
        Interruption::KillOnly => Some(request),
    };
    if let Some(text) = resumed {
        expected.extend([GOES_ON.to_owned(), format!("answer {}", calls + 1)]);
        in_order(&world.shown(), &[text, GO_ON]);
    }
    assert_eq!(world.posted(), expected);
    assert_eq!(world.asked().len(), calls + usize::from(resumed.is_some()));
    assert_eq!(world.scripts_here(), 0);

    let third = world.start().await;
    world.caught_up(2).await;
    assert_eq!(world.posted(), expected);
    if stopped {
        world.say(&said(DIRECT, Some(&root), ASKER, "what did you finish?"));
        world.answers(expected.len() + 1).await;
        let history = world.shown();
        in_order(
            &history,
            &[request, "first-step-42", "what did you finish?"],
        );
        assert!(!history.contains(GO_ON), "{history}");
    }
    third.stop().await;
}

#[tokio::test]
async fn a_group_stop_survives_a_kill_while_the_inviting_turn_is_still_open() {
    enum Stop {
        Missed,
        Live,
        Reaction,
    }
    for (via, how) in [
        (Stop::Missed, End::Kill),
        (Stop::Live, End::Kill),
        (Stop::Reaction, End::Kill),
        (Stop::Live, End::Stop),
    ] {
        let world = World::new().await;
        dekopon_test_support::supply_worker();
        let first = world.begin(how).await;
        let root = world.followed(ROOM).await;
        world.see(|chats| {
            chats
                .scripted
                .extend([script_call("sleep 60 &"), answer("Working.")])
        });
        let work = said(ROOM, Some(&root), ASKER, "check in the background");
        world.lose_connection(Loss::Refreshed, &[work]).await;
        world.answers(2).await;
        world
            .until("only the followed job remains", |world| {
                world.running() == ["job-1.jsonl"]
            })
            .await;
        let post = world.see(|chats| ts(chats.messages.last().unwrap()).to_owned());
        world.see(|chats| {
            chats
                .scripted
                .extend([script_call("follow stay"), script_call(CUT)])
        });
        world.say(&said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> stay here"));
        world.asleep(5).await;
        assert!(world.written().contains(r#""follow":"#));
        let stop = said(ROOM, Some(&root), COLLEAGUE, "stop");
        match via {
            Stop::Missed => {
                world
                    .lose_connection(Loss::Refreshed, std::slice::from_ref(&stop))
                    .await
            }
            Stop::Live => world.say(&stop),
            Stop::Reaction => {
                world.send_event(
                    "leave",
                    json!({"type": "reaction_added", "user": COLLEAGUE, "item_user": BOT,
                        "reaction": "thumbsdown", "item": {"type": "message", "channel": ROOM, "ts": post}}),
                );
            }
        }
        world
            .until("the gateway saves the Stop", |world| {
                let (snapshot, db) = store_copy(&world.directory.path().join("state"));
                drop(db);
                let store = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
                    path: snapshot.path().join("state.sqlite"),
                    sync: crate::store::SyncMode::Normal,
                })
                .unwrap()
                .store;
                match via {
                    Stop::Missed | Stop::Live => {
                        let marks: Value = store
                            .read_meta("slack-marks/fixture-slack")
                            .unwrap()
                            .unwrap();
                        marks["chats"][ROOM]["threads"][&root] == ts(&stop)
                    }
                    Stop::Reaction => store.restore(SystemTime::now()).unwrap().follows.is_empty(),
                }
            })
            .await;
        first.end().await;
        let store = durable_store(world.directory.path());
        assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
        assert!(store.names("job-*").is_empty());
        assert_eq!(store.meta_for_test("follow-stop/").len(), 1);
        drop(store);
        assert_eq!(world.running().len(), 1);
        let second = world.start().await;
        world.caught_up(1).await;
        world.answers(4).await;
        second.stop().await;
        assert_eq!(world.asked().len(), 6);
        let shown = world.shown();
        assert!(shown.contains(GO_ON));
        assert!(!shown.contains("job 1, cut after"), "{shown}");
        let store = durable_store(world.directory.path());
        assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
    }
}

#[tokio::test]
async fn a_stop_reply_survives_a_restart_before_another_members_tag_is_answered() {
    for how in [End::Kill, End::Stop] {
        let mut world = World::new().await;
        world.config["routes"][SLACK_FOLDER]["steering"] = json!("queue");
        let first = world.begin(how).await;
        let request = said(ROOM, None, ASKER, "<@U0BOTBOT> file the notes");
        world.asleep_in(&request).await;
        let root = Some(ts(&request));
        world.say(&said(ROOM, root, COLLEAGUE, "<@U0BOTBOT> queue this"));
        world.say(&said(ROOM, root, COLLEAGUE, "stop"));
        world.wait_for_posts(1).await;
        first.end().await;
        assert_eq!(
            world.posted().first().unwrap(),
            crate::session::STOPPED_REPLY
        );
        assert_eq!(world.running().len(), 1);
        let second = world.start().await;
        world.answers(3).await;
        second.stop().await;
        assert_eq!(
            world.posted(),
            [crate::session::STOPPED_REPLY, GOES_ON, "answer 3"]
        );
        in_order(&world.shown(), &["file the notes", GO_ON]);
        let store = durable_store(world.directory.path());
        assert!(
            store.restore(SystemTime::now()).unwrap().follows.is_empty(),
            "{how:?}"
        );
    }
}

#[tokio::test]
async fn a_silent_stop_before_the_first_follow_survives_a_restart() {
    for (channel, how) in [
        (ROOM, End::Kill),
        (PRIVATE, End::Stop),
        (CHANNEL, End::Kill),
    ] {
        let world = World::new().await;
        let first = world.begin(how).await;
        let request = said(channel, None, ASKER, "<@U0BOTBOT> file the notes");
        world.asleep_in(&request).await;
        let root = Some(ts(&request));
        if channel == ROOM {
            world
                .lose_connection(Loss::Refreshed, &[said(channel, root, COLLEAGUE, "stop")])
                .await;
        } else {
            let post = said(channel, root, BOT, "Working.");
            world.post(&post);
            world.send_event(
                "leave",
                json!({"type": "reaction_added", "user": COLLEAGUE, "item_user": BOT,
                    "reaction": "thumbsdown", "item": {"type": "message", "channel": channel, "ts": ts(&post)}}),
            );
        }
        world.wait_for_stop_commit().await;
        first.end().await;
        assert_eq!(world.running().len(), 1);
        world.see(|chats| chats.scripted.push_back(script_call("follow stay")));
        let second = world.start().await;
        world.answers(2).await;
        second.stop().await;
        assert_eq!(world.posted(), [GOES_ON, "answer 4"]);
        in_order(
            &world.shown(),
            &["file the notes", GO_ON, "not following this chat"],
        );
        let store = durable_store(world.directory.path());
        assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
    }
}

#[tokio::test]
async fn a_later_tag_can_follow_after_a_restart_and_retires_the_stop() {
    for missed in [false, true] {
        let world = World::new().await;
        let first = world.start().await;
        let root = world.followed(ROOM).await;
        let stop = said(ROOM, Some(&root), COLLEAGUE, "stop");
        let later = said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> watch again");
        if missed {
            world.script_the_cut();
            world.lose_connection(Loss::Refreshed, &[stop, later]).await;
            world.asleep(3).await;
        } else {
            world.say(&stop);
            world.settled().await;
            world.asleep_in(&later).await;
        }
        first.stop().await;
        let store = durable_store(world.directory.path());
        assert_eq!(store.meta_for_test("follow-stop/").len(), 1);
        assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
        drop(store);
        let second = world.start().await;
        world.answers(3).await;
        second.stop().await;
        let store = durable_store(world.directory.path());
        assert!(store.meta_for_test("follow-stop/").is_empty());
        assert_eq!(store.restore(SystemTime::now()).unwrap().follows.len(), 1);
    }
}

#[tokio::test]
async fn a_stop_at_the_turn_opening_wins_over_a_late_invitation_and_an_older_stop() {
    let world = World::new().await;
    world
        .cut_in(End::Kill, &said(ROOM, None, ASKER, INVITE))
        .await;
    let opening = &world.lines()[0]["turn"];
    let anchor: crate::store::AnchorRow =
        serde_json::from_value(opening["anchor"].clone()).unwrap();
    let key = crate::routes::follow_key(
        anchor.transport.as_str(),
        &anchor.agent,
        &anchor.conversation,
    );
    let received: SystemTime = serde_json::from_value(opening["receivedAt"].clone()).unwrap();
    let store = durable_store(world.directory.path());
    store.stop_bids(&key, received).unwrap();
    store.stop_bids(&key, SystemTime::UNIX_EPOCH).unwrap();
    drop(store);
    world.append(&[json!({"mayFollow": "afterAnswer"}), json!({"follow": key})]);

    let second = world.start().await;
    world.answers(2).await;
    second.stop().await;
    let store = durable_store(world.directory.path());
    assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
    assert_eq!(
        store.meta_for_test("follow-stop/"),
        [received
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            .to_string()]
    );
    drop(store);
    assert!(world.running().is_empty());
    world.start().await.stop().await;
    assert!(
        durable_store(world.directory.path())
            .meta_for_test("follow-stop/")
            .is_empty()
    );
}

#[tokio::test]
async fn a_redelivered_stop_preserves_a_newer_tag_through_restart() {
    let world = World::new().await;
    let seed = world.start().await;
    let root = world.followed(ROOM).await;
    seed.stop().await;

    let first = world.start().await;
    world.caught_up(2).await;
    world.see(|chats| {
        chats.refused.insert(
            ("conversations.info", ROOM),
            Refusal::Once("internal_error"),
        )
    });
    let stop = said(ROOM, Some(&root), COLLEAGUE, "stop");
    world.send_event("lost", stop.clone());
    world
        .until("the first lookup fails", |world| {
            world.see(|chats| chats.refused.is_empty())
        })
        .await;
    world
        .asleep_in(&said(ROOM, Some(&root), ASKER, "<@U0BOTBOT> watch again"))
        .await;
    world.say(&stop);
    world.wait_for_stop_commit().await;
    first.stop().await;
    assert_eq!(world.running().len(), 1);
    let store = durable_store(world.directory.path());
    assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
    drop(store);

    let second = world.start().await;
    world.answers(3).await;
    second.stop().await;
    in_order(&world.shown(), &["watch again", GO_ON]);
    let store = durable_store(world.directory.path());
    assert_eq!(store.restore(SystemTime::now()).unwrap().follows.len(), 1);
}

#[tokio::test]
async fn a_waiting_tag_is_answered_without_following_after_a_stop_and_restart() {
    for (channel, how) in [
        (ROOM, End::Kill),
        (PRIVATE, End::Stop),
        (CHANNEL, End::Kill),
    ] {
        let mut world = World::new().await;
        world.config["routes"][SLACK_FOLDER]["steering"] = json!("queue");
        world.config["sessions"]["maxConcurrent"] = json!(1);
        let first = world.begin(how).await;
        let root = world.followed(channel).await;
        let post = world.see(|chats| ts(chats.messages.last().unwrap()).to_owned());
        let thread = Some(root.as_str());
        let working = if channel == PRIVATE {
            said(DIRECT, None, ASKER, "hold the only place")
        } else {
            said(channel, thread, ASKER, INVITE)
        };
        world.asleep_in(&working).await;
        world.say(&said(
            channel,
            thread,
            COLLEAGUE,
            "<@U0BOTBOT> waiting here",
        ));
        if channel == ROOM {
            world.say(&said(channel, thread, THIRD, "stop"));
        } else {
            world.send_event("leave", json!({"type": "reaction_added", "user": THIRD, "item_user": BOT,
                "reaction": "thumbsdown", "item": {"type": "message", "channel": channel, "ts": post}}));
        }
        world.wait_for_stop_commit().await;
        first.end().await;
        assert_eq!(world.running().len(), 1);
        let second = world.start().await;
        world.answers(4).await;
        second.stop().await;
        assert!(
            world
                .turns_since(3)
                .iter()
                .any(|turn| turn.contains("waiting here"))
        );
        let store = durable_store(world.directory.path());
        assert!(
            store.restore(SystemTime::now()).unwrap().follows.is_empty(),
            "{channel}"
        );
        drop(store);
        world.start().await.stop().await;
        assert!(
            durable_store(world.directory.path())
                .meta_for_test("follow-stop/")
                .is_empty()
        );
    }
}

#[tokio::test]
async fn a_missed_stop_still_ends_a_resumed_stay_after_a_second_kill() {
    let world = World::new().await;
    let first = world.begin(End::Kill).await;
    let tag = said(ROOM, None, ASKER, INVITE);
    world.see(|chats| chats.parked.insert(("model", "")));
    world.say(&tag);
    world
        .until("the tag starts a turn", |world| world.asked().len() == 1)
        .await;
    first.end().await;

    world.post(&said(ROOM, Some(ts(&tag)), COLLEAGUE, "stop"));
    let read = ("conversations.history", ROOM);
    world.see(|chats| {
        chats.parked.insert(read);
        chats.scripted.push_back(script_call("follow stay"));
    });
    let second = world.begin(End::Kill).await;
    world
        .until("the resumed turn has asked to stay", |world| {
            world.asked().len() == 3 && world.written().contains(r#""follow":"#)
        })
        .await;
    world.see(|chats| chats.parked.remove(&read));
    world.wait_for_stop_commit().await;
    second.end().await;
    assert_eq!(world.posted(), [GOES_ON]);
    world.see(|chats| chats.parked.clear());
    let third = world.start().await;
    world.answers(2).await;
    third.stop().await;
    assert_eq!(world.posted(), [GOES_ON, WHEN_TOLD]);
    let store = durable_store(world.directory.path());
    assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
}

#[tokio::test]
async fn a_missed_stop_prevents_a_resumed_answer_from_following() {
    resumed_tag(Invitation::Answer).await;
}

#[tokio::test]
async fn a_missed_stop_prevents_a_resumed_follow_stay() {
    dekopon_test_support::supply_worker();
    resumed_tag(Invitation::ResumedStay).await;
}

#[tokio::test]
async fn a_missed_stop_ends_the_first_follow_requested_before_the_cut() {
    resumed_tag(Invitation::FirstStay).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Invitation {
    Answer,
    ResumedStay,
    FirstStay,
}

#[tokio::test]
async fn a_colleagues_live_stop_during_startup_ends_only_the_follow() {
    resumed_tag_with_stops(Invitation::Answer, &[Some(StopDelivery::Live)]).await;
}

async fn resumed_tag(invitation: Invitation) {
    resumed_tag_with_stops(invitation, &[None, Some(StopDelivery::Missed)]).await;
}

async fn resumed_tag_with_stops(invitation: Invitation, stops: &[Option<StopDelivery>]) {
    let stay = invitation == Invitation::ResumedStay;
    for (channel, read) in [
        (ROOM, "conversations.history"),
        (CHANNEL, "conversations.replies"),
    ] {
        for &delivery in stops {
            let stopped = delivery.is_some();
            let world = World::new().await;
            let first = world.begin(End::Kill).await;
            let (root, mut posts) = match invitation {
                Invitation::FirstStay => {
                    world.see(|chats| chats.scripted.push_back(script_call("follow stay")));
                    (None, Vec::new())
                }
                Invitation::Answer | Invitation::ResumedStay => {
                    (Some(world.followed(channel).await), vec!["answer 1"])
                }
            };
            world.see(|chats| chats.parked.insert(("model", "")));
            let tag = said(
                channel,
                root.as_deref(),
                ASKER,
                "<@U0BOTBOT> file the notes",
            );
            let thread = Some(root.as_deref().unwrap_or_else(|| ts(&tag)));
            world.say(&tag);
            world
                .until("the tagged request reaches the model", |world| {
                    world.asked().len() == 2
                })
                .await;
            first.end().await;
            assert_eq!(world.posted(), posts);
            if invitation == Invitation::FirstStay {
                assert!(world.written().contains(r#""follow":"#));
                let store = durable_store(world.directory.path());
                assert!(store.restore(SystemTime::now()).unwrap().follows.is_empty());
            }
            let anchor: crate::store::AnchorRow =
                serde_json::from_value(world.lines()[0]["turn"]["anchor"].clone()).unwrap();
            let key = crate::routes::follow_key(
                anchor.transport.as_str(),
                &anchor.agent,
                &anchor.conversation,
            );

            let stop = said(channel, thread, COLLEAGUE, "stop");
            let (second, table) = world
                .resume_while_reading(channel, read, stay, delivery.map(|how| (how, &stop)))
                .await;
            in_order(&world.shown(), &["file the notes", GO_ON]);
            world.see(|chats| chats.parked.remove(&(read, channel)));
            world.dispatched_while_parked(1).await;
            if stopped {
                world.wait_for_stop_commit().await;
                table.wait_for_group_stop(&key).await;
                assert!(table.invited(&key).is_none(), "{channel}");
            }
            posts.push(GOES_ON);
            assert_eq!(world.posted(), posts);
            world.see(|chats| chats.parked.clear());
            posts.push("Filed.");
            world.answers(posts.len()).await;
            assert_eq!(world.posted(), posts);
            if stay {
                assert_eq!(world.shown().contains("not following this chat"), stopped);
            }
            if !stopped {
                let operation = if stay { "invited" } else { "refreshed" };
                assert_eq!(
                    world
                        .logs
                        .events_where(
                            "dekopon_gatewayd",
                            &[("audit.event", "gateway.follow"), ("operation", operation)]
                        )
                        .len(),
                    1
                );
            }
            assert_eq!(table.invited(&key).is_none(), stopped, "{channel}");
            drop(table);
            if stopped {
                let chatter = said(channel, thread, THIRD, "the release is ready");
                world.say(&chatter);
                world.acknowledged(&chatter).await;
                world.settled().await;
                world.assert_answers(posts.len());
                assert_eq!(world.asked().len(), 3 + usize::from(stay));
            }
            second.stop().await;
            let store = durable_store(world.directory.path());
            assert_eq!(
                store.restore(SystemTime::now()).unwrap().follows.len(),
                usize::from(!stopped)
            );
            drop(store);
            if stopped {
                let third = world.start().await;
                world.caught_up(2).await;
                world.say(&said(channel, thread, THIRD, "<@U0BOTBOT> watch again"));
                world.answers(posts.len() + 1).await;
                third.stop().await;
                let store = durable_store(world.directory.path());
                assert_eq!(store.restore(SystemTime::now()).unwrap().follows.len(), 1);
            }
        }
    }
}

impl World {
    async fn resume_while_reading(
        &self,
        channel: &'static str,
        read: &'static str,
        stay: bool,
        stop: Option<(StopDelivery, &Value)>,
    ) -> (Running, Arc<crate::follow::FollowTable>) {
        self.see(|chats| {
            chats.parked.insert(("scripted", ""));
            if stay {
                chats.scripted.push_back(script_call("follow stay"));
            }
            chats.scripted.push_back(answer("Filed."));
        });
        let (second, table) = self.hold_history(channel, read, stop).await;
        assert_eq!(table.active_invitations(SystemTime::now()).len(), 1);
        self.until("the model resumes before Slack returns history", |world| {
            world.asked().len() == 3
        })
        .await;
        (second, table)
    }

    async fn restart_without_follow(&self) -> Running {
        let pause = Arc::new(ResumePause::default());
        let third = self.boot_with_pause(Duration::ZERO, Some(Arc::clone(&pause)));
        pause.release.notify_one();
        self.caught_up(2).await;
        let table = pause.follows.get().unwrap().upgrade().unwrap();
        assert!(table.active_invitations(SystemTime::now()).is_empty());
        third
    }

    async fn hold_history(
        &self,
        channel: &'static str,
        read: &'static str,
        stop: Option<(StopDelivery, &Value)>,
    ) -> (Running, Arc<crate::follow::FollowTable>) {
        if let Some((StopDelivery::Missed, message)) = stop {
            self.post(message);
        }
        self.see(|chats| {
            chats.calls.clear();
            chats.parked.insert((read, channel));
        });
        let pause = Arc::new(ResumePause::default());
        let second = self.boot_with_pause(Duration::ZERO, Some(Arc::clone(&pause)));
        self.until("the opened socket starts catch-up", |world| {
            world.see(|chats| {
                chats
                    .calls
                    .iter()
                    .any(|(method, query)| method == read && query["channel"] == channel)
            })
        })
        .await;
        if let Some((StopDelivery::Live, message)) = stop {
            self.deliver(message);
            self.acknowledged(message).await;
        }
        let table = pause.follows.get().unwrap().upgrade().unwrap();
        pause.release.notify_one();
        (second, table)
    }
}
