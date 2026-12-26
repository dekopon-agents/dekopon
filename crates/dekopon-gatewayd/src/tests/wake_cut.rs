use super::*;
use crate::session::PickUp;

const NOTE: &str =
    "and cut it here, before you answered. Nothing was run again, and your files are still there.]";
const FILED: &str = "echo filed-ticket-$((10 + 2))";

#[derive(Clone, Copy, Debug)]
enum End {
    Kill,
    Stop,
}

// What a kill leaves on the disk.
fn copy(from: &Path, to: &Path) {
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let (kind, to) = (entry.file_type().unwrap(), to.join(entry.file_name()));
        if kind.is_dir() {
            fs::create_dir(&to).unwrap();
            fs::set_permissions(&to, entry.metadata().unwrap().permissions()).unwrap();
            copy(&entry.path(), &to);
        } else if kind.is_file() {
            fs::copy(entry.path(), &to).unwrap();
        }
    }
}

fn open(directory: tempfile::TempDir, models: Arc<dyn ModelFactory>) -> Room {
    // A socket that a stopped gateway's broker still holds.
    let socket = directory.path().join("broker.sock");
    if socket.exists() {
        fs::remove_file(&socket).unwrap();
    }
    let broker = broker_back(directory.path(), Vec::new());
    let mut room = Room::new(directory, broker, models, (4, 16));
    room.document["routes"][0]["memory"] = json!({"mode": "persistent", "summaries": "off"});
    room.remembers();
    let running = crate::session::Folder::beside(&room.directory.path().join("state.sqlite"));
    Arc::get_mut(&mut room.runner).unwrap().running = running;
    room
}

fn running(directory: &Path) -> Vec<String> {
    fs::read_dir(directory.join("running"))
        .unwrap()
        .map(|entry| fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect()
}

// A turn whose first command ran and whose second model call was open when the gateway ended.
struct Working {
    room: Room,
    serving: Serving,
    model: Arc<InterruptibleModel>,
}

impl Working {
    async fn on(prepare: impl FnOnce(&mut Room), sent: Vec<InboundMessage>) -> Self {
        Self::scripted(FILED, prepare, sent).await
    }

    async fn scripted(
        script: &str,
        prepare: impl FnOnce(&mut Room),
        sent: Vec<InboundMessage>,
    ) -> Self {
        let model = InterruptibleModel::at_request([script_call(script), answer("unread")], 2);
        let mut room = open(temporary(), Arc::new(Arc::clone(&model)));
        prepare(&mut room);
        let serving = room.serve().await;
        for message in sent {
            serving.send(message).await;
        }
        model.wait_until_entered().await;
        Self {
            room,
            serving,
            model,
        }
    }

    async fn end(self, how: End) -> (tempfile::TempDir, Vec<String>) {
        let killed = temporary();
        if let End::Kill = how {
            copy(self.room.directory.path(), killed.path());
        }
        self.serving.stop_past_its_grace().await;
        assert_eq!(self.model.interrupted.load(Ordering::SeqCst), 1);
        let posted = self.room.chat.posted();
        match how {
            End::Kill => (killed, Vec::new()),
            End::Stop => (self.room.into_directory(), posted),
        }
    }
}

fn text(prompt: &[(String, String)]) -> String {
    prompt
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn in_order(text: &str, lines: &[&str]) {
    let mut from = 0;
    for line in lines {
        let at = text[from..]
            .find(line)
            .unwrap_or_else(|| panic!("{line} is missing or out of order in {text}"));
        from += at + line.len();
    }
}

#[tokio::test]
async fn a_cut_reminder_starts_again_by_its_own_row_and_finds_its_first_run() {
    for how in [End::Kill, End::Stop] {
        let working = Working::on(
            |room| {
                once(
                    &room.store,
                    anchor(),
                    "file the weekly ticket",
                    Room::past(),
                );
            },
            Vec::new(),
        )
        .await;
        let (directory, posted) = working.end(how).await;
        assert!(posted.is_empty(), "{posted:?}");
        let models = ModelScript::new([answer("already filed")]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        let serving = room.serve().await;
        room.posted_once_and_settled(&["already filed"]).await;
        assert_eq!(models.requests(), 1);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        in_order(
            &text(&models.prompt(0)),
            &[
                "file the weekly ticket",
                "filed-ticket-12",
                NOTE,
                "[gateway: wake 1 is due again: a restart cut its run above. Check what that did before you repeat any of it. Your note from when it was scheduled:]\nfile the weekly ticket",
            ],
        );
        serving.stop().await;
        assert!(running(room.directory.path()).is_empty());
    }
}

#[tokio::test]
async fn a_cut_turn_of_a_pull_requests_news_starts_again_by_its_own_row() {
    for how in [End::Kill, End::Stop] {
        let working = Working::on(
            |room| {
                let now = SystemTime::now();
                let anchor = channel_anchor();
                subscriptions::follow(&room.store, anchor, now);
                room.store
                    .hear(&subscriptions::finished(1, 1), now)
                    .unwrap();
            },
            Vec::new(),
        )
        .await;
        let (directory, posted) = working.end(how).await;
        assert!(posted.is_empty(), "{posted:?}");
        let models = ModelScript::new([answer("it failed on lint")]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        tokio::time::sleep(SOON * 3).await;
        assert_eq!(room.chat.posted(), ["it failed on lint"]);
        assert_eq!(models.requests(), 1);
        in_order(
            &text(&models.prompt(0)),
            &[
                "filed-ticket-12",
                NOTE,
                "[gateway: there is news of acme/widget#17, which you follow. A restart cut the run above that this news had started. Check what that did before you repeat any of it. Your note from then:]",
                "say how it went",
                "#1 finished",
            ],
        );
        serving.stop().await;
    }
}

#[tokio::test]
async fn a_cut_github_event_goes_on_with_its_finished_steps_and_nothing_is_posted() {
    let event = || {
        let mut inbound = wakes::github_message();
        inbound.transport = "dev".to_owned();
        inbound.addressed = Some(true);
        inbound.message_id = MessageId::Github(Box::new(dekopon_core::github::GithubBatch::new(
            serde_json::from_value(json!({
                "delivery": "delivery-1", "event": "issues",
                "repository": {"id": 10, "fullName": "owner/repo"},
                "actor": {"id": 1}, "kind": "none", "authorSet": {"actorLogin": "author"}
            }))
            .unwrap(),
        )));
        inbound
    };
    let routed = |room: &mut Room| {
        room.document["transports"][0] = json!({"kind": "githubWebhook", "name": "dev",
            "bind": "127.0.0.1:9080", "secretEnv": "PATH"});
        room.document["routes"][0]["conversation"] =
            json!({"kind": ["channel"], "container": "owner", "ids": ["owner.repo"]});
        room.document["routes"][0]["githubEvents"] = json!(["issues"]);
        room.document["routes"][0]["memory"] = json!({"mode": "oneShot"});
    };
    for how in [End::Kill, End::Stop] {
        let working = Working::on(routed, vec![event()]).await;
        let (directory, posted) = working.end(how).await;
        assert!(posted.is_empty(), "{posted:?}");
        let models = ModelScript::new([answer("reviewed")]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        routed(&mut room);
        let serving = room.serve().await;
        room.until(|| models.requests() == 1).await;
        in_order(
            &text(&models.prompt(0)),
            &[
                "delivery-1",
                "filed-ticket-12",
                NOTE,
                "[gateway: go on with the request above.]",
            ],
        );
        room.until(|| running(room.directory.path()).is_empty())
            .await;
        serving.stop().await;
        assert_eq!(models.requests(), 1);
        let posted = room.chat.posted();
        assert!(
            posted.iter().all(|post| !post.contains("restart")),
            "{posted:?}"
        );
    }
}

#[tokio::test]
async fn a_subagents_question_cut_by_a_restart_is_told_only_to_the_person_who_wrote_into_it() {
    for person_wrote in [false, true] {
        let first = wakes::slack_message("start the job");
        let question = Anchor::for_job(&first, &journal_route())
            .unwrap()
            .question_inbound(
                dekopon_process::SubagentId::new(dekopon_process::JobId::new(3), 1),
                "which release?".to_owned(),
                None,
                None,
                dekopon_process::CancelSignal::never(),
            );
        let turns = [script_call(FILED), script_call("sleep 60")];
        let model = InterruptibleModel::at_request(turns, 2);
        let mut room = open(temporary(), Arc::new(Arc::clone(&model)));
        room.document["routes"][0]["steering"] = json!("abort");
        let serving = room.serve().await;
        serving.send(question).await;
        model.wait_until_entered().await;
        if person_wrote {
            let mut line = wakes::slack_message("the second one");
            line.message_id = MessageId::Native("a-line".to_owned());
            serving.send(line).await;
            room.until(|| running(room.directory.path())[0].contains("the second one"))
                .await;
        }
        serving.stop_past_its_grace().await;
        let told: &[&str] = if person_wrote {
            &[PickUp::WhenTold.line()]
        } else {
            &[]
        };
        assert_eq!(room.chat.posted(), told);

        let models = ModelScript::new([answer("the second release it is")]);
        let mut next = open(room.into_directory(), Arc::new(Arc::clone(&models)));
        let serving = next.serve().await;
        tokio::time::sleep(SOON * 3).await;
        assert!(next.chat.posted().is_empty());
        assert_eq!(models.requests(), 0);
        serving.send(wakes::slack_message("go on")).await;
        next.posted_once_and_settled(&["the second release it is"])
            .await;
        in_order(
            &text(&models.prompt(0)),
            &["which release?", "filed-ticket-12", NOTE, "go on"],
        );
        serving.stop().await;
    }
}

#[tokio::test]
async fn a_cut_reminder_and_its_job_share_one_replay_and_one_answer() {
    for how in [End::Kill, End::Stop] {
        let working = Working::scripted(
            "sleep 600 &",
            |room| {
                once(&room.store, anchor(), "check the build", Room::past());
            },
            Vec::new(),
        )
        .await;
        assert_eq!(working.room.owed_jobs(), 1);
        let (directory, _) = working.end(how).await;
        let wait = match how {
            End::Kill => None,
            End::Stop => Some(budget::spent()),
        };
        let request = usize::from(wait.is_some());
        let models = ModelScript::results(
            wait.into_iter()
                .chain([Ok(answer("checked")), Ok(answer("twice"))]),
        );
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        let serving = room.serve().await;
        let line = budget::waiting_reminder("check the build");
        let expected = match how {
            End::Kill => vec!["checked"],
            End::Stop => vec![line.as_str(), "checked"],
        };
        room.posted_once_and_settled(&expected).await;
        assert_eq!(models.requests(), request + 1);
        in_order(
            &text(&models.prompt(request)),
            &[
                "check the build",
                NOTE,
                "wake 1 is due again",
                "job 1, cut after",
            ],
        );
        assert!(wakes::stored_wakes(&room.store).is_empty());
        assert_eq!(room.owed_jobs(), 0);
        serving.stop().await;
    }
}
