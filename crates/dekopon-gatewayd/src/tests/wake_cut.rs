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
    open_with(directory, models, Vec::new())
}

fn open_with(
    directory: tempfile::TempDir,
    models: Arc<dyn ModelFactory>,
    scripted: Vec<(&'static str, ResponseEnvelope)>,
) -> Room {
    // A socket that a stopped gateway's broker still holds.
    let socket = directory.path().join("broker.sock");
    if socket.exists() {
        fs::remove_file(&socket).unwrap();
    }
    let broker = broker_back(directory.path(), scripted);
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
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

const BUILD: &str = "{ echo built-$((20 + 3)); sleep 600; }";
const CHECK: &str = "check the build";

#[derive(Clone, Copy)]
enum ReportIn {
    Alone,
    Continued,
    Reminder,
}

async fn cut_build(in_turn: ReportIn, script: &str) -> tempfile::TempDir {
    let sent = match in_turn {
        ReportIn::Reminder => Vec::new(),
        ReportIn::Alone | ReportIn::Continued => vec![wakes::slack_message("build")],
    };
    let working = Working::scripted(
        script,
        |room| {
            if let ReportIn::Reminder = in_turn {
                once(&room.store, anchor(), CHECK, Room::past());
            }
        },
        sent,
    )
    .await;
    working
        .room
        .until(|| {
            running(working.room.directory.path())
                .iter()
                .any(|file| file.contains("built-23"))
        })
        .await;
    if let ReportIn::Alone = in_turn {
        working.model.release();
        working.room.posted_once_and_settled(&["unread"]).await;
        working.serving.stop_past_its_grace().await;
        return working.room.into_directory();
    }
    working.end(End::Kill).await.0
}

struct KillAfterPost {
    from: PathBuf,
    to: PathBuf,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for KillAfterPost {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "dekopon_gatewayd::audit"
            && event.metadata().fields().field("outcome").is_some()
            && !self.to.join("running").exists()
            && running(&self.from)
                .iter()
                .any(|file| file.contains(r#""over":{"delivered":true"#))
        {
            copy(&self.from, &self.to);
        }
    }
}

async fn unread_report(in_turn: ReportIn, how: End) {
    use crate::session::{
        MODEL_AUTHENTICATION_REPLY, MODEL_DEADLINE_REPLY, MODEL_PROVIDER_REPLY,
        MODEL_RATE_LIMITED_REPLY,
    };
    use dekopon_model::error::{AuthError, ProviderFailure, RateLimitError};
    use tracing_subscriber::prelude::*;

    let directory = cut_build(in_turn, &format!("{BUILD} &")).await;
    let (failure, line) = match (in_turn, how) {
        (ReportIn::Alone, End::Kill) => (
            InferenceError::RateLimited(RateLimitError(ProviderFailure::new(429, "busy"))),
            MODEL_RATE_LIMITED_REPLY,
        ),
        (ReportIn::Alone, End::Stop) => (InferenceError::DeadlineExceeded, MODEL_DEADLINE_REPLY),
        (ReportIn::Continued, _) => (
            InferenceError::Authentication(AuthError::Provider(ProviderFailure::new(401, "login"))),
            MODEL_AUTHENTICATION_REPLY,
        ),
        (ReportIn::Reminder, _) => (
            InferenceError::Provider(ProviderFailure::new(503, "down")),
            MODEL_PROVIDER_REPLY,
        ),
    };
    let models = ModelScript::results([Err(failure)]);
    let mut room = open(directory, Arc::new(Arc::clone(&models)));
    let killed = temporary();
    let snapshot = KillAfterPost {
        from: room.directory.path().to_owned(),
        to: killed.path().to_owned(),
    };
    let guard = matches!(how, End::Kill)
        .then(|| tracing::subscriber::set_default(tracing_subscriber::registry().with(snapshot)));
    let serving = room.serve().await;
    room.until(|| room.chat.posted().iter().any(|post| post.contains(line)))
        .await;
    let prompt = text(&models.prompt(0));
    assert!(prompt.contains("job 1, cut after"), "{prompt}");
    match in_turn {
        ReportIn::Alone => {}
        ReportIn::Continued => assert!(prompt.contains("go on with the request above"), "{prompt}"),
        ReportIn::Reminder => assert!(prompt.contains("is due again"), "{prompt}"),
    }
    match how {
        End::Kill => room.until(|| killed.path().join("running").exists()).await,
        End::Stop => {
            room.until(|| room.owed_jobs() == 0 || models.requests() >= 3)
                .await
        }
    }
    serving.stop().await;
    drop(guard);
    let posts = room.chat.posted();
    assert_eq!(
        posts
            .iter()
            .filter(|post| post.contains("Stopped:"))
            .count(),
        1,
        "{posts:?}"
    );
    let directory = match how {
        End::Kill => killed,
        End::Stop => room.into_directory(),
    };
    assert!(directory.path().join("running/job-1.jsonl").exists());
    let (last, post) = match how {
        End::Kill => (Err(InferenceError::DeadlineExceeded), MODEL_DEADLINE_REPLY),
        End::Stop => (Ok(answer("checked")), "checked"),
    };
    let models = ModelScript::results([
        Err(InferenceError::DeadlineExceeded),
        Ok(script_call("jobs --result 1")),
        last,
    ]);
    let mut room = open(directory, Arc::new(Arc::clone(&models)));
    let serving = room.serve().await;
    room.posted_once_and_settled(&[post]).await;
    assert_eq!(models.requests(), 3);
    let offered = models.prompt(1).pop().unwrap().1;
    assert!(offered.contains("job 1, cut after"), "{offered}");
    let result = tool_message(&models, 2);
    let result: Value = serde_json::from_str(result.lines().next().unwrap()).unwrap();
    assert_eq!(result["script"], BUILD);
    assert!(result["output"].as_str().unwrap().starts_with("built-23"));
    room.until(|| room.owed_jobs() == 0).await;
    serving.stop().await;
}

#[tokio::test]
async fn a_failed_first_request_keeps_the_job_report() {
    for turn in [ReportIn::Alone, ReportIn::Continued, ReportIn::Reminder] {
        unread_report(turn, End::Stop).await;
    }
}

#[tokio::test]
async fn a_kill_after_posting_the_failure_keeps_the_job_report() {
    for turn in [ReportIn::Alone, ReportIn::Continued, ReportIn::Reminder] {
        unread_report(turn, End::Kill).await;
    }
}

async fn waiting_build(script: &str) -> (Room, Serving, Arc<ModelScript>) {
    let directory = cut_build(ReportIn::Reminder, script).await;
    let models =
        ModelScript::results([budget::spent(), Ok(answer("checked")), Ok(answer("twice"))]);
    let mut room = open(directory, Arc::new(Arc::clone(&models)));
    let serving = room.serve().await;
    room.until(|| {
        room.store
            .next_at()
            .is_some_and(|at| at > SystemTime::now())
    })
    .await;
    assert_eq!(room.chat.posted(), [budget::waiting_reminder(CHECK)]);
    assert!(text(&models.prompt(0)).contains("job 1, cut after"));
    (room, serving, models)
}

#[tokio::test]
async fn a_restart_during_the_budget_wait_keeps_the_cut_reminder_and_job_together() {
    let (room, serving, models) = waiting_build(&format!("{BUILD} &")).await;
    serving.stop().await;
    assert_eq!(models.requests(), 1);
    let mut room = open(room.into_directory(), Arc::new(Arc::clone(&models)));
    let serving = room.serve().await;
    room.posted_once_and_settled(&["checked"]).await;
    assert_eq!(models.requests(), 2);
    in_order(
        &text(&models.prompt(1)),
        &["is due again", CHECK, "job 1, cut after"],
    );
    room.until(|| room.owed_jobs() == 0).await;
    serving.stop().await;
}

#[tokio::test]
async fn stop_during_the_budget_wait_leaves_the_cut_reminder_alone() {
    let (room, serving, models) = waiting_build(&format!("{BUILD} &")).await;
    serving.stop_work_of(&wakes::slack_message("stop")).await;
    room.until(|| room.owed_jobs() == 0).await;
    room.posted_once_and_settled(&[&budget::waiting_reminder(CHECK), HALTED, "checked"])
        .await;
    let prompt = models.prompt(1).pop().unwrap().1;
    assert!(
        prompt.contains("is due again") && !prompt.contains("job 1"),
        "{prompt}"
    );
    assert_eq!(models.requests(), 2);
    serving.stop().await;
}

#[tokio::test]
async fn the_cut_reminder_omits_each_job_collected_during_the_budget_wait() {
    for count in [1, 2] {
        let (room, serving, models) = waiting_build(&format!("{BUILD} & sleep 600 &")).await;
        assert!(text(&models.prompt(0)).contains("job 2, cut after"));
        let owner = crate::jobs::JobOwner::of(&wakes::slack_message("build"));
        for id in 1..=count {
            let waited = room
                .runner
                .jobs
                .wait(&owner, &[dekopon_process::JobId::new(id)], &|| true);
            assert!(waited[0].is_ok());
        }
        room.posted_once_and_settled(&[&budget::waiting_reminder(CHECK), "checked"])
            .await;
        assert_eq!(models.requests(), 2);
        let prompt = models.prompt(1).pop().unwrap().1;
        assert!(
            prompt.contains("is due again") && !prompt.contains("job 1"),
            "{prompt}"
        );
        assert_eq!(prompt.contains("job 2, cut after"), count == 1, "{prompt}");
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

#[tokio::test]
async fn an_earlier_job_failure_does_not_silence_a_new_request_or_reminder() {
    use crate::session::MODEL_DEADLINE_REPLY;
    use std::io::Write as _;

    for turn in [ReportIn::Continued, ReportIn::Reminder] {
        let directory = cut_build(turn, &format!("{BUILD} &")).await;
        let mut job = fs::OpenOptions::new()
            .append(true)
            .open(directory.path().join("running/job-1.jsonl"))
            .unwrap();
        writeln!(job, r#""FailurePosted""#).unwrap();
        let models = ModelScript::results([
            Err(InferenceError::DeadlineExceeded),
            Err(InferenceError::DeadlineExceeded),
            Ok(answer("checked")),
        ]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        let serving = room.serve().await;
        room.until(|| room.owed_jobs() == 0 && models.requests() >= 3)
            .await;
        serving.stop().await;
        let prompt = text(&models.prompt(0));
        assert!(prompt.contains("job 1, cut after"), "{prompt}");
        let posts = room.chat.posted();
        assert_eq!(posts.last().unwrap(), "checked");
        assert_eq!(
            posts
                .iter()
                .filter(|line| line.contains(MODEL_DEADLINE_REPLY))
                .count(),
            1,
            "{posts:?}"
        );
        if let ReportIn::Reminder = turn {
            assert!(posts[0].contains(CHECK));
        }
    }
}

#[tokio::test]
async fn an_oversized_parent_leaves_its_job_for_a_smaller_request() {
    use dekopon_model_token_governor::Retry;
    use tracing_subscriber::prelude::*;

    for turn in [ReportIn::Continued, ReportIn::Reminder] {
        let directory = cut_build(turn, &format!("{BUILD} &")).await;
        let models = ModelScript::results([budget::refused(Retry::Never), Ok(answer("checked"))]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        let killed = temporary();
        let snapshot = KillAfterPost {
            from: room.directory.path().to_owned(),
            to: killed.path().to_owned(),
        };
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(snapshot));
        let serving = room.serve().await;
        room.until(|| models.requests() > 0 && room.owed_jobs() == 0)
            .await;
        serving.stop().await;
        drop(guard);
        assert!(text(&models.prompt(0)).contains("job 1, cut after"));
        assert_eq!(models.requests(), 2, "{:?}", room.chat.posted());
        assert_eq!(room.chat.posted().last().unwrap(), "checked");
        assert!(wakes::stored_wakes(&room.store).is_empty());
        let again = ModelScript::new([answer("checked")]);
        let mut room = open(killed, Arc::new(Arc::clone(&again)));
        let serving = room.serve().await;
        room.posted_once_and_settled(&["checked"]).await;
        serving.stop().await;
        for mut prompt in [models.prompt(1), again.prompt(0)] {
            let offered = prompt.pop().unwrap().1;
            assert!(offered.contains("job 1, cut after"), "{offered}");
            assert!(
                !offered.contains("is due again") && !offered.contains("go on with the request"),
                "{offered}"
            );
        }
    }
}

#[tokio::test]
async fn a_route_timeout_posts_once_for_an_unread_job_across_restarts() {
    use crate::session::WALL_CLOCK_REPLY;

    for turn in [ReportIn::Alone, ReportIn::Continued, ReportIn::Reminder] {
        let mut directory = cut_build(turn, &format!("{BUILD} &")).await;
        for expected in [1, 0] {
            let model = InterruptibleModel::new([answer("checked")]);
            let mut room = open(directory, Arc::new(Arc::clone(&model)));
            room.document["routes"][0]["limits"] = json!({"maxDurationMs": 2000});
            let serving = room.serve().await;
            model.wait_until_entered().await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3)).await;
            wait_until(|| model.interrupted.load(Ordering::SeqCst) == 1).await;
            tokio::time::resume();
            if expected == 1 {
                serving.stop().await;
                assert!(room.directory.path().join("running/job-1.jsonl").exists());
            } else {
                room.until(|| !room.chat.posted().is_empty()).await;
                serving.stop().await;
                assert_eq!(room.chat.posted(), ["checked"]);
                assert_eq!(model.requests(), 2);
            }
            assert!(text(&model.prompt(0)).contains("job 1, cut after"));
            let posts = room.chat.posted();
            assert_eq!(
                posts
                    .iter()
                    .filter(|line| line.contains(WALL_CLOCK_REPLY))
                    .count(),
                expected,
                "{posts:?}"
            );
            directory = room.into_directory();
        }
    }
}

#[tokio::test]
async fn cancelling_the_waiting_reminder_releases_its_job() {
    let (room, serving, models) = waiting_build(&format!("{BUILD} &")).await;
    room.store.cancel_for(&anchor(), None, WakeId(1)).unwrap();
    assert!(room.store.next_at().is_some());
    room.posted_once_and_settled(&[&budget::waiting_reminder(CHECK), "checked"])
        .await;
    let offered = models.prompt(1).pop().unwrap().1;
    assert!(
        offered.contains("job 1, cut after") && !offered.contains(CHECK),
        "{offered}"
    );
    room.until(|| room.owed_jobs() == 0).await;
    serving.stop().await;
}

#[tokio::test]
async fn denying_only_the_reminder_leaves_its_job_for_an_authorized_turn() {
    let directory = cut_build(ReportIn::Reminder, &format!("{BUILD} &")).await;
    let denied = ResponseEnvelope::invocation(
        record_result(InvocationOutcome::Denied, Some("not granted")),
        vec![],
        vec![],
        vec![],
    );
    let models = ModelScript::new([answer("checked")]);
    let mut room = open_with(
        directory,
        Arc::new(Arc::clone(&models)),
        vec![(crate::wake::DELIVER_WAKE_CAPABILITY, denied)],
    );
    let serving = room.serve().await;
    room.posted_once_and_settled(&["checked"]).await;
    let offered = models.prompt(0).pop().unwrap().1;
    assert!(
        offered.contains("job 1, cut after") && !offered.contains(CHECK),
        "{offered}"
    );
    room.until(|| room.owed_jobs() == 0).await;
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}
