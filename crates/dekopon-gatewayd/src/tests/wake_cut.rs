use super::*;
use crate::session::PickUp;

const NOTE: &str =
    "and cut it here, before you answered. Nothing was run again, and your files are still there.";
const FILED: &str = "echo filed-ticket-$((10 + 2))";

#[derive(Clone, Copy, Debug)]
enum End {
    Kill,
    Stop,
}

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
    let socket = directory.path().join("broker.sock");
    if socket.exists() {
        fs::remove_file(&socket).unwrap();
    }
    let broker = broker_back(directory.path(), scripted);
    let mut room = Room::new(directory, broker, models, (4, 16));
    room.document["routes"]["/slack/dev"]["memory"] =
        json!({"mode": "persistent", "summaries": "off"});
    room.remembers();
    let running = crate::session::Folder::new(Some(Arc::clone(&room.durable)));
    Arc::get_mut(&mut room.runner).unwrap().running = running;
    room
}

fn running(directory: &Path) -> Vec<String> {
    running_rows(directory).into_values().collect()
}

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
async fn a_restored_ended_job_points_to_its_saved_output_before_a_rerun() {
    let notice = jobs_e2e::notice_for(&wakes::slack_message("start it"), 3);
    let working = Working::on(
        |room| {
            let row = JobRow {
                phase: crate::store::JobPhase::Ended,
                script_head: "echo done".into(),
                ..job(&anchor(), 3, crate::store::millis(SystemTime::now()))
            };
            room.durable
                .commit(vec![(anchor().key(), Change::JobStarted(row))])
                .unwrap();
        },
        vec![notice],
    )
    .await;
    let (directory, _) = working.end(End::Kill).await;
    let models = ModelScript::new([answer("already done")]);
    let mut room = open(directory, Arc::new(Arc::clone(&models)));
    let serving = room.serve().await;
    room.posted_once_and_settled(&["already done"]).await;
    let prompt = text(&models.prompt(0));
    in_order(
        &prompt,
        &[
            "echo done\ndone",
            "[gateway: job 3 ended, but the gateway restarted before it could tell you — its output may be in the messages above (otherwise it's lost), so check before running it again.]",
        ],
    );
    assert!(!prompt.contains("gone"), "{prompt}");
    serving.stop().await;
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
async fn a_disabled_boot_settles_recorded_success_and_warns_about_interrupted_work_on_reload() {
    for delivered in [true, false] {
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
        let (killed, _) = working.end(End::Kill).await;
        if delivered {
            let store = acquire(&killed.path().join("state.sqlite")).store;
            let names = store.names("turn-*.jsonl");
            assert_eq!(names.len(), 1);
            store.running(names[0].clone()).append(&json!({
                "over": {"delivered": true, "said": "filed"}
            }));
        }
        let directory = temporary();
        fs::rename(killed.path(), directory.path().join("state")).unwrap();
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::new([answer("already filed")]);
        let (room, gateway) = agent_change::with_settings(directory, broker, &models, false).await;
        let serving = Serving::serve(gateway, std::future::pending());
        let (capture, _guard) = capture_spans();
        serving.send(wakes::slack_message("here")).await;
        let rows = wakes::stored_wakes(&room.store);
        if delivered {
            assert!(rows.is_empty());
        } else {
            assert_eq!(rows[0]["pending"]["cut"], json!([]));
        }
        assert!(room.chat.posted().is_empty());
        assert_eq!(models.requests(), 0);
        agent_change::set_enabled(&room, true);
        wait_for_events(&capture, &[("message", "gateway.reload.applied")], 1).await;
        room.until(|| wakes::stored_wakes(&room.store).is_empty())
            .await;
        serving.stop().await;
        assert_eq!(models.requests(), usize::from(!delivered));
        if delivered {
            assert!(room.chat.posted().is_empty());
        } else {
            assert_eq!(room.chat.posted().len(), 1);
            in_order(
                &text(&models.prompt(0)),
                &[
                    "filed-ticket-12",
                    NOTE,
                    "Late reminder",
                    "wake 1 is due again",
                    "Check what that did before you repeat any of it.",
                ],
            );
        }
    }
}

fn watching(room: &Room) {
    let now = SystemTime::now();
    subscriptions::follow(&room.store, anchor(), now);
    room.store
        .hear(&subscriptions::finished(1, 1), now)
        .unwrap();
}

fn close_watch(room: &Room) {
    let closing = subscriptions::report(crate::pr_subscription::News::Closed { merged: true });
    room.store.hear(&closing, SystemTime::now()).unwrap();
}

#[tokio::test]
async fn a_cut_watch_turn_stays_only_in_history_and_a_remembered_run_wakes_nobody() {
    for how in [End::Kill, End::Stop] {
        for closed in [false, true] {
            let working = Working::on(
                |room| {
                    watching(room);
                    if closed {
                        close_watch(room);
                    }
                },
                Vec::new(),
            )
            .await;
            let rows = wakes::stored_wakes(&working.room.store);
            if closed {
                assert!(rows.is_empty());
            } else {
                assert!(rows[0].get("pending").is_none());
                assert_eq!(
                    rows[0]["kind"],
                    json!({
                        "type":"subscription", "target":{"repository":"acme/widget","number":17},
                        "lastHeardMs":rows[0]["kind"]["lastHeardMs"].as_u64().unwrap(),
                        "heard":[{"id":1, "attempt":1}]
                    })
                );
            }
            let (directory, posted) = working.end(how).await;
            assert!(posted.is_empty(), "{posted:?}");
            let models = ModelScript::new([answer("already filed")]);
            let mut room = open(directory, Arc::new(Arc::clone(&models)));
            room.store
                .hear(&subscriptions::finished(1, 1), SystemTime::now())
                .unwrap();
            let serving = room.serve().await;
            room.posted_once_and_settled(&[]).await;
            assert_eq!(models.requests(), 0);
            assert_eq!(wakes::stored_wakes(&room.store).is_empty(), closed);
            serving.send(wakes::slack_message("go on")).await;
            room.posted_once_and_settled(&["already filed"]).await;
            assert_eq!(models.requests(), 1);
            let prompt = text(&models.prompt(0));
            in_order(&prompt, &["#1 finished", "filed-ticket-12", NOTE, "go on"]);
            assert_eq!(prompt.contains("It was merged"), closed);
            serving.stop().await;
        }
    }
}

async fn cut_before_admission(
    first: crate::pr_subscription::PullRequestReport,
) -> (tempfile::TempDir, Working) {
    use dekopon_model_token_governor::{
        Budget, Ledger, MeterSpec, Metering, RowId, Tokens, UnixMillis,
    };
    let before = temporary();
    let working = Working::on(
        |room| {
            let now = SystemTime::now();
            let mut watch = subscriptions::request(
                subscriptions::subscription_target("acme/widget", 17),
                "say how it went".into(),
            );
            watch.comments = true;
            room.store
                .subscribe(anchor(), watch, now, subscriptions::FOLLOWED)
                .unwrap();
            room.store.quote(&subscriptions::visitor(7), now).unwrap();
            room.store.hear(&first, now).unwrap();
            let budget = Budget::new(
                "reviewer".parse().unwrap(),
                None,
                &[MeterSpec::Rolling {
                    limit: Tokens(200_000_000),
                    period: DAY,
                }],
                UnixMillis::now(),
            );
            let source = room.directory.path().to_owned();
            let killed = before.path().to_owned();
            let store = Arc::clone(&room.store);
            let calls = AtomicUsize::new(0);
            let metering =
                Metering::new(vec![budget], Metering::system_clock()).with_ledger(Ledger {
                    admitted: Box::new(move |_| {
                        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            copy(&source, &killed);
                            store
                                .hear(&subscriptions::finished(2, 1), SystemTime::now())
                                .unwrap();
                        }
                        Ok(RowId(1))
                    }),
                    reload: Box::new(|_| panic!("unexpected reload")),
                    settled: Box::new(|settlement| {
                        let _settled = settlement.finish();
                    }),
                });
            Arc::get_mut(&mut room.runner).unwrap().metering = Arc::new(metering);
        },
        Vec::new(),
    )
    .await;
    (before, working)
}

#[tokio::test]
async fn only_the_first_admission_consumes_the_frozen_news_and_only_a_cut_before_it_warns() {
    for (first, marker) in [
        (subscriptions::finished(1, 1), "#1 finished"),
        (subscriptions::comment(42, "alice"), "question-42"),
    ] {
        let (before, working) = cut_before_admission(first).await;
        let prompt = text(&working.model.prompt(0));
        let quote = "not registered here]\n\"ferry-7\"";
        assert_eq!(prompt.contains(quote), marker == "#1 finished", "{prompt}");
        assert!(prompt.contains(marker) && !prompt.contains("#2 finished"));
        let now = SystemTime::now();
        working
            .room
            .store
            .hear(&subscriptions::finished(3, 1), now)
            .unwrap();
        assert!(working.room.store.take_due(now).unwrap().fired.is_empty());
        let (after, _) = working.end(End::Kill).await;
        for (directory, saved) in [(before, false), (after, true)] {
            let models = ModelScript::new([answer("checked")]);
            let mut room = open(directory, Arc::new(Arc::clone(&models)));
            let serving = room.serve().await;
            room.posted_once_and_settled(&["checked"]).await;
            assert_eq!(models.requests(), 1);
            let prompt = models.prompt(0);
            let offered = &prompt.last().unwrap().1;
            assert_eq!(
                offered.contains("Check what that did before you repeat any of it."),
                !saved,
                "{offered}"
            );
            assert_eq!(offered.contains(marker), !saved);
            let private_writer = marker == "question-42" && !saved;
            assert_eq!(
                text(&prompt).matches(quote).count(),
                usize::from(!private_writer),
                "{prompt:?}"
            );
            assert_eq!(
                wakes::stored_wakes(&room.store)[0]["kind"]
                    .get("quotes")
                    .is_some(),
                private_writer
            );
            for run in ["#2 finished", "#3 finished"] {
                assert_eq!(
                    offered.matches(run).count(),
                    usize::from(saved),
                    "{offered}"
                );
            }
            assert!(
                wakes::stored_wakes(&room.store)[0]["kind"]
                    .get("news")
                    .is_none()
            );
            serving.stop().await;
        }
    }
}

#[tokio::test]
async fn a_cut_comment_leaves_the_subscribers_job_report_for_the_subscriber() {
    let (before, working) = cut_before_admission(subscriptions::comment(42, "alice")).await;
    working.end(End::Kill).await;
    let build = cut_build(ReportIn::Alone, &format!("{BUILD} &")).await;
    let job = "job-1.jsonl";
    put_running(
        &acquire(&before.path().join("state.sqlite")).store,
        job,
        &running_rows(build.path())[job],
    );

    let room = open(before, Arc::new(ModelScript::new([])));
    let mut row = wakes::stored_wakes(&room.store).remove(0);
    row["pending"]["cut"] = json!([1]);
    let paired = open(build, Arc::new(ModelScript::new([])));
    paired
        .durable
        .commit(vec![(
            anchor().key(),
            Change::PutWake(serde_json::from_value(row).unwrap()),
        )])
        .unwrap();

    for directory in [room.into_directory(), paired.into_directory()] {
        let models = ModelScript::new([
            answer("Writer."),
            script_call("jobs --result 1"),
            answer("Subscriber."),
        ]);
        let mut room = open(directory, Arc::new(Arc::clone(&models)));
        assert!(room.store.paired_jobs().is_empty());
        let serving = room.serve().await;
        room.until(|| models.requests() > 0).await;
        let writer = text(&models.prompt(0));
        assert!(
            writer.contains("question-42") && writer.contains("A restart cut the run"),
            "{writer}"
        );
        assert!(!writer.contains("job 1, cut after"), "{writer}");
        room.posted_once_and_settled(&["Writer.", "Subscriber."])
            .await;
        let subscriber = text(&models.prompt(1));
        assert!(subscriber.contains("job 1, cut after"), "{subscriber}");
        assert!(!subscriber.contains("question-42"), "{subscriber}");
        assert!(tool_message(&models, 2).contains("built-23"));
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

#[tokio::test]
async fn a_subscriber_cannot_steer_a_writers_watch_turn() {
    let model = InterruptibleModel::at_request(
        [script_call(FILED), answer("Writer."), answer("Subscriber.")],
        2,
    );
    let mut room = open(temporary(), Arc::new(Arc::clone(&model)));
    room.document["routes"]["/slack/dev"]["steering"] = json!("abort");
    let now = SystemTime::now();
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", 17),
        "note".into(),
    );
    watch.comments = true;
    room.store
        .subscribe(anchor(), watch, now, subscriptions::FOLLOWED)
        .unwrap();
    room.store
        .hear(&subscriptions::comment(42, "alice"), now)
        .unwrap();
    let serving = room.serve().await;
    model.wait_until_entered().await;
    let mut post = wakes::slack_message("subscriber-request");
    post.message_id = MessageId::Native("a-line".into());
    serving.send(post.clone()).await;
    room.until(|| serving.gate.has_waiting(&post)).await;
    model.release();
    room.posted_once_and_settled(&["Writer.", "Subscriber."])
        .await;
    serving.stop().await;
    assert_eq!(model.interrupted.load(Ordering::SeqCst), 0);
    assert!(text(&model.prompt(0)).contains("question-42"));
    assert!(!text(&model.prompt(1)).contains("subscriber-request"));
    assert!(text(&model.prompt(2)).contains("subscriber-request"));
}

#[tokio::test]
async fn a_watch_honors_requested_wakes_only_after_the_model_reads_its_owner() {
    use crate::config::Steering;

    const REQUEST: &str = "Follow acme/widget#42 too and remind me daily to review.";
    const ASKED: &str = "wake on https://github.com/acme/widget/pull/42 check --asked; wake every 1d review --asked";
    for (steering, setting) in [
        (Steering::Boundary, "boundary"),
        (Steering::Abort, "abort"),
        (Steering::Queue, "queue"),
    ] {
        let mut turns = match steering {
            Steering::Abort => vec![script_call(ASKED)],
            Steering::Boundary => vec![script_call(FILED), script_call(ASKED)],
            Steering::Queue => vec![script_call(FILED), script_call(ASKED), answer("Checked.")],
        };
        turns.push(script_call(&format!(
            "wake on https://github.com/acme/widget/pull/99 denied --asked; {ASKED}"
        )));
        turns.push(answer("Set."));
        let model = InterruptibleModel::at_request(turns, 2);
        let directory = temporary();
        let success = || ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]);
        let mut replies = listings(1, FIXTURE_WAKE_ACTIONS);
        replies.extend([success(), success(), success()]);
        if steering == Steering::Queue {
            replies.extend(listings(1, FIXTURE_WAKE_ACTIONS));
        }
        replies.extend([
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Denied, Some("policy-denied")),
                vec![],
                vec![],
                vec![],
            ),
            success(),
            success(),
        ]);
        let (broker, mut observed) = stub_broker(directory.path(), replies).await;
        let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (4, 16));
        room.remembers();
        room.document["routes"]["/slack/dev"]["steering"] = json!(setting);
        room.document["transports"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "kind":"githubWebhook", "name":"github", "bind":"127.0.0.1:9080", "secretEnv":"PATH"
            }));
        room.document["routes"]["/github/github/channel/widget"] = json!({"agent":"reviewer","id":"acme.widget","githubEvents":["workflow_run"],
                    "memory":{"mode":"oneShot"}
        });
        watching(&room);
        let serving = room.serve().await;
        model.wait_until_entered().await;
        let mut post = wakes::slack_message(REQUEST);
        post.message_id = MessageId::Native("a-line".into());
        serving.send(post.clone()).await;
        if steering != Steering::Abort {
            room.until(|| serving.gate.has_waiting(&post)).await;
            model.release();
        }
        let (expected, trigger): (&[&str], _) = match steering {
            Steering::Queue => (&["Checked.", "Set."], Trigger::Message),
            Steering::Boundary | Steering::Abort => (&["Set."], Trigger::Wake),
        };
        room.posted_once_and_settled(expected).await;
        serving.stop().await;

        let command = 2 + usize::from(steering == Steering::Queue);
        assert_eq!(model.requests(), command + 2);
        assert_eq!(
            model.interrupted.load(Ordering::SeqCst),
            usize::from(steering == Steering::Abort)
        );
        assert!(text(&model.prompt(0)).contains("#1 finished"));
        assert!(!text(&model.prompt(command - 1)).contains(REQUEST));
        let prompt = model.prompt(command);
        let (role, words) = prompt.last().unwrap();
        assert_eq!(role, "user");
        assert!(words.contains(REQUEST), "{words}");
        assert_eq!(
            words.contains("sent while you were working"),
            steering != Steering::Queue
        );
        let refused = text(&model.prompt(if steering == Steering::Abort { 1 } else { 2 }));
        assert_eq!(
            refused.matches("Ask in your reply and use --asked").count(),
            2,
            "{refused}"
        );
        let result = model.prompt(command + 1).pop().unwrap().1;
        assert!(
            result.contains("Not authorized: gateway-actions.subscribe. policy-denied"),
            "{result}"
        );
        assert!(
            result.contains("Following https://github.com/acme/widget/pull/42"),
            "{result}"
        );
        assert!(result.contains("Repeating until cancelled."), "{result}");
        let mut authorizations = Vec::new();
        while let Ok(request) = observed.try_recv() {
            if let BrokerRequest::Invoke {
                attestation: Some(claim),
                invocation,
                ..
            } = request.request
            {
                authorizations.push((
                    claim.scope.unwrap().trigger,
                    invocation.input["number"].as_u64(),
                ));
            }
        }
        assert_eq!(
            authorizations,
            [
                (Trigger::Wake, Some(17)),
                (Trigger::Wake, Some(42)),
                (Trigger::Wake, None),
                (trigger, Some(99)),
                (trigger, Some(42)),
                (trigger, None),
            ]
        );
        let rows = wakes::stored_wakes(&room.store);
        assert_eq!(rows.len(), 3, "{rows:?}");
        assert!(rows.iter().all(|row| row["anchor"]["subject"] == SUBJECT));
        assert_eq!(rows[0]["kind"]["target"]["number"], 17);
        assert_eq!(
            rows[1]["kind"]["target"],
            json!({"repository":"acme/widget","number":42})
        );
        assert_eq!(rows[2]["kind"]["type"], "repeat");
        assert_eq!(rows[2]["kind"]["everySeconds"], 86400);
        assert_eq!(rows[2]["note"], "review");
    }
}

#[tokio::test]
async fn a_person_who_wrote_into_a_cut_watch_turn_can_continue_only_with_history() {
    for how in [End::Kill, End::Stop] {
        for history in [true, false] {
            let model =
                InterruptibleModel::at_request([script_call(FILED), script_call("sleep 60")], 2);
            let mut room = open(temporary(), Arc::new(Arc::clone(&model)));
            room.document["routes"]["/slack/dev"]["steering"] = json!("abort");
            if history {
                watching(&room);
            } else {
                room.document["routes"]["/slack/dev"]["memory"] = json!({"mode":"oneShot"});
                let target =
                    Anchor::from_inbound(&wakes::slack_message("follow"), &route(model_config()))
                        .unwrap();
                let now = SystemTime::now();
                subscriptions::follow(&room.store, target, now);
                room.store
                    .hear(&subscriptions::finished(1, 1), now)
                    .unwrap();
            }
            let serving = room.serve().await;
            model.wait_until_entered().await;
            let row = &wakes::stored_wakes(&room.store)[0];
            assert!(row.get("pending").is_none());
            assert!(row["kind"].get("news").is_none());
            assert_eq!(row["kind"]["heard"], json!([{"id":1,"attempt":1}]));
            let mut line = wakes::slack_message("check lint too");
            line.message_id = MessageId::Native("a-line".into());
            serving.send(line).await;
            room.until(|| {
                running(room.directory.path()).iter().any(|file| {
                    if history {
                        file.contains("check lint too")
                    } else {
                        file.lines().any(|line| line == "\"asked\"")
                    }
                })
            })
            .await;
            let (directory, mut posted) = Working {
                room,
                serving,
                model,
            }
            .end(how)
            .await;
            let models = ModelScript::new([answer("checked")]);
            let mut next = open(directory, Arc::new(Arc::clone(&models)));
            if !history {
                next.document["routes"]["/slack/dev"]["memory"] = json!({"mode":"oneShot"});
            }
            let serving = next.serve().await;
            let line = if history {
                PickUp::WhenTold
            } else {
                PickUp::NothingKept
            }
            .line();
            if let End::Kill = how {
                next.until(|| !next.chat.posted().is_empty()).await;
            }
            posted.extend(next.chat.posted());
            assert_eq!(posted, [line]);
            assert_eq!(models.requests(), 0);
            if history {
                serving.send(wakes::slack_message("go on")).await;
                next.until(|| {
                    next.chat
                        .posted()
                        .last()
                        .is_some_and(|text| text == "checked")
                })
                .await;
                in_order(
                    &text(&models.prompt(0)),
                    &[
                        "#1 finished",
                        "filed-ticket-12",
                        "check lint too",
                        NOTE,
                        "go on",
                    ],
                );
            }
            serving.stop().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closing_owes_only_the_note_and_failure_after_a_refused_answer_or_progress_post() {
    refused_watch_posts(|room| {
        watching(room);
        close_watch(room);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closing_still_owes_its_failure_notice_after_the_last_live_url_is_removed() {
    refused_watch_posts(|room| {
        let summary = subscriptions::two_pulls(&room.store, anchor(), SystemTime::now());
        close_watch(room);
        room.store
            .cancel_subscription(&anchor(), None, summary.id, Some(&summary.links[1]))
            .unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_the_last_live_url_after_refusal_keeps_the_other_pulls_notice() {
    let models = ModelScript::new([answer("unique closing answer")]);
    let mut room = open(temporary(), Arc::new(Arc::clone(&models)));
    let summary = subscriptions::two_pulls(&room.store, anchor(), SystemTime::now());
    close_watch(&room);
    room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
    let serving = room.serve().await;
    room.offered(5).await;
    serving.stop().await;
    assert_eq!(models.requests(), 1);
    let saved = &wakes::stored_wakes(&room.store)[0];
    let post = "Reminder: say how it went\n\nI couldn't deliver my answer.";
    assert_eq!(saved["kind"]["target"], json!([summary.links[1]]));
    assert_eq!(saved["kind"]["admitted"], json!([summary.links[0]]));
    assert_eq!(saved["pending"]["owed"]["post"], post);
    assert!(saved["kind"].get("news").is_none());
    assert!(!saved.to_string().contains("It was merged"));
    assert!(!saved.to_string().contains("unique closing answer"));
    let models = ModelScript::new([answer("unexpected")]);
    let room = open(room.into_directory(), Arc::new(Arc::clone(&models)));
    room.store
        .cancel_subscription(&anchor(), None, summary.id, Some(&summary.links[1]))
        .unwrap();
    let mut room = open(room.into_directory(), Arc::new(Arc::clone(&models)));
    let listed = room
        .store
        .list_subscriptions(&anchor(), None, SystemTime::now());
    assert_eq!(listed.len(), 1);
    assert!(listed[0].links.is_empty());
    assert_eq!(listed[0].queued, summary.links[..1]);
    let serving = room.serve().await;
    room.posted_once_and_settled(&[post]).await;
    assert_eq!(models.requests(), 0);
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

async fn refused_watch_posts(prepare: impl Fn(&Room)) {
    use dekopon_model::error::{InferenceError, ProviderFailure};
    for failed in [false, true] {
        let result = if failed {
            Err(InferenceError::Provider(ProviderFailure::new(503, "down")))
        } else {
            Ok(answer("unique closing answer"))
        };
        let models = ModelScript::results([result]);
        let mut room = open(temporary(), Arc::new(Arc::clone(&models)));
        prepare(&room);
        room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
        let serving = room.serve().await;
        room.offered(5).await;
        assert_eq!(models.requests(), 1);
        let row = &wakes::stored_wakes(&room.store)[0];
        assert_eq!(
            row["kind"]["target"],
            json!({"repository":"acme/widget","number":17})
        );
        let pending = &row["pending"];
        assert_eq!(pending["text"], "");
        assert_eq!(pending["notice"], "say how it went");
        let post = pending["owed"]["post"].as_str().unwrap();
        if failed {
            assert!(
                post.starts_with("Reminder: say how it went\n\nStopped:"),
                "{post}"
            );
        } else {
            assert_eq!(
                post,
                "Reminder: say how it went\n\nI couldn't deliver my answer."
            );
        }
        for forgotten in ["ci.yml", "It was merged", "unique closing answer"] {
            assert!(!row.to_string().contains(forgotten));
        }
        assert!(row["kind"].get("news").is_none());
        serving.stop().await;
        let models = ModelScript::new([answer("unexpected")]);
        let mut room = open(room.into_directory(), Arc::new(Arc::clone(&models)));
        room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
        let serving = room.serve().await;
        room.until(|| room.chat.refusals.load(Ordering::SeqCst) < usize::MAX - 2)
            .await;
        room.chat.refusals.store(0, Ordering::SeqCst);
        room.posted_once_and_settled(&[post]).await;
        assert_eq!(models.requests(), 0);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test]
async fn an_old_partly_told_batch_replays_its_offer_or_post_before_the_next_run() {
    for (owed, told) in [(false, 1), (true, 1), (false, 32)] {
        let models = ModelScript::new([answer("first"), answer("next")]);
        let room = open(temporary(), Arc::new(Arc::clone(&models)));
        watching(&room);
        let mut row = wakes::stored_wakes(&room.store).remove(0);
        let commit = "a".repeat(40);
        let run = |id| format!("ci.yml #{id} finished: failure on commit {commit} (run id {id})");
        let line = (1..=told).map(run).collect::<Vec<_>>().join("\n- ");
        let notice = format!("say how it went\n\nacme/widget#17:\n- {line}");
        let next = told + 1;
        row["kind"] = json!({
            "type":"subscription", "target":{"repository":"acme/widget","number":17},
            "heard":(1..=next).map(|id| json!({"id":id,"attempt":1})).collect::<Vec<_>>(),
            "news":(1..=next).map(|id| subscriptions::finished(id,1).news).collect::<Vec<_>>(),
            "told":told
        });
        row["pending"]["text"] = json!(format!(
            "[gateway: there is news of acme/widget#17, which you follow. Your note from then:]\nsay how it went\n[gateway: what GitHub reported:]\n- {line}\n[gateway: Other runs on this commit may still be going: `gh pr checks 17 -R acme/widget` shows them all. You still follow it as subscription 1 and will wake for the next one, so if the note needs them all, call decline_chat_reply until the last.]"
        ));
        row["pending"]["notice"] = json!(notice);
        if owed {
            row["pending"]["owed"] =
                json!({"post":format!("Reminder: {notice}\n\nI couldn't deliver my answer.")});
        }
        room.durable
            .commit(vec![(
                anchor().key(),
                Change::PutWake(serde_json::from_value(row).unwrap()),
            )])
            .unwrap();
        let mut room = open(room.into_directory(), Arc::new(Arc::clone(&models)));
        let serving = room.serve().await;
        if owed {
            room.posted_once_and_settled(&[
                "Reminder: say how it went\n\nI couldn't deliver my answer.",
                "first",
            ])
            .await;
        } else {
            room.posted_once_and_settled(&["first", "next"]).await;
            let prompt = models.prompt(0);
            let first = &prompt.last().unwrap().1;
            assert!(first.contains(&run(told)));
            assert!(!first.contains(&run(next)));
            if told == 32 {
                assert!(first.contains("1 earlier events omitted"));
                assert!(!first.contains(&run(1)));
                assert_eq!(first.matches(" finished:").count(), 31);
            }
        }
        let last = usize::from(!owed);
        assert_eq!(models.requests(), last + 1);
        let prompt = models.prompt(last);
        let second = &prompt.last().unwrap().1;
        assert!(second.contains(&run(next)));
        assert_eq!(second.matches(" finished:").count(), 1);
        assert!(
            wakes::stored_wakes(&room.store)[0]["kind"]
                .get("news")
                .is_none()
        );
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_keeps_news_while_the_broker_is_down_and_discards_denied_news() {
    let directory = temporary();
    let broker = socket(directory.path());
    let models = ModelScript::new([answer("checked")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&models)), (4, 16));
    watching(&room);
    let serving = room.serve().await;
    room.offered(3).await;
    assert!(room.chat.posted().is_empty());
    assert_eq!(
        wakes::stored_wakes(&room.store)[0]["kind"]["news"][0]["run"]["id"],
        1
    );
    let denied = ResponseEnvelope::invocation(
        record_result(InvocationOutcome::Denied, Some("not granted")),
        vec![],
        vec![],
        vec![],
    );
    broker_back(
        room.directory.path(),
        vec![("gateway-actions.deliver-wake", denied)],
    );
    room.until(|| {
        wakes::stored_wakes(&room.store)[0]["kind"]
            .get("news")
            .is_none()
    })
    .await;
    assert_eq!(models.requests(), 0);
    room.store
        .hear(&subscriptions::finished(2, 1), SystemTime::now())
        .unwrap();
    serving.notice_new_wakes().await;
    room.posted_once_and_settled(&["checked"]).await;
    assert_eq!(models.requests(), 1);
    let prompt = text(&models.prompt(0));
    assert!(prompt.contains("#2 finished"));
    assert!(!prompt.contains("#1 finished"));
    serving.stop().await;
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
        room.document["routes"] =
            json!({"/github/dev/channel/repo": room.document["routes"]["/slack/dev"]});
        room.document["routes"]["/github/dev/channel/repo"]["id"] = json!("owner.repo");
        room.document["routes"]["/github/dev/channel/repo"]["githubEvents"] = json!(["issues"]);
        room.document["routes"]["/github/dev/channel/repo"]["memory"] = json!({"mode":"oneShot"});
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
        room.document["routes"]["/slack/dev"]["steering"] = json!("abort");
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
            && !self.to.join("state.sqlite").exists()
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
        End::Kill => {
            room.until(|| killed.path().join("state.sqlite").exists())
                .await
        }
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
    assert!(running_rows(directory.path()).contains_key("job-1.jsonl"));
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
    for turn in [ReportIn::Continued, ReportIn::Reminder] {
        let directory = cut_build(turn, &format!("{BUILD} &")).await;
        acquire(&directory.path().join("state.sqlite"))
            .store
            .running("job-1.jsonl".into())
            .append(&"FailurePosted");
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
            room.document["routes"]["/slack/dev"]["limits"] = json!({"maxDurationMs": 2000});
            let serving = room.serve().await;
            model.wait_until_entered().await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3)).await;
            wait_until(|| model.interrupted.load(Ordering::SeqCst) == 1).await;
            tokio::time::resume();
            if expected == 1 {
                serving.stop().await;
                assert!(!room.durable.names("job-1.jsonl").is_empty());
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
