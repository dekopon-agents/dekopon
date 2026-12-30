use super::*;

fn running(prompt: &[(String, String)]) -> &str {
    let line = &prompt
        .iter()
        .rev()
        .find(|(role, text)| role == "tool" && text.contains("  running "))
        .unwrap()
        .1;
    line.split_whitespace().next().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logs_show_completed_steps_as_they_arrive_then_the_timeout() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 16;
    bound.limits.max_capability_calls = 16;
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review &"))
        .then({
            let reviewer = Arc::clone(&reviewer);
            move |_| {
                wait_for("first result", || reviewer.asked() >= 2);
                script_call("dekopon agent list")
            }
        })
        .then(|prompt| script_call(&format!("dekopon agent logs {}", running(prompt))))
        .then(|prompt| {
            script_call(&format!(
                "dekopon agent message {} 'check again'",
                running(prompt)
            ))
        })
        .then({
            let reviewer = Arc::clone(&reviewer);
            move |prompt| {
                wait_for("next result", || reviewer.asked() >= 3);
                script_call(&format!("dekopon agent logs {}", running(prompt)))
            }
        })
        .then(|_| script_call("wait 1"))
        .then(|prompt| script_call(&format!("dekopon agent logs {}", running(prompt))))
        .then(|_| answer("Done."));
    reviewer.then(|_| script_call("cat 'échec 文件'")).then({
        let writer = Arc::clone(&writer);
        move |_| {
            wait_for("message", || writer.asked() >= 5);
            script_call("echo retry")
        }
    });
    reviewer.left.lock().push_back(Box::new({
        let writer = Arc::clone(&writer);
        move |_| {
            wait_for("second live read", || writer.asked() >= 6);
            Err(InferenceError::DeadlineExceeded)
        }
    }));
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    let first = writer.last(3);
    let second = writer.last(5);
    let final_log = writer.last(7);
    let failure = reviewer.last(1);
    assert!(
        failure.contains("échec 文件") && failure.contains("[exit code: 1]"),
        "{failure}"
    );
    assert!(
        first.contains(&format!("$ cat 'échec 文件'\n   {failure}")) && !first.contains("retry"),
        "{first}"
    );
    assert!(
        second.starts_with(first.split_once("running for").unwrap().0),
        "{second}"
    );
    assert!(
        second.contains("3  $ echo retry\n   retry\n[exit code: 0]\n4  message: ")
            && second.contains("check again\nrunning for"),
        "{second}"
    );
    assert!(
        final_log.starts_with(second.split_once("running for").unwrap().0)
            && final_log.contains("timed out after"),
        "{final_log}"
    );
    let listing = writer.last(2);
    let id = listing.split_whitespace().next().unwrap();
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logs_have_their_own_grant_and_a_full_page_reaches_the_pipe() {
    for granted in [false, true] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let mut inbound = message_from(SUBJECT, "review");
        inbound.conversation = direct("second");
        let mut policy = control_policy();
        if granted {
            policy.push_str(LOGS_POLICY);
        }
        let room = AskingRoom::open_on(
            directory.path(),
            &writer,
            &reviewer,
            inbound,
            routes().await,
            &policy,
        )
        .await;
        let mut bound = route(&room.routes, "writer");
        bound.limits.max_steps = 12;
        bound.limits.max_capability_calls = 12;
        reviewer
            .then(|_| {
                let mut call = script_call("echo first");
                call.content = Some("x".repeat(90_000));
                call
            })
            .then(|_| answer("Checked."))
            .then(|_| answer("Done."));
        writer
            .then(|_| script_call("dekopon agent spawn --model local-qwen first"))
            .then(move |prompt| {
                let id = run_id(&prompt.last().unwrap().1);
                let pipe = if granted { " | wc -c" } else { "" };
                script_call(&format!("dekopon agent logs {id} --before 3{pipe}"))
            })
            .then(|_| script_call("dekopon agent spawn --model local-qwen second"))
            .then(|_| script_call("dekopon agent list"))
            .then(|_| answer("Done."));
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        let first = writer.last(1);
        let second = writer.last(3);
        let listing = writer.last(4);
        let read = writer.last(2);
        let spawn = ("POST", "/v1/subagents/local-qwen");
        assert!(second.starts_with("Done."), "{second}");
        if granted {
            assert_eq!(read, "65536\n[exit code: 0]");
            let mut lines = listing.lines();
            for (id, task) in [(run_id(&second), "second"), (run_id(&first), "first")] {
                let row = lines.next().unwrap();
                assert!(
                    row.starts_with(&format!("{id}  completed"))
                        && row.ends_with(&format!("local-qwen  {task}")),
                    "{row}"
                );
            }
            room.serving
                .finish(&[spawn, ("POST", LOGS_PATH), spawn, ("POST", LOGS_PATH)])
                .await;
        } else {
            for refusal in [listing, read] {
                assert!(
                    refusal.contains("gateway-control.agent.logs isn't granted")
                        && !refusal.contains("Checked."),
                    "{refusal}"
                );
            }
            room.serving.finish(&[spawn, spawn]).await;
        }
    }
}

pub(super) fn both_speakers() -> String {
    asking_policy().replace(r#"principal == Dekopon::Principal::"alice""#, "principal")
}

fn post(bound: &crate::routes::BoundRoute, user: &str, number: usize) -> InboundMessage {
    let mut inbound = super::super::slack_room_journal::room_message(
        user,
        &format!("1700000000.{number:06}"),
        "1700000000.000001",
        "Review",
    );
    inbound.assets.clear();
    inbound.transport.clone_from(&bound.transport);
    inbound
}

async fn shared_room(
    root: &Path,
    writer: &Arc<Steps>,
    reviewer: &Arc<Steps>,
    policy: &str,
    continuity: &str,
) -> (AskingRoom, crate::routes::BoundRoute) {
    let mounted = Mounted::configured(root, policy, |config| {
        config["chatMemory"] = json!({"continuityPolicy": continuity});
        config["principals"]["carol"] = json!({"subjects": ["drn:slack:user:t0123abc:u7xyz"]});
    })
    .await;
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(writer)),
        reviewer: Arc::new(Arc::clone(reviewer)),
    });
    let runner = journaled_runner(mounted.broker.clone(), models, &root.join("journal"));
    let calls = Arc::new(LiveCalls::new(
        crate::children::Histories::restore(durable_store(root), SystemTime::now()).unwrap(),
    ));
    let routes = routes().await;
    let mut bound = route(&routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    bound.limits.max_steps = 16;
    bound.limits.max_capability_calls = 16;
    (
        AskingRoom::serve(mounted, runner, routes, calls, post(&bound, "u9xyz", 1)),
        bound,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn another_speaker_in_the_same_thread_can_list_but_cannot_read_my_subagent() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let (room, bound) = shared_room(
        directory.path(),
        &writer,
        &reviewer,
        &both_speakers(),
        "paranoid",
    )
    .await;
    reviewer
        .then(|_| script_call("echo detail"))
        .then(|_| answer("Reviewed."));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Done."));
    room.turn(&bound, room.inbound.clone()).await;
    let run = writer.last(1);
    let id = run_id(&run);
    let command = format!("dekopon agent logs {id}");
    for (who, number) in [("u8xyz", 2), ("u9xyz", 3)] {
        writer
            .then(|_| script_call("dekopon agent list"))
            .then({
                let command = command.clone();
                move |_| script_call(&command)
            })
            .then(|_| answer("Done."));
        room.turn(&bound, post(&bound, who, number)).await;
    }
    room.runner.thread_owner.drain().await;
    let listing = writer.last(3);
    assert!(
        listing.starts_with(&format!("{id}  completed"))
            && listing.contains("local-qwen  review  (started by somebody else)"),
        "{listing}"
    );
    let refusal = writer.last(4);
    assert!(
        refusal.contains(&format!("no log for {id} under your current access"))
            && !refusal.contains("detail"),
        "{refusal}"
    );
    assert!(writer.last(6).starts_with(id));
    let log = writer.last(7);
    assert!(
        log.contains("$ echo detail") && log.contains("Reviewed.\ncompleted after"),
        "{log}"
    );
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_lists_expose_a_running_helper_but_only_its_owner_can_direct_it() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let (room, bound) = shared_room(
        directory.path(),
        &writer,
        &reviewer,
        &both_speakers(),
        "relaxed",
    )
    .await;
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| answer("First report."))
        .then(|_| script_call("echo second-detail"))
        .then({
            let writer = Arc::clone(&writer);
            move |_| {
                wait_for("the owner's message", || writer.asked() >= 10);
                script_call("echo working")
            }
        })
        .then(|_| answer("Checked."));
    room.turn(&bound, room.inbound.clone()).await;
    let run = writer.last(1);
    let id = run_id(&run);
    writer
        .then({
            let command = format!("{{ echo private-script; dekopon agent message {id} continue; }} &");
            move |_| script_call(&command)
        })
        .then(|_| answer("Started."))
        .then(|_| script_call("jobs; dekopon agent list"))
        .then({
            let command = format!("dekopon agent message {id} rejected; dekopon agent message {id} rejected --steer; kill {id}");
            move |_| script_call(&command)
        })
        .then({
            let command = format!("jobs --result 1; wait 1; dekopon agent logs {id}");
            move |_| script_call(&command)
        })
        .then(|_| answer("Waiting."))
        .then({
            let command = format!("dekopon agent logs {id}; dekopon agent message {id} accepted");
            move |_| script_call(&command)
        })
        .then(|_| answer("Sent."));
    room.turn(&bound, post(&bound, "u8xyz", 2)).await;
    wait_for("the running helper's second step", || reviewer.asked() == 3);
    room.turn(&bound, post(&bound, "u9xyz", 3)).await;
    room.turn(&bound, post(&bound, "u8xyz", 4)).await;
    room.runner.thread_owner.drain().await;
    let listing = writer.last(5);
    assert_eq!(
        listing.matches(&format!("{id}  running")).count(),
        2,
        "{listing}"
    );
    assert_eq!(
        listing
            .matches("local-qwen  review  (started by somebody else)")
            .count(),
        2
    );
    assert!(!listing.contains("private-script"));
    let replies = writer.last(6);
    let refusal = format!(
        "{id} is running for somebody else in this chat. You can go on with it when it ends"
    );
    assert_eq!(replies.matches(&refusal).count(), 3, "{replies}");
    let first = writer.last(7);
    assert_eq!(first.matches("no job 1 of yours").count(), 2, "{first}");
    assert!(
        first.contains("First report.") && !first.contains("second-detail"),
        "{first}"
    );
    let second = writer.last(9);
    assert!(
        second.contains("accepted the message")
            && second.contains("second-detail")
            && !second.contains("First report."),
        "{second}"
    );
    let prompt = reviewer.prompt(3);
    assert!(
        prompt.iter().any(|(_, text)| text.ends_with("accepted")),
        "{prompt:?}"
    );
    assert!(!prompt.iter().any(|(_, text)| text.contains("rejected")));
    let send = format!("{MESSAGE_PATH}/{id}");
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &send),
            ("POST", LOGS_PATH),
            ("POST", &send),
            ("POST", &send),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
            ("POST", &send),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_comment_writer_can_message_the_running_helper_and_share_a_picture() {
    use crate::asset::FIRST_ROOM_ASSET_ID;
    use crate::tests::{asset_ls::Downloads, subscriptions, wakes};
    use dekopon_model::model::ContentPart;

    let directory = temporary();
    let policy = format!(
        r#"{} @id("deliver") permit(principal, action == Dekopon::Action::"gateway-actions.deliver-wake", resource);"#,
        both_speakers()
    );
    let mounted = Mounted::configured(directory.path(), &policy, |config| {
        config["principals"]["alice"]["subjects"] = json!([SUBJECT, "drn:github:user-id::42"]);
        config["principals"]["bob"]["subjects"] = json!(["drn:github:user-id::43"]);
        config["capabilities"]["gateway-actions"]["capabilities"]["gateway-actions.deliver-wake"] =
            json!({});
    })
    .await;
    let writer = Arc::new(Steps::default());
    let reviewer = InterruptibleModel::new([
        script_call("true"),
        fetch_asset_call(FIRST_ROOM_ASSET_ID),
        answer("Checked."),
    ]);
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(&writer)),
        reviewer: Arc::new(Arc::clone(&reviewer)),
    });
    let mut runner = journaled_runner(
        mounted.broker.clone(),
        models,
        &directory.path().join("journal"),
    );
    let store = wakes::wake_store(directory.path());
    let session = Arc::get_mut(&mut runner).unwrap();
    session.wakes = Some(Arc::clone(&store));
    session
        .asset_fetchers
        .insert("dev".into(), Arc::new(Downloads::default()));
    let mut routes = routes().await;
    Arc::get_mut(&mut routes)
        .unwrap()
        .models
        .insert("local-qwen".into(), Arc::new(image_model()));
    let mut bound = route(&routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    bound.limits.max_steps = 10;
    bound.limits.max_capability_calls = 10;
    let room = AskingRoom::serve(
        mounted,
        runner,
        routes,
        Arc::default(),
        post(&bound, "u9xyz", 1),
    );
    let anchor = crate::wake::Anchor::from_inbound(&room.inbound, &bound).unwrap();
    let target = subscriptions::subscription_target("acme/widget", 17);
    let mut watch = subscriptions::request(target.clone(), "Review".into());
    watch.links = vec![dekopon_core::github::GithubLink::Issue(target)];
    watch.comments = true;
    store
        .subscribe(anchor, watch, SystemTime::now(), subscriptions::FOLLOWED)
        .unwrap();
    let comment = |id, login| {
        let now = SystemTime::now();
        store.hear(&subscriptions::comment(id, login), now).unwrap();
        store.take_due(now).unwrap().fired.pop().unwrap()
    };
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review &"))
        .then({
            let reviewer = Arc::clone(&reviewer);
            move |_| {
                wait_for("the running helper", || reviewer.requests() == 1);
                script_call("dekopon agent list")
            }
        })
        .then(|prompt| {
            script_call(&format!(
                "dekopon agent message {} --asset chat-asset:{FIRST_ROOM_ASSET_ID} 'Check the picture'",
                running(prompt)
            ))
        })
        .then(|_| answer("Sent."));
    let first = comment(42, "alice");
    let mut inbound = first.fired.into_inbound();
    inbound.assets.push(pending("one.png", "image/png", 8));
    room.turn(&bound, inbound).await;
    first
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .unwrap();
    let id = running(&writer.prompt(2)).to_owned();
    let second = comment(43, "bob");
    for (inbound, steer) in [
        (second.fired.into_inbound(), ""),
        (post(&bound, "u9xyz", 3), " --steer"),
    ] {
        let command = format!("dekopon agent message {id} rejected{steer}");
        writer
            .then(move |_| script_call(&command))
            .then(|_| answer("Done."));
        let start = writer.asked();
        room.turn(&bound, inbound).await;
        let reply = writer.last(start + 1);
        assert!(
            reply.contains(&format!("{id} is running for somebody else in this chat")),
            "{reply}"
        );
    }
    second
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .unwrap();
    reviewer.release();
    room.runner.thread_owner.drain().await;
    let send = format!("{MESSAGE_PATH}/{id}");
    let sent = writer.last(3);
    assert!(sent.contains("accepted the message"), "{sent}");
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", LOGS_PATH),
            ("POST", &send),
            ("POST", &send),
            ("POST", &send),
        ])
        .await;
    let prompt = reviewer.prompt(1);
    assert!(
        prompt
            .iter()
            .any(|(_, text)| text.contains("Check the picture")),
        "{prompt:?}"
    );
    assert!(!prompt.iter().any(|(_, text)| text.contains("rejected")));
    let pictures = reviewer.prompts.lock()[2]
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .filter_map(|part| match part {
            ContentPart::Image { data, .. } => Some(data.read().unwrap()),
            ContentPart::Text(_) | ContentPart::File { .. } | ContentPart::Audio { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(pictures, [b"\x89PNG\r\n\x1a\n".to_vec()]);
}

async fn check_mixed_grants_after_restart(
    root: &Path,
    reviewer: &Arc<Steps>,
    policy: &str,
    id: &str,
) {
    let check = Arc::new(Steps::default());
    let (room, bound) = shared_room(root, &check, reviewer, policy, "paranoid").await;
    let path = format!("{MESSAGE_PATH}/{id}");
    let resume = format!("dekopon agent message {id} blocked");
    let logs = format!("dekopon agent logs {id}");
    check
        .then(|_| script_call("jobs; dekopon agent list"))
        .then(move |_| script_call(&resume))
        .then(|_| answer("Done."))
        .then({
            let logs = logs.clone();
            move |_| script_call(&logs)
        })
        .then(|_| answer("Done."))
        .then(move |_| script_call(&logs))
        .then(|_| answer("Done."));
    for (user, number) in [("u7xyz", 4), ("u9xyz", 5), ("u8xyz", 6)] {
        room.turn(&bound, post(&bound, user, number)).await;
    }
    room.runner.thread_owner.drain().await;
    let listing = check.last(1);
    assert!(!listing.contains(id), "{listing}");
    let result = check.last(2);
    assert!(result.contains("access changed"), "{result}");
    assert_eq!(reviewer.asked(), 4);
    let first = check.last(4);
    assert!(
        first.contains("first-detail")
            && first.contains("end of your runs")
            && !first.contains("second-task")
            && !first.contains("completed after"),
        "{first}"
    );
    let second = check.last(6);
    assert!(
        second.contains("Second report.\ncompleted after") && !second.contains("first-detail"),
        "{second}"
    );
    room.serving
        .finish(&[
            ("POST", LOGS_PATH),
            ("POST", &path),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restored_helpers_keep_exchanges_and_switch_grants_and_log_ownership() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let policy = format!(
        r#"{}
        @id("only-first") forbid(principal, action == Dekopon::Action::"{INSPECT}", resource)
            unless {{ principal == Dekopon::Principal::"alice" }};
        @id("only-second") forbid(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"{MODELS}", resource);"#,
        both_speakers()
    );
    let open = |continuity| shared_room(directory.path(), &writer, &reviewer, &policy, continuity);
    reviewer
        .then(|_| script_call("echo first-detail"))
        .then(|_| answer("First report."))
        .then(|_| script_call("dekopon agent inspect; dekopon agent models"))
        .then(|_| answer("Second report."))
        .then(|_| answer("Third report."));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Started."));
    {
        let (room, bound) = open("relaxed").await;
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;
    }
    let run = writer.last(1);
    let id = run_id(&run);
    let path = format!("{MESSAGE_PATH}/{id}");
    let resume = |text| {
        let command = format!("dekopon agent message {id} {text}");
        move |_: &[(String, String)]| script_call(&command)
    };
    let logs = |suffix| {
        let command = format!("dekopon agent logs {id}{suffix}");
        move |_: &[(String, String)]| script_call(&command)
    };
    for continuity in ["paranoid", "relaxed"] {
        let (room, bound) = open(continuity).await;
        writer
            .then(|_| script_call("jobs; dekopon agent list"))
            .then(resume("second-task"))
            .then(|_| answer("Done."));
        room.turn(
            &bound,
            post(&bound, "u8xyz", 2 + usize::from(continuity == "relaxed")),
        )
        .await;
        room.runner.thread_owner.drain().await;
        let listing = writer.last(writer.asked() - 2);
        let result = writer.last(writer.asked() - 1);
        let mut expected = vec![("POST", LOGS_PATH), ("POST", path.as_str())];
        if continuity == "paranoid" {
            assert!(!listing.contains(id), "{listing}");
            assert!(result.contains("access changed"), "{result}");
            assert_eq!(reviewer.asked(), 2);
        } else {
            assert_eq!(
                listing.matches(&format!("{id}  completed")).count(),
                2,
                "{listing}"
            );
            assert_eq!(listing.matches("started by somebody else").count(), 2);
            assert!(result.starts_with("Second report."), "{result}");
            let prompt = reviewer.prompt(2);
            assert_eq!(
                prompt
                    .iter()
                    .filter(|(role, text)| role == "tool" && text.contains("first-detail"))
                    .count(),
                1,
                "{prompt:?}"
            );
            assert_eq!(
                prompt
                    .iter()
                    .filter(|(_, text)| text == "First report.")
                    .count(),
                1
            );
            assert!(reviewer.last(2).ends_with("second-task"));
            let access = reviewer.last(3);
            assert!(
                access.contains(&format!("{INSPECT} isn't granted"))
                    && access.contains("local-qwen  qwen3 [you]"),
                "{access}"
            );
            expected.push(("GET", SUBAGENTS_PATH));
        }
        room.serving.finish(&expected).await;
    }
    check_mixed_grants_after_restart(directory.path(), &reviewer, &policy, id).await;
    let (room, bound) = open("relaxed").await;
    writer
        .then(logs(""))
        .then(resume("third-task"))
        .then(logs(" --before 5"))
        .then(|_| answer("Done."))
        .then(logs(""))
        .then(|_| answer("Done."));
    room.turn(&bound, post(&bound, "u9xyz", 7)).await;
    room.turn(&bound, post(&bound, "u8xyz", 8)).await;
    room.runner.thread_owner.drain().await;
    for index in [9, 11] {
        let log = writer.last(index);
        assert!(
            log.contains("first-detail")
                && !log.contains("second-task")
                && !log.contains("Second report."),
            "{log}"
        );
    }
    let page = writer.last(11);
    assert!(
        page.contains("4  message: ")
            && page.contains("third-task")
            && !page.contains("Third report."),
        "{page}"
    );
    let log = writer.last(13);
    assert!(
        log.starts_with("1  message: ")
            && log.contains("Second report.")
            && !log.contains("first-detail")
            && !log.contains("third-task"),
        "{log}"
    );
    room.serving
        .finish(&[
            ("POST", LOGS_PATH),
            ("POST", &path),
            ("POST", LOGS_PATH),
            ("POST", LOGS_PATH),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_different_thread_cannot_find_the_helper_and_its_own_thread_still_checks_the_model() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let policy = format!(
        r#"{} @id("deny-model") forbid(principal == Dekopon::Principal::"bob",
            action == Dekopon::Action::"{ACTION}", resource) when {{ context has request }};"#,
        both_speakers()
    );
    let (room, bound) = shared_room(directory.path(), &writer, &reviewer, &policy, "relaxed").await;
    reviewer.then(|_| answer("First report."));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Done."));
    room.turn(&bound, room.inbound.clone()).await;
    let run = writer.last(1);
    let id = run_id(&run);
    let mut other = post(&bound, "u8xyz", 2);
    other.conversation.thread = Some("1700000000.000002".into());
    other.reply = ReplyTarget::Slack {
        channel: "GROOM".into(),
        thread_ts: other.conversation.thread.clone(),
    };
    for inbound in [other, post(&bound, "u8xyz", 3)] {
        let command = format!("dekopon agent message {id} continue");
        writer
            .then(|_| script_call("jobs; dekopon agent list"))
            .then(move |_| script_call(&command))
            .then(|_| answer("Done."));
        room.turn(&bound, inbound).await;
    }
    room.runner.thread_owner.drain().await;
    assert!(!writer.last(3).contains(id));
    assert!(
        writer
            .last(4)
            .contains(&format!("no subagent {id} of yours"))
    );
    assert!(writer.last(6).contains(id));
    assert!(
        writer
            .last(7)
            .contains("you can't start this subagent's model"),
        "{}",
        writer.last(7)
    );
    assert_eq!(reviewer.asked(), 1);
    let path = format!("{MESSAGE_PATH}/{id}");
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", LOGS_PATH),
            ("POST", &path),
            ("POST", LOGS_PATH),
            ("POST", &path),
        ])
        .await;
}
