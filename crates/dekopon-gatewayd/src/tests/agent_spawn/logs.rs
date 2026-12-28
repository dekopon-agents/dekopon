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

#[tokio::test(flavor = "multi_thread")]
async fn another_speaker_in_the_same_thread_cannot_list_or_read_my_subagent() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let policy =
        asking_policy().replace(r#"principal == Dekopon::Principal::"alice""#, "principal");
    let root = "1700000000.000001";
    let post = |user, id| {
        let mut inbound = super::super::slack_room_journal::room_message(user, id, root, "Review");
        inbound.assets.clear();
        inbound
    };
    let room = AskingRoom::open_on(
        directory.path(),
        &writer,
        &reviewer,
        post("u9xyz", root),
        routes().await,
        &policy,
    )
    .await;
    let mut bound = route(&room.routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    reviewer
        .then(|_| script_call("echo detail"))
        .then(|_| answer("Reviewed."));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Done."));
    let mut first = room.inbound.clone();
    first.transport = bound.transport.to_string();
    room.turn(&bound, first).await;
    let run = writer.last(1);
    let id = run_id(&run);
    let command = format!("dekopon agent logs {id}");
    for (who, number) in [
        ("u8xyz", "1700000000.000002"),
        ("u9xyz", "1700000000.000003"),
    ] {
        writer
            .then(|_| script_call("dekopon agent list"))
            .then({
                let command = command.clone();
                move |_| script_call(&command)
            })
            .then(|_| answer("Done."));
        let mut inbound = post(who, number);
        inbound.transport = bound.transport.to_string();
        room.turn(&bound, inbound).await;
    }
    room.runner.thread_owner.drain().await;
    assert_eq!(
        writer.last(3),
        "No subagents of yours in this chat.\n[exit code: 0]"
    );
    let refusal = writer.last(4);
    assert!(
        refusal.contains(&format!("no subagent {id} of yours in this chat"))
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
