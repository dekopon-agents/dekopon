use std::process::{Child, Command, Output, Stdio};

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;

async fn finish(mut command: Command) -> Output {
    let child = command.spawn().expect("the command starts");
    wait(child).await
}

async fn wait(child: std::process::Child) -> Output {
    tokio::time::timeout(
        Duration::from_secs(60),
        tokio::task::spawn_blocking(move || child.wait_with_output()),
    )
    .await
    .expect("the command ends")
    .expect("the wait joins")
    .expect("the command is reaped")
}

fn out(output: &Output) -> &str {
    std::str::from_utf8(&output.stdout).expect("UTF-8 stdout")
}

fn err(output: &Output) -> &str {
    std::str::from_utf8(&output.stderr).expect("UTF-8 stderr")
}

fn interrupt(child: &std::process::Child) {
    let pid = rustix::process::Pid::from_child(child);
    rustix::process::kill_process(pid, rustix::process::Signal::INT).expect("the chat is running");
}

fn timing() -> Timing {
    Timing {
        fauxlack_servers: vec!["acme".into()],
        fauxlack_memory: true,
        ..Timing::default()
    }
}

async fn boot_pretend(responses: Vec<Value>, timing: &Timing) -> Fixture {
    boot_with(temporary(), responses, "plain", false, timing).await
}

fn command(fixture: &Fixture, arguments: &[&str]) -> Command {
    command_at(&fixture.socket(), arguments)
}

fn command_at(socket: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    command
        .args(["fauxlack", arguments[0], "--socket"])
        .arg(socket)
        .args(&arguments[1..])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

async fn run(fixture: &Fixture, arguments: &[&str]) -> Output {
    finish(command(fixture, arguments)).await
}

async fn answered(fixture: &Fixture, arguments: &[&str], answer: &str) -> String {
    let output = run(fixture, arguments).await;
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(out(&output), format!("{answer}\n"));
    let told = err(&output);
    let trace = told
        .lines()
        .last()
        .and_then(|line| line.strip_prefix("trace "));
    assert_eq!(trace.map(str::len), Some(32), "{told}");
    told.to_owned()
}

fn posted(told: &str) -> &str {
    told.strip_prefix("posted ")
        .and_then(|told| told.split_whitespace().next())
        .unwrap_or_else(|| panic!("stderr opens with the id: {told}"))
}

async fn read(fixture: &Fixture, arguments: &[&str]) -> String {
    let output = run(fixture, &[&["read"], arguments].concat()).await;
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    out(&output).to_owned()
}

fn shout(id: &str, text: &str) -> Value {
    bash_tool_call(id, &format!("probe upper --text {text}"))
}

async fn read_steps_until(child: &mut Child, wanted: &str) {
    let mut stderr = child.stderr.take().expect("a stderr");
    let (seen, stderr) = tokio::task::spawn_blocking({
        let wanted = wanted.to_owned();
        move || {
            let mut seen = Vec::new();
            while !String::from_utf8_lossy(&seen).contains(&wanted) {
                let mut byte = [0];
                assert_eq!(stderr.read(&mut byte).expect("a byte"), 1, "ended early");
                seen.extend(byte);
            }
            (String::from_utf8(seen).expect("UTF-8"), stderr)
        }
    })
    .await
    .expect("the reader joins");
    child.stderr = Some(stderr);
    assert!(seen.contains(wanted));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_message_is_answered_without_a_mention_and_shows_its_steps() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![shout("a", "hi"), final_answer("HI")], &timing()).await;
    let told = answered(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "shout hi"],
        "HI",
    )
    .await;
    let steps: Vec<_> = told.lines().collect();
    assert_eq!(steps.len(), 4, "{told}");
    assert_eq!(steps[0], format!("posted {} in dalice", posted(&told)));
    assert_eq!(steps[1], "udekopon runs [1] probe upper --text hi");
    assert!(
        steps[2].starts_with("udekopon ended [1] exit 0, "),
        "{told}"
    );
    let shown = read(&fixture, &["--in", "dalice"]).await;
    assert!(
        shown.starts_with(&format!("{} Alice (ualice): shout hi\n", posted(&told))),
        "{shown}"
    );
    assert!(shown.contains(" dekopon (udekopon): HI\n"), "{shown}");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_is_answered_in_the_group_when_the_agent_is_mentioned() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("Hello, both.")], &timing()).await;
    let told = answered(
        &fixture,
        &["post", "--from", "bob", "--in", "gteam", "@dekopon hello"],
        "Hello, both.",
    )
    .await;
    assert_eq!(
        told.lines().next(),
        Some(format!("posted {} in gteam", posted(&told)).as_str())
    );
    let shown = read(&fixture, &["--in", "gteam"]).await;
    assert!(shown.contains(" Bob (ubob): @dekopon hello\n"), "{shown}");
    assert!(shown.contains("(udekopon): Hello, both.\n"), "{shown}");
    assert_eq!(read(&fixture, &["--in", "team"]).await, "");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_message_that_mentions_the_agent_is_answered_in_the_thread_it_begins() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("Hello.")], &timing()).await;
    let told = answered(
        &fixture,
        &["post", "--from", "alice", "--in", "#team", "@dekopon hello"],
        "Hello.",
    )
    .await;
    let id = posted(&told);
    assert_eq!(
        told.lines().next(),
        Some(format!("posted {id} in cteam, thread {id}").as_str())
    );
    let shown = read(&fixture, &["--in", "team"]).await;
    let lines: Vec<_> = shown.lines().collect();
    assert_eq!(lines[0], format!("{id} Alice (ualice): @dekopon hello"));
    assert!(
        lines[1].starts_with("  m") && lines[1].ends_with(" dekopon (udekopon): Hello."),
        "{shown}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_into_a_thread_is_answered_in_that_thread_and_not_beside_it() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(
        vec![
            final_answer("One."),
            final_answer("Two."),
            final_answer("Three."),
        ],
        &timing(),
    )
    .await;
    let post = ["post", "--from", "alice", "--in", "team"];
    let first = answered(&fixture, &[&post[..], &["@dekopon first"]].concat(), "One.").await;
    let other = answered(&fixture, &[&post[..], &["@dekopon other"]].concat(), "Two.").await;
    let thread = ["--thread", posted(&first)];
    let told = answered(
        &fixture,
        &[&post[..], &thread, &["@dekopon again"]].concat(),
        "Three.",
    )
    .await;
    assert!(
        told.lines()
            .next()
            .is_some_and(|line| line.ends_with(&format!(" in cteam, thread {}", posted(&first)))),
        "{told}"
    );
    let shown = read(&fixture, &["--in", "team", "--thread", posted(&first)]).await;
    for (text, here) in [
        ("first", true),
        ("One.", true),
        ("again", true),
        ("Three.", true),
        ("Two.", false),
    ] {
        assert_eq!(shown.contains(text), here, "{text}: {shown}");
    }
    let beside = read(&fixture, &["--in", "team", "--thread", posted(&other)]).await;
    assert!(!beside.contains("Three."), "{beside}");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_person_in_a_thread_shares_its_history_and_keeps_their_own_permissions() {
    let audit = Audit::exclusive().await;
    let fixture = boot_pretend(
        vec![
            shout("a", "ship"),
            final_answer("SHIP it is."),
            bash_tool_call("b", "probe reverse --text ab; probe upper --text wait"),
            final_answer("WAIT."),
        ],
        &timing(),
    )
    .await;
    let first = answered(
        &fixture,
        &[
            "post",
            "--from",
            "alice",
            "--in",
            "team",
            "@dekopon shout ship",
        ],
        "SHIP it is.",
    )
    .await;
    let reply = read(&fixture, &["--in", "team"]).await;
    let answer = reply
        .lines()
        .find(|line| line.contains("SHIP it is."))
        .and_then(|line| line.split_whitespace().next())
        .expect("the answer has an id");
    let second = answered(
        &fixture,
        &[
            "post",
            "--from",
            "bob",
            "--in",
            "team",
            "--thread",
            answer,
            "@dekopon wait",
        ],
        "WAIT.",
    )
    .await;
    assert!(
        second.contains(&format!("in cteam, thread {}\n", posted(&first))),
        "{second}"
    );
    let seen: Vec<_> = fixture
        .prompt(2)
        .into_iter()
        .map(|(_, text)| text)
        .collect();
    assert!(
        seen.iter().any(|text| text.contains("shout ship")),
        "{seen:?}"
    );
    assert!(
        seen.iter().any(|text| text.contains("SHIP it is.")),
        "{seen:?}"
    );
    let result = fixture.tool_result("b");
    assert!(
        result.contains("cli-probe.reverse isn't granted"),
        "{result}"
    );
    assert!(result.contains("WAIT"), "{result}");
    let shown = read(&fixture, &["--in", "team", "--thread", posted(&first)]).await;
    let authors: Vec<_> = shown
        .lines()
        .filter_map(|line| Some(line.split_once(" (")?.1.split_once("): ")?.0))
        .collect();
    assert_eq!(
        authors,
        ["ualice", "udekopon", "ubob", "udekopon"],
        "{shown}"
    );
    for (principal, subject) in [
        ("\"alice\"", "\"drn:fauxlack:user:acme:ualice\""),
        ("\"bob\"", "\"drn:fauxlack:user:acme:ubob\""),
    ] {
        assert!(
            audit
                .find(
                    "broker.decision",
                    &[
                        ("capability.id", "cli-probe.upper"),
                        ("principal", principal),
                        ("subject", subject),
                        ("decision.allowed", "true"),
                        ("conversation.thread", &format!("{:?}", posted(&first))),
                    ],
                )
                .is_some(),
            "{principal}: {:#?}",
            audit.broker_records()
        );
    }
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_reaches_the_agent_and_the_agents_file_reaches_the_directory() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(
        vec![
            bash_tool_call("send", "httpprobe asset-send chat-asset:1"),
            final_answer("Here it is."),
            final_answer("Read it."),
        ],
        &timing(),
    )
    .await;
    let mut image = b"\x89PNG\r\n\x1a\n".to_vec();
    image.extend((0..200_000_u32).map(|index| index.to_le_bytes()[0]));
    let chart = fixture.directory.path().join("chart.png");
    fs::write(&chart, &image).expect("the file is written");
    let kept = fixture.directory.path().join("kept");
    let file = chart.to_str().expect("UTF-8");
    let directory = kept.to_str().expect("UTF-8");
    let told = answered(
        &fixture,
        &[
            "post",
            "--from",
            "alice",
            "--in",
            "dalice",
            "--file",
            file,
            "--out",
            directory,
            "send it back",
        ],
        "Here it is.",
    )
    .await;
    let (_, prompt) = fixture.prompt(0).pop().expect("a prompt");
    assert!(prompt.contains("chart.png (image/png"), "{prompt}");
    let saved = told
        .lines()
        .find_map(|line| line.strip_prefix("saved "))
        .unwrap_or_else(|| panic!("a saved file: {told}"));
    assert_eq!(fs::read(saved).expect("the saved file"), image);

    let again = fixture.directory.path().join("again");
    let shown = run(
        &fixture,
        &[
            "read",
            "--in",
            "dalice",
            "--out",
            again.to_str().expect("UTF-8"),
        ],
    )
    .await;
    assert_eq!(shown.status.code(), Some(0), "{}", err(&shown));
    assert_eq!(
        out(&shown)
            .matches(&format!("image/png, {} bytes]", image.len()))
            .count(),
        2,
        "{}",
        out(&shown)
    );
    let files: Vec<_> = err(&shown)
        .lines()
        .filter_map(|line| line.strip_prefix("saved "))
        .map(|path| fs::read(path).expect("a saved file"))
        .collect();
    assert_eq!(files, [image.clone(), image]);

    let blocked = fixture.directory.path().join("blocked");
    fs::create_dir(&blocked).expect("a directory");
    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o500)).expect("read only");
    let unsaved = run(
        &fixture,
        &[
            "read",
            "--in",
            "dalice",
            "--out",
            blocked.to_str().expect("UTF-8"),
        ],
    )
    .await;
    assert_eq!(unsaved.status.code(), Some(1), "{}", err(&unsaved));
    assert_eq!(out(&unsaved), out(&shown));
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ctrl_c_stops_the_turn_this_post_started() {
    let audit = Audit::exclusive().await;
    let fixture = boot_pretend(
        vec![
            bash_tool_call("a", "probe upper --text go; sleep 100; echo done"),
            final_answer("never sent"),
        ],
        &timing(),
    )
    .await;
    let mut asked = command(
        &fixture,
        &["post", "--from", "alice", "--in", "team", "@dekopon wait"],
    )
    .spawn()
    .expect("the command starts");
    read_steps_until(&mut asked, "udekopon ended [1] exit 0").await;
    interrupt(&asked);
    let stopped = wait(asked).await;
    assert_eq!(stopped.status.code(), Some(4), "{}", err(&stopped));
    assert!(
        err(&stopped).contains("Asked the gateway to stop this turn.\n"),
        "{}",
        err(&stopped)
    );
    assert!(
        err(&stopped)
            .lines()
            .last()
            .is_some_and(|line| line.starts_with("trace ")),
        "{}",
        err(&stopped)
    );
    assert!(
        audit
            .wait_for_gateway_event("gateway.session.cancelled")
            .await
    );
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn after_ctrl_c_a_post_prints_a_finished_answer_or_leaves() {
    use tokio::io::AsyncBufReadExt as _;

    enum Then {
        Answer,
        Silence,
        SecondInterrupt,
    }
    for (then, code, stdout, warned) in [
        (Then::Answer, 0, "Just done.\n", false),
        (Then::Silence, 4, "", true),
        (Then::SecondInterrupt, 4, "", false),
    ] {
        let directory = temporary();
        let socket = directory.path().join("pretend.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let mut child = command_at(
            &socket,
            &["post", "--from", "alice", "--in", "dalice", "hi"],
        )
        .spawn()
        .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut lines = tokio::io::BufReader::new(reader).lines();
        let post = lines.next_line().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&post).unwrap()["post"]["text"],
            "hi"
        );
        let posted = json!({"posted": {"id": "m1", "place": "dalice",
            "turns": [{"agent": "bot", "trace": "trace"}]}});
        writer
            .write_all(format!("{posted}\n").as_bytes())
            .await
            .unwrap();
        read_steps_until(&mut child, "posted m1 in dalice").await;
        interrupt(&child);
        let stop = lines.next_line().await.unwrap().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&stop).unwrap(), "stop");
        match then {
            Then::Answer => {
                let message = json!({"message": {"id": "m2", "author": "bot", "name": "bot",
                    "text": "Just done.", "files": []}});
                let ended = json!({"ended": {"outcome": "answered"}});
                writer
                    .write_all(format!("{message}\n{ended}\n").as_bytes())
                    .await
                    .unwrap();
            }
            Then::Silence => {}
            Then::SecondInterrupt => interrupt(&child),
        }
        let output = wait(child).await;
        assert_eq!(output.status.code(), Some(code), "{}", err(&output));
        assert_eq!(out(&output), stdout);
        assert!(err(&output).contains("Asked the gateway to stop this turn."));
        assert_eq!(err(&output).contains("may still run"), warned);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_is_killed_leaves_its_turn_running_and_read_shows_the_answer() {
    let _audit = Audit::unread().await;
    let hold = ModelHold::new();
    let fixture = boot_pretend(
        vec![final_answer("Still here.")],
        &Timing {
            model_hold: Some(hold.clone()),
            ..timing()
        },
    )
    .await;
    let mut asked = command(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "hello"],
    )
    .spawn()
    .expect("the command starts");
    hold.wait_until_entered().await;
    asked.kill().expect("the command is killed");
    asked.wait().expect("the command is reaped");
    hold.release();
    shown_in_time(&fixture, &["--in", "dalice"], "(udekopon): Still here.\n").await;
    fixture.shutdown().await;
}

async fn shown_in_time(fixture: &Fixture, place: &[&str], wanted: &str) -> String {
    let mut shown = String::new();
    for _ in 0..150 {
        shown = read(fixture, place).await;
        if shown.contains(wanted) {
            return shown;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{wanted} never came: {shown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_result_that_comes_after_the_command_ended_shows_in_its_thread() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(
        vec![
            bash_tool_call("a", "sleep 3 && probe upper --text green &"),
            final_answer("Started."),
            final_answer("It passes."),
        ],
        &Timing {
            jobs: true,
            ..timing()
        },
    )
    .await;
    let told = answered(
        &fixture,
        &[
            "post",
            "--from",
            "alice",
            "--in",
            "team",
            "@dekopon check it",
        ],
        "Started.",
    )
    .await;
    let place = ["--in", "team", "--thread", posted(&told)];
    let before = read(&fixture, &place).await;
    assert!(!before.contains("It passes."), "{before}");
    let shown = shown_in_time(&fixture, &place, "(udekopon): It passes.\n").await;
    assert!(shown.contains("(udekopon): Started.\n"), "{shown}");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_post_into_a_running_turn_joins_it_and_the_first_command_prints_the_answer() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_pretend(
        vec![final_answer("a draft"), final_answer("Both read.")],
        &Timing {
            model_hold: Some(hold.clone()),
            ..timing()
        },
    )
    .await;
    let post = ["post", "--from", "alice", "--in", "dalice"];
    let first = command(&fixture, &[&post[..], &["hello"]].concat())
        .spawn()
        .expect("the first command starts");
    hold.wait_until_entered().await;
    let second = command(&fixture, &[&post[..], &["and the tests"]].concat())
        .spawn()
        .expect("the second command starts");
    for _ in 0..3_000 {
        if audit
            .find("gateway.admission", &[("outcome", "\"steered\"")])
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    hold.release();
    let joined = wait(second).await;
    assert_eq!(joined.status.code(), Some(0), "{}", err(&joined));
    assert_eq!(out(&joined), "");
    assert!(err(&joined).contains("Joined the turn"), "{}", err(&joined));
    let answered = wait(first).await;
    assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
    assert_eq!(out(&answered), "a draft\n\nBoth read.\n");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_post_says_why_and_asks_no_model() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("never asked")], &timing()).await;
    let huge = fixture.directory.path().join("huge.bin");
    fs::File::create(&huge)
        .and_then(|file| file.set_len(200 * 1024 * 1024))
        .expect("a sparse file");
    let long = "x".repeat(17 * 1024);
    let oversized_line = "x".repeat(65 * 1024);
    let people = "--from takes one of: ualice (Alice), ubob (Bob), ucarol (Carol)";
    let unknown = "policy does not let drn:fauxlack:user:acme:ucarol use this agent here";
    let table: &[(&[&str], &[&str])] = &[
        (
            &["--from", "carol", "--in", "team", "@dekopon hi"],
            &[unknown],
        ),
        (
            &["--from", "carol", "--in", "gteam", "@dekopon hi"],
            &[unknown],
        ),
        (
            &["hi"],
            &[
                people,
                "--in takes one of: crandom (channel #random: Alice, Bob), cteam (channel #team:",
                "gteam (group: Alice, Bob, Carol, dekopon)",
                "dalice (direct message: Alice, dekopon)",
                "a text that mentions it: @dekopon (or <@udekopon>)",
            ],
        ),
        (
            &["--from", "zed", "--in", "nowhere", "hi"],
            &[
                "there is no person zed",
                people,
                "there is no place nowhere",
            ],
        ),
        (
            &["--from", "udekopon", "--in", "team", "hi"],
            &["udekopon is an agent's account"],
        ),
        (
            &["--from", "bob", "--in", "dalice", "hi"],
            &["ubob is not in dalice, whose people are Alice, dekopon"],
        ),
        (
            &["--from", "alice", "--in", "dalice", "--thread", "m1", "hi"],
            &["dalice has no threads"],
        ),
        (
            &["--from", "alice", "--in", "random", "--thread", "m1", "hi"],
            &["there is no thread m1 in crandom; it has none yet"],
        ),
        (
            &[
                "--from", "alice", "--in", "dalice", "--server", "globex", "hi",
            ],
            &["there is no server globex; --server takes one of: acme"],
        ),
        (
            &["--from", "alice", "--in", "dalice", " "],
            &["nothing to post"],
        ),
        (
            &["--from", "alice", "--in", "dalice", &long],
            &["the text is 17408 bytes"],
        ),
        (
            &["--from", "alice", "--in", "dalice", &oversized_line],
            &["this line is over 64 KiB"],
        ),
        (
            &[
                "--from",
                "alice",
                "--in",
                "dalice",
                "--file",
                huge.to_str().expect("UTF-8"),
                "hi",
            ],
            &["the files are 209715200 bytes", "huge.bin"],
        ),
    ];
    for (arguments, reasons) in table {
        let refused = run(&fixture, &[&["post"], *arguments].concat()).await;
        assert_eq!(refused.status.code(), Some(2), "{}", err(&refused));
        for reason in *reasons {
            assert!(
                err(&refused).contains(reason),
                "{reason}: {}",
                err(&refused)
            );
        }
    }
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    let mut bare = command(&fixture, &["post"]);
    let mut waiting = bare.stdin(Stdio::piped()).spawn().expect("it starts");
    let open = waiting.stdin.take();
    let listed = wait(waiting).await;
    drop(open);
    assert_eq!(listed.status.code(), Some(2), "{}", err(&listed));
    assert!(err(&listed).contains(people), "{}", err(&listed));
    let missing = run(&fixture, &["read", "--in", "nowhere"]).await;
    assert_eq!(missing.status.code(), Some(2));
    assert!(
        err(&missing).contains("there is no place nowhere"),
        "{}",
        err(&missing)
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_that_mentions_no_agent_is_posted_and_says_how_to_mention_one() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("never asked")], &timing()).await;
    for (place, told) in [
        (
            "team",
            "This text mentions no agent, so nothing answers. In a channel, thread or group an agent answers only a text that mentions it: @dekopon (or <@udekopon>)",
        ),
        ("gteam", "This text mentions no agent"),
        ("random", "No agent is in crandom, so nothing answers."),
    ] {
        let output = run(
            &fixture,
            &["post", "--from", "alice", "--in", place, "just us"],
        )
        .await;
        assert_eq!(output.status.code(), Some(0), "{}", err(&output));
        assert_eq!(out(&output), "");
        assert!(err(&output).contains(told), "{}", err(&output));
        let shown = read(&fixture, &["--in", place]).await;
        assert!(shown.ends_with(" Alice (ualice): just us\n"), "{shown}");
    }
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_empties_the_pretend_chat_and_never_repeats_an_id() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("Noted.")], &timing()).await;
    let post = ["post", "--from", "alice", "--in", "team"];
    let before = answered(
        &fixture,
        &[&post[..], &["@dekopon the word is plum"]].concat(),
        "Noted.",
    )
    .await;
    let directory = fixture.shutdown().await;
    let fixture = boot_with(
        directory,
        vec![final_answer("What word?")],
        "plain",
        false,
        &timing(),
    )
    .await;
    assert_eq!(read(&fixture, &["--in", "team"]).await, "");
    let gone = run(
        &fixture,
        &[&post[..], &["--thread", posted(&before), "@dekopon hi"]].concat(),
    )
    .await;
    assert_eq!(gone.status.code(), Some(2), "{}", err(&gone));
    let after = answered(
        &fixture,
        &[&post[..], &["@dekopon which word?"]].concat(),
        "What word?",
    )
    .await;
    let number = |told: &str| {
        posted(told)
            .trim_start_matches('m')
            .parse::<u64>()
            .expect("a number")
    };
    assert!(number(&after) > number(&before) + 1);
    let prompt = fixture.prompt(0);
    assert!(
        !prompt.iter().any(|(_, text)| text.contains("plum")),
        "{prompt:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reload_keeps_the_pretend_chat_and_a_changed_one_waits_for_a_restart() {
    let audit = Audit::exclusive().await;
    let fixture = boot_pretend(vec![final_answer("one"), final_answer("two")], &timing()).await;
    let post = ["post", "--from", "alice", "--in", "dalice"];
    answered(&fixture, &[&post[..], &["first"]].concat(), "one").await;
    let path = fixture.directory.path().join("dekopon-gatewayd.json");
    let mut document: Value =
        serde_json::from_slice(&fs::read(&path).expect("settings")).expect("JSON");
    document["routes"]["/fauxlack/acme-chat/dm"]["limits"] = json!({"maxSteps": 3});
    write_owner_only(&path, &serde_json::to_vec(&document).expect("JSON"));
    assert!(audit.wait_for_gateway_event("gateway.reload.applied").await);
    answered(&fixture, &[&post[..], &["second"]].concat(), "two").await;
    let shown = read(&fixture, &["--in", "dalice"]).await;
    assert!(shown.contains("first") && shown.contains("two"), "{shown}");

    document["fauxlack"]["servers"][0]["users"][0]["name"] = json!("Alicia");
    write_owner_only(&path, &serde_json::to_vec(&document).expect("JSON"));
    assert!(audit.wait_for_gateway_event("gateway.reload.refused").await);
    let kept = read(&fixture, &["--in", "dalice"]).await;
    assert_eq!(kept, shown);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_commands_in_the_help_and_the_readme_run_as_printed_on_the_sample_settings() {
    let _audit = Audit::unread().await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let parent = temporary();
    let setup = parent.path().join("setup");
    let rendered = Command::new("python3")
        .arg(root.join("examples/native-readonly/render.py"))
        .arg(&setup)
        .output()
        .expect("python3 renders the sample");
    assert!(rendered.status.success(), "{}", err(&rendered));
    let model = spawn_model(
        vec![
            shout("help", "hello"),
            final_answer("HELLO"),
            shout("readme", "hello"),
            final_answer("HELLO"),
            bash_tool_call("refused", "probe reverse --text hello"),
            final_answer("cli-probe.reverse isn't granted in this chat."),
        ],
        Duration::ZERO,
        None,
        None,
    );
    let settings = setup.join("gatewayd.yaml");
    let mut document: Value =
        serde_yaml::from_slice(&fs::read(&settings).expect("settings")).expect("YAML");
    document["models"] = json!({"stand-in": {
        "kind": "openaiCompatible",
        "endpoint": model.endpoint,
        "model": "stand-in",
        "timeoutMs": 30_000,
        "classes": ["reasoning"]
    }});
    write_owner_only(&settings, &serde_json::to_vec(&document).expect("JSON"));
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-gatewayd").into());
    let (stop_broker, broker_stopped) = oneshot::channel::<()>();
    let mut broker = tokio::spawn(dekopon_brokerd::run(
        setup.join("broker.yaml"),
        async move { broker_stopped.await.expect("the test stops the broker") },
        dekopon_brokerd::ShutdownDeadline::default(),
    ));
    wait_for_socket(&setup.join("broker.sock"), &mut broker).await;
    let (stop_gateway, gateway_stopped) = oneshot::channel::<()>();
    let mut gateway = tokio::spawn(dekopon_gatewayd::run(
        settings,
        futures_util::stream::once(async move {
            gateway_stopped.await.expect("the test stops the gateway")
        }),
        Duration::ZERO,
        32,
    ));
    let socket = setup.join("fauxlack.sock");
    wait_for_socket(&socket, &mut gateway).await;

    let binary = Path::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    let help = Command::new(binary)
        .args(["fauxlack", "--help"])
        .output()
        .expect("the help prints");
    let readme = fs::read_to_string(root.join("README.md")).expect("the README");
    let posts = |text: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| {
                line.trim_start()
                    .strip_prefix("dekopon-gatewayd fauxlack post ")
            })
            .map(ToOwned::to_owned)
            .collect()
    };
    let (shown, started) = (posts(out(&help)), posts(&readme));
    let [greeting, refusal] = started.as_slice() else {
        panic!("the README's first message and its refusal: {started:?}");
    };
    for (example, answer, exit) in [
        (&shown[0], "HELLO\n", "exit 0"),
        (greeting, "HELLO\n", "exit 0"),
        (
            refusal,
            "cli-probe.reverse isn't granted in this chat.\n",
            "exit 127",
        ),
    ] {
        let mut shell = Command::new("sh");
        shell
            .arg("-c")
            // The test names its gateway, because the machine may run others.
            .arg(format!(
                "'{}' fauxlack post --socket '{}' {example}",
                binary.display(),
                socket.display()
            ))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = finish(shell).await;
        assert_eq!(output.status.code(), Some(0), "{}", err(&output));
        assert_eq!(out(&output), answer);
        assert!(
            err(&output).contains(&format!("udekopon ended [1] {exit}")),
            "{}",
            err(&output)
        );
    }
    let prompts = serde_json::to_string(&*model.prompts.lock()).expect("prompts serialize");
    assert!(
        prompts.contains(
            "cli-probe.reverse isn't granted in this chat. Granted here: cli-probe.upper."
        ),
        "{prompts}"
    );
    let mut unnamed = Command::new(binary);
    unnamed
        .args(["fauxlack", "post", "--socket"])
        .arg(&socket)
        .args(["--from", "carol", "--in", "team", "@dekopon hello"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let unnamed = finish(unnamed).await;
    assert_eq!(unnamed.status.code(), Some(2), "{}", err(&unnamed));
    assert!(
        err(&unnamed)
            .contains("policy does not let drn:fauxlack:user:acme:ucarol use this agent here"),
        "{}",
        err(&unnamed)
    );
    assert_eq!(model.requests.load(Ordering::SeqCst), 6);
    stop_gateway.send(()).expect("the gateway runs");
    gateway
        .await
        .expect("the gateway joins")
        .expect("the gateway stops cleanly");
    stop_broker.send(()).expect("the broker runs");
    broker
        .await
        .expect("the broker joins")
        .expect("the broker stops cleanly");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_gateway_refuses_posts_and_stops_and_still_delivers_the_running_answer() {
    let _audit = Audit::unread().await;
    let hold = ModelHold::new();
    let mut fixture = boot_pretend(
        vec![final_answer("Just in time."), final_answer("Me too.")],
        &Timing {
            model_hold: Some(hold.clone()),
            shutdown_grace_ms: Some(30_000),
            ..timing()
        },
    )
    .await;
    let running = command(
        &fixture,
        &["post", "--from", "alice", "--in", "team", "@dekopon hello"],
    )
    .spawn()
    .expect("the command starts");
    hold.wait_until_entered().await;
    let mut interrupted = command(
        &fixture,
        &["post", "--from", "bob", "--in", "gteam", "@dekopon hello"],
    )
    .spawn()
    .expect("the command starts");
    read_steps_until(&mut interrupted, "posted m").await;
    let mut uploading = tokio::net::UnixStream::connect(fixture.socket())
        .await
        .expect("the socket takes an upload");
    let begun = json!({"post": {
        "from": "alice",
        "place": {"server": null, "id": "dalice", "thread": null},
        "text": "read it",
        "files": [{"name": "a.txt", "bytes": 1}],
        "contents": false
    }});
    uploading
        .write_all(format!("{begun}\n").as_bytes())
        .await
        .expect("the upload begins");

    std::mem::replace(&mut fixture.stop_gateway, oneshot::channel().0)
        .send(())
        .expect("the gateway runs");
    let mut stopping = false;
    for _ in 0..100 {
        let quiet = ["post", "--from", "alice", "--in", "random", "just us"];
        stopping = run(&fixture, &quiet).await.status.code() == Some(2);
        if stopping {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(stopping, "posts are still taken");
    for (person, place) in [("bob", "team"), ("alice", "dalice")] {
        let refused = run(
            &fixture,
            &["post", "--from", person, "--in", place, "@dekopon lost?"],
        )
        .await;
        assert_eq!(refused.status.code(), Some(2), "{}", err(&refused));
        assert!(
            err(&refused).contains("the gateway is stopping"),
            "{}",
            err(&refused)
        );
        let shown = read(&fixture, &["--in", place]).await;
        assert!(!shown.contains("lost?"), "{shown}");
    }
    uploading
        .write_all(b"{\"data\":\"YQ==\"}\n")
        .await
        .expect("the upload ends");
    let mut told = String::new();
    tokio::time::timeout(Duration::from_secs(30), uploading.read_to_string(&mut told))
        .await
        .expect("the upload is answered")
        .expect("a line");
    let told: Value = serde_json::from_str(&told).expect("one line");
    assert!(
        told["refused"]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("the gateway is stopping")),
        "{told}"
    );
    interrupt(&interrupted);
    let interrupted = wait(interrupted).await;
    assert_eq!(interrupted.status.code(), Some(2), "{}", err(&interrupted));
    assert!(
        err(&interrupted).contains("already stopping and takes no stop"),
        "{}",
        err(&interrupted)
    );

    hold.release();
    let running = wait(running).await;
    assert_eq!(running.status.code(), Some(0), "{}", err(&running));
    assert_eq!(out(&running), "Just in time.\n");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn files_a_running_turn_needs_are_kept_and_more_than_fit_are_refused_until_it_ends() {
    let _audit = Audit::unread().await;
    let hold = ModelHold::new();
    let fixture = boot_pretend(
        vec![
            bash_tool_call("send", "httpprobe asset-send chat-asset:1"),
            final_answer("Here it is."),
            final_answer("Yours too."),
        ],
        &Timing {
            model_hold: Some(hold.clone()),
            ..timing()
        },
    )
    .await;
    let image = b"\x89PNG\r\n\x1a\n".to_vec();
    let chart = fixture.directory.path().join("chart.png");
    fs::write(&chart, &image).expect("the file is written");
    let chart = chart.to_str().expect("UTF-8");
    let big = fixture.directory.path().join("big.txt");
    fs::write(&big, vec![b'x'; 17 * 1024 * 1024]).expect("the file is written");
    let big = big.to_str().expect("UTF-8");
    let post = |person: &'static str, place: &'static str| {
        [
            "post",
            "--from",
            person,
            "--in",
            place,
            "--file",
            chart,
            "--file",
            big,
            "@dekopon read it",
        ]
    };
    let mut asked = command(&fixture, &post("alice", "dalice"))
        .spawn()
        .expect("the command starts");
    hold.wait_until_entered().await;
    // The turn alone keeps the file once its command is gone.
    asked.kill().expect("the command is killed");
    asked.wait().expect("the command is reaped");
    let refused = run(&fixture, &post("bob", "gteam")).await;
    assert_eq!(refused.status.code(), Some(3), "{}", err(&refused));
    assert!(
        err(&refused).contains("running turns hold the 32 MiB of files"),
        "{}",
        err(&refused)
    );
    hold.release();
    let shown = shown_in_time(&fixture, &["--in", "dalice"], "(udekopon): Here it is.\n").await;
    let sent = format!("image/png, {} bytes]\n", image.len());
    assert_eq!(shown.matches(&sent).count(), 2, "{shown}");
    answered(&fixture, &post("bob", "gteam"), "Yours too.").await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_reaches_the_agent_and_only_the_answer_reaches_stdout() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![
        json!({"choices": [{"message": {"role": "assistant", "content": null, "tool_calls": [{
            "id": "call-1",
            "type": "function",
            "function": {"name": "fetch_chat_asset", "arguments": "{\"id\":1}"}
        }]}}]}),
        final_answer("The risk is this.\nAnd that."),
    ])
    .await;
    let file = fixture.directory.path().join("diff.txt");
    std::fs::write(&file, "+ a line only the attached diff has\n").expect("the file is written");
    answered(
        &fixture,
        &[
            "post",
            "--from",
            "alice",
            "--in",
            "dalice",
            "--file",
            file.to_str().unwrap(),
            "What would bite us here?",
        ],
        "The risk is this.\nAnd that.",
    )
    .await;
    let (_, prompt) = fixture.prompt(0).pop().expect("a prompt");
    assert!(prompt.contains("What would bite us here?"), "{prompt}");
    assert!(prompt.contains("diff.txt"), "{prompt}");
    let seen = serde_json::to_string(&*fixture.model_prompts.lock()).expect("prompts serialize");
    assert!(
        seen.contains("+ a line only the attached diff has"),
        "{seen}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_takes_a_sent_file_on_a_gateway_that_stores_none() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![
        bash_tool_call("call-1", "probe upper --text chat-asset:1 && echo took it"),
        final_answer("Done."),
    ])
    .await;
    let file = fixture.directory.path().join("logo.svg");
    std::fs::write(&file, "<svg/>").expect("the file is written");
    answered(
        &fixture,
        &[
            "post",
            "--from",
            "alice",
            "--in",
            "dalice",
            "--file",
            file.to_str().unwrap(),
            "use it",
        ],
        "Done.",
    )
    .await;
    let result = fixture.tool_result("call-1");
    assert!(result.contains("took it"), "{result}");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_terminal_posting_stop_in_the_same_direct_message_ends_the_turn() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_held(vec![final_answer("never sent")], &hold).await;
    let first = command(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "wait"],
    )
    .spawn()
    .unwrap();
    hold.wait_until_entered().await;
    let stopping = run(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "stop"],
    )
    .await;
    let stopped = wait(first).await;
    hold.release();
    assert_eq!(stopped.status.code(), Some(4), "{}", err(&stopped));
    assert_eq!(
        out(&stopped),
        "Stopped. Anything I already did was not undone.\n"
    );
    assert_eq!(stopping.status.code(), Some(4), "{}", err(&stopping));
    assert_eq!(audit.agent_turns(), 1);
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_and_a_timeout_have_distinct_exit_codes() {
    let _audit = Audit::unread().await;
    for (response, model_hold, code) in [
        (
            json!({"choices": [{"message": {"role": "assistant"}}]}),
            None,
            1,
        ),
        (final_answer("too late"), Some(ModelHold::new()), 5),
    ] {
        let fixture = boot_pretend(
            vec![response],
            &Timing {
                max_duration_ms: Some(1_000),
                model_hold: model_hold.clone(),
                ..Timing::default()
            },
        )
        .await;
        let output = run(
            &fixture,
            &["post", "--from", "alice", "--in", "dalice", "hello"],
        )
        .await;
        if let Some(hold) = model_hold {
            hold.release();
        }
        assert_eq!(output.status.code(), Some(code), "{}", err(&output));
        assert!(
            err(&output)
                .lines()
                .last()
                .and_then(|line| line.strip_prefix("trace "))
                .is_some_and(|id| id.len() == 32)
        );
        fixture.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_past_the_waiting_line_is_told_the_gateway_is_full() {
    let _audit = Audit::unread().await;
    let hold = ModelHold::new();
    let fixture = boot_pretend(
        vec![final_answer("done"), final_answer("done")],
        &Timing {
            model_hold: Some(hold.clone()),
            max_concurrent_sessions: Some(1),
            ..timing()
        },
    )
    .await;
    let first = command(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "work"],
    )
    .spawn()
    .unwrap();
    hold.wait_until_entered().await;
    let asked = async |place: &str| {
        run(
            &fixture,
            &[
                "post",
                "--from",
                "alice",
                "--in",
                place,
                "@dekopon more work",
            ],
        )
        .await
    };
    {
        let (mut second, mut third) = (Box::pin(asked("team")), Box::pin(asked("gteam")));
        let (refused, waiting) = tokio::select! {
            refused = &mut second => (refused, third),
            refused = &mut third => (refused, second),
        };
        assert_eq!(refused.status.code(), Some(3), "{}", err(&refused));
        hold.release();
        assert_eq!(wait(first).await.status.code(), Some(0));
        let answered = waiting.await;
        assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
        assert_eq!(out(&answered).trim_end(), "done");
    }
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn file_chunks_and_empty_files_round_trip_in_order_without_replacing_files() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![final_answer("Read.")], &timing()).await;
    let kept = fixture.directory.path().join("saved");
    fs::create_dir(&kept).unwrap();
    fs::write(kept.join("noise.bin"), b"keep me").unwrap();
    let files = [
        (
            "noise.bin",
            (0..300_001_u32).map(|n| (n % 251) as u8).collect(),
        ),
        ("empty.txt", Vec::new()),
        ("diff.txt", b"+ one line\n".to_vec()),
    ];
    let mut posting = command(&fixture, &["post", "--from", "alice", "--in", "dalice"]);
    for (name, data) in &files {
        let path = fixture.directory.path().join(name);
        fs::write(&path, data).unwrap();
        posting.arg("--file").arg(path);
    }
    let posted = finish(posting).await;
    assert_eq!(posted.status.code(), Some(0), "{}", err(&posted));
    let mut reading = command(&fixture, &["read", "--in", "dalice"]);
    reading.arg("--out").arg(&kept);
    let shown = finish(reading).await;
    assert_eq!(shown.status.code(), Some(0), "{}", err(&shown));
    let saved: Vec<_> = err(&shown)
        .lines()
        .filter_map(|line| line.strip_prefix("saved "))
        .map(PathBuf::from)
        .collect();
    assert_eq!(
        saved,
        ["noise-2.bin", "empty.txt", "diff.txt"].map(|name| kept.join(name))
    );
    assert_eq!(fs::read(kept.join("noise.bin")).unwrap(), b"keep me");
    for (path, (_, data)) in saved.iter().zip(files) {
        assert!(fs::read(path).unwrap() == data);
    }
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_command_of_a_turn_prints_a_line_when_it_starts_and_when_it_ends() {
    let _audit = Audit::unread().await;
    let fixture = boot_pretend(vec![
        bash_tool_call(
            "call-1",
            "word='two words'; probe upper --text \"$word\"; probe upper --colour red; probe upper --text last",
        ),
        final_answer("Done."),
    ], &timing()).await;
    let told = answered(
        &fixture,
        &["post", "--from", "alice", "--in", "dalice", "run them"],
        "Done.",
    )
    .await;
    let steps: Vec<_> = told.lines().collect();
    assert_eq!(steps.len(), 8, "{told}");
    for (index, (typed, exit)) in [
        ("probe upper --text 'two words'", 0),
        ("probe upper --colour red", 2),
        ("probe upper --text last", 0),
    ]
    .into_iter()
    .enumerate()
    {
        let id = index + 1;
        assert_eq!(
            steps[2 * index + 1],
            format!("udekopon runs [{id}] {typed}")
        );
        assert!(
            steps[2 * id]
                .strip_prefix(&format!("udekopon ended [{id}] exit {exit}, "))
                .and_then(|time| time.strip_suffix(" ms"))
                .is_some_and(|time| time.parse::<u64>().is_ok()),
            "{told}"
        );
    }
    fixture.shutdown().await;
}
