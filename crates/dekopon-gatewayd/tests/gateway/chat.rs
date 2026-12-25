use std::{
    io::{BufRead as _, BufReader, Read as _, Write as _},
    path::Path,
    process::{Command, Output, Stdio},
    sync::atomic::Ordering,
    time::Duration,
};

use serde_json::{Value, json};

use super::{
    Audit, Fixture, Indicators, MAPPED_SUBJECT, ModelHold, OTHER_MAPPED_SUBJECT, Timing,
    UNMAPPED_SUBJECT, bash_tool_call, boot, boot_held, boot_with, field, final_answer, has,
    temporary,
};

const STRANGER: &str = "drn:tel:number::15550000009";

fn command(socket: &Path, subject: &str, conversation: &str) -> Command {
    let mut command = unnamed(socket, conversation);
    command.args(["--as", subject]);
    command
}

fn unnamed(socket: &Path, conversation: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    command
        .args(["chat", "-c", conversation, "--socket"])
        .arg(socket)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

pub(super) async fn finish(mut command: Command) -> Output {
    let child = command.spawn().expect("the command starts");
    wait(child).await
}

pub(super) async fn wait(child: std::process::Child) -> Output {
    tokio::time::timeout(
        Duration::from_secs(60),
        tokio::task::spawn_blocking(move || child.wait_with_output()),
    )
    .await
    .expect("the command ends")
    .expect("the wait joins")
    .expect("the command is reaped")
}

pub(super) fn out(output: &Output) -> &str {
    std::str::from_utf8(&output.stdout).expect("UTF-8 stdout")
}

pub(super) fn err(output: &Output) -> &str {
    std::str::from_utf8(&output.stderr).expect("UTF-8 stderr")
}

fn trace(output: &Output) -> &str {
    err(output)
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("trace "))
        .unwrap_or_else(|| panic!("stderr opens with the trace: {}", err(output)))
}

async fn pipe(socket: &Path, input: Vec<u8>) -> (Option<i32>, Vec<Value>) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    command
        .args(["chat", "--pipe", "--socket"])
        .arg(socket)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = command.spawn().expect("the relay starts");
    let mut stdin = child.stdin.take().expect("a stdin");
    let writing = tokio::task::spawn_blocking(move || stdin.write_all(&input));
    let output = wait(child).await;
    writing
        .await
        .expect("the writer joins")
        .expect("input relays");
    let lines = output
        .stdout
        .lines()
        .map(|line| serde_json::from_str(&line.expect("a line")).expect("every line is JSON"))
        .collect();
    (output.status.code(), lines)
}

fn endings(lines: &[Value]) -> Vec<&str> {
    lines
        .iter()
        .filter_map(|line| line["outcome"].as_str())
        .collect()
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
    let mut command = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    command
        .arg("--file")
        .arg(&file)
        .arg("What would bite us here?");
    let output = finish(command).await;
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(out(&output), "The risk is this.\nAnd that.\n");
    assert_eq!(trace(&output).len(), 32);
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
    let mut command = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    command.arg("--file").arg(&file).arg("use it");
    let output = finish(command).await;
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    let result = fixture.tool_result("call-1");
    assert!(result.contains("took it"), "{result}");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_name_in_capitals_is_the_same_conversation() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![final_answer("one"), final_answer("two")]).await;
    for (name, said) in [
        ("PR-1445", "first question"),
        ("pr-1445", "second question"),
    ] {
        let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, name);
        asked.arg(said);
        let answered = finish(asked).await;
        assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
    }
    let second = fixture.prompt(1);
    assert!(
        second
            .iter()
            .any(|(_, text)| text.contains("first question")),
        "{second:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_exits_1_and_keeps_stdout_empty() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![
        json!({"choices": [{"message": {"role": "assistant"}}]}),
    ])
    .await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    asked.arg("hello");
    let failed = finish(asked).await;
    assert_eq!(failed.status.code(), Some(1), "{}", err(&failed));
    assert_eq!(out(&failed), "");
    assert_eq!(trace(&failed).len(), 32);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_the_gateway_leaves_unanswered_exits_1() {
    let directory = temporary();
    let socket = directory.path().join("dev.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("a socket");
    let gateway = tokio::task::spawn_blocking(move || {
        let (mut stream, _) = listener.accept().expect("the relay connects");
        let mut request = String::new();
        BufReader::new(&stream)
            .read_line(&mut request)
            .expect("a request");
        stream
            .write_all(b"{\"status\":\"working\",\"traceId\":\"0\"}\n")
            .expect("progress is written");
    });
    let (code, lines) = pipe(&socket, b"{}\n".to_vec()).await;
    gateway.await.expect("the gateway joins");
    assert_eq!(code, Some(1));
    assert_eq!(lines.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_terminal_steers_the_turn_and_the_first_prints_the_answer() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_held(
        vec![final_answer("a draft"), final_answer("Both read.")],
        &hold,
    )
    .await;
    let socket = fixture.socket();
    let mut first = command(&socket, MAPPED_SUBJECT, "review");
    let first = first
        .arg("What would bite us here?")
        .spawn()
        .expect("the first terminal starts");
    hold.wait_until_entered().await;

    let mut steer = command(&socket, MAPPED_SUBJECT, "review");
    let steer = steer
        .arg("Only the tests, please.")
        .spawn()
        .expect("the second terminal starts");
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
    let steered = wait(steer).await;
    assert_eq!(steered.status.code(), Some(0), "{}", err(&steered));
    assert_eq!(out(&steered), "");
    assert!(
        err(&steered).contains("Joined the turn"),
        "{}",
        err(&steered)
    );
    let answered = wait(first).await;
    assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
    assert_eq!(out(&answered), "a draft\n\nBoth read.\n");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_the_turn_another_terminal_is_waiting_for() {
    stop_from_another_terminal("--stop", 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_only_says_stop_ends_as_stopped() {
    stop_from_another_terminal("stop", 4).await;
}

async fn stop_from_another_terminal(word: &str, code: i32) {
    let _audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_held(vec![final_answer("never sent")], &hold).await;
    let socket = fixture.socket();
    let mut first = command(&socket, MAPPED_SUBJECT, "review");
    let first = first
        .arg("What would bite us here?")
        .spawn()
        .expect("the first terminal starts");
    hold.wait_until_entered().await;

    let mut stop = command(&socket, MAPPED_SUBJECT, "Review");
    stop.arg(word);
    let stopping = finish(stop).await;
    assert_eq!(stopping.status.code(), Some(code), "{}", err(&stopping));

    let stopped = wait(first).await;
    hold.release();
    assert_eq!(stopped.status.code(), Some(4), "{}", err(&stopped));
    assert_eq!(out(&stopped), "");
    assert!(err(&stopped).contains("Stopped."), "{}", err(&stopped));
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_past_the_waiting_line_is_told_the_gateway_is_full() {
    let _audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![final_answer("done"), final_answer("done")],
        "plain",
        false,
        &Timing {
            model_hold: Some(hold.clone()),
            max_concurrent_sessions: Some(1),
            ..Timing::default()
        },
    )
    .await;
    let socket = fixture.socket();
    let asked = async |conversation: &'static str| {
        let mut command = command(&socket, MAPPED_SUBJECT, conversation);
        command.arg("more work");
        finish(command).await
    };
    let mut first = command(&socket, MAPPED_SUBJECT, "one");
    let first = first.arg("work").spawn().expect("the first turn starts");
    hold.wait_until_entered().await;
    let (mut second, mut third) = (Box::pin(asked("two")), Box::pin(asked("three")));
    let (refused, waiting) = tokio::select! {
        refused = &mut second => (refused, third),
        refused = &mut third => (refused, second),
    };
    assert_eq!(refused.status.code(), Some(3), "{}", err(&refused));
    assert_eq!(out(&refused), "");
    hold.release();
    assert_eq!(wait(first).await.status.code(), Some(0));
    let answered = waiting.await;
    assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
    assert_eq!(out(&answered).trim_end(), "done");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_out_of_time_exits_differently_from_a_stopped_one() {
    let _audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![final_answer("too late")],
        "plain",
        false,
        &Timing {
            model_hold: Some(hold.clone()),
            max_duration_ms: Some(1_000),
            ..Timing::default()
        },
    )
    .await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    asked.arg("take your time");
    let ended = finish(asked).await;
    hold.release();
    assert_eq!(ended.status.code(), Some(5), "{}", err(&ended));
    assert_eq!(out(&ended), "");
    fixture.shutdown().await;
}

async fn refused(fixture: &Fixture, command: Command, reason: &str) -> Output {
    let output = finish(command).await;
    assert_eq!(output.status.code(), Some(2), "{}", err(&output));
    assert_eq!(out(&output), "");
    assert!(err(&output).contains(reason), "{}", err(&output));
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    output
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_message_says_why_and_asks_no_model() {
    let audit = Audit::exclusive().await;
    let fixture = boot(vec![final_answer("never asked")]).await;
    let socket = fixture.socket();

    let mut unlisted = command(&socket, STRANGER, "review");
    unlisted.arg("hello");
    let unlisted = refused(&fixture, unlisted, "not listed in allowedSubjects").await;
    let rejected = audit
        .records()
        .into_iter()
        .find(|record| has(record, "event", "\"gateway_local_request_rejected\""))
        .expect("the refusal is logged");
    assert_eq!(field(&rejected, "subject"), Some(STRANGER));
    assert_eq!(trace(&unlisted).len(), 32);

    for word in ["hello", "--stop"] {
        let mut nobody = unnamed(&socket, "review");
        nobody.arg(word);
        let nobody = refused(&fixture, nobody, "say who you are: --as SUBJECT").await;
        assert!(!err(&nobody).contains(MAPPED_SUBJECT), "{}", err(&nobody));
    }

    let mut unmapped = command(&socket, UNMAPPED_SUBJECT, "review");
    unmapped.arg("hello");
    refused(&fixture, unmapped, "my operator has let in").await;

    for word in ["hello", "--stop"] {
        let mut misnamed = command(&socket, MAPPED_SUBJECT, "my review");
        misnamed.arg(word);
        refused(&fixture, misnamed, "may hold only a-z, 0-9").await;
    }

    for bytes in [16 * 1024, 100 * 1024] {
        let mut long = command(&socket, MAPPED_SUBJECT, "review");
        long.arg("x".repeat(bytes));
        refused(&fixture, long, "file").await;
    }

    let mut empty = command(&socket, MAPPED_SUBJECT, "review");
    empty.arg(" ");
    refused(&fixture, empty, "nothing to do").await;

    let huge = fixture.directory.path().join("huge.bin");
    std::fs::File::create(&huge)
        .and_then(|file| file.set_len(200 * 1024 * 1024))
        .expect("a sparse file");
    let mut oversized = command(&socket, MAPPED_SUBJECT, "review");
    oversized.arg("--file").arg(&huge).arg("read this");
    refused(&fixture, oversized, "huge.bin is 209715200 bytes").await;

    let missing = temporary();
    let mut nowhere = command(&missing.path().join("no.sock"), MAPPED_SUBJECT, "review");
    nowhere.arg("hello");
    refused(&fixture, nowhere, "is the gateway running?").await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_relay_answers_every_line_and_keeps_the_connection_after_a_refusal() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![final_answer("still here")]).await;
    let file_text = "eA==";
    let input = [
        json!({"subject": MAPPED_SUBJECT, "text": "hi", "colour": "red"}).to_string(),
        "not json".to_owned(),
        " ".to_owned(),
        json!({"subject": MAPPED_SUBJECT, "text": "hi",
            "conversation": {"kind": "directMessage", "id": "PR-1445"}})
        .to_string(),
        json!({"subject": MAPPED_SUBJECT, "text": "hi",
            "conversation": {"kind": "thread", "id": "review", "thread": "1"}})
        .to_string(),
        "x".repeat(70 * 1024),
        json!({"subject": MAPPED_SUBJECT, "text": "hi", "stop": true}).to_string(),
        json!({"subject": MAPPED_SUBJECT, "listen": true, "stop": true}).to_string(),
        json!({"subject": MAPPED_SUBJECT, "text": "hi",
            "conversation": {"kind": "channel", "id": "nowhere"}})
        .to_string(),
        json!({"subject": MAPPED_SUBJECT, "files": [{"name": "a", "bytes": 4}]}).to_string(),
        json!({"data": "!"}).to_string(),
        json!({"data": file_text}).to_string(),
        json!({"subject": MAPPED_SUBJECT, "text": "are you there?"}).to_string(),
    ]
    .join("\n");
    let (code, lines) = pipe(&fixture.socket(), input.into_bytes()).await;
    assert_eq!(code, Some(0));
    assert!(lines.iter().all(|line| line["traceId"].is_string()));
    let endings = endings(&lines);
    assert_eq!(endings.len(), 11, "{lines:?}");
    assert_eq!(
        endings
            .iter()
            .filter(|outcome| **outcome == "refused")
            .count(),
        10
    );
    let said: Vec<_> = lines
        .iter()
        .filter_map(|line| line["reply"].as_str())
        .collect();
    for reason in [
        "colour",
        "not a request",
        "line is blank",
        "may hold only a-z, 0-9",
        "over 64 KiB",
        "A stop carries no text",
        "No route takes this conversation",
        "is not base64",
        "still here",
    ] {
        assert!(
            said.iter().any(|reply| reply.contains(reason)),
            "{reason}: {said:?}"
        );
    }
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 1);
    let unknown = json!({"subject": MAPPED_SUBJECT, "text": "hi", "colour": "red"}).to_string();
    let (code, _) = pipe(&fixture.socket(), unknown.into_bytes()).await;
    assert_eq!(code, Some(2));
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn json_prints_the_connections_own_lines() {
    let _audit = Audit::exclusive().await;
    let fixture = boot(vec![final_answer("Two would.")]).await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    asked.arg("--json").arg("-");
    asked.stdin(Stdio::piped());
    let mut child = asked.spawn().expect("the command starts");
    child
        .stdin
        .take()
        .expect("a stdin")
        .write_all(b"would the tests catch it?\n")
        .expect("the message is written");
    let output = wait(child).await;
    assert_eq!(output.status.code(), Some(0));
    let lines: Vec<Value> = BufReader::new(output.stdout.as_slice())
        .lines()
        .map(|line| serde_json::from_str(&line.expect("a line")).expect("every line is JSON"))
        .collect();
    assert_eq!(endings(&lines), ["answered"]);
    assert!(lines.iter().all(|line| line["traceId"].is_string()));
    assert!(lines.iter().any(|line| line["reply"] == "Two would."));
    let (_, prompt) = fixture.prompt(0).pop().expect("a prompt");
    assert!(prompt.contains("would the tests catch it?"), "{prompt}");
    fixture.shutdown().await;
}

fn json_lines(output: &Output) -> Vec<Value> {
    out(output)
        .lines()
        .map(|line| serde_json::from_str(line).expect("every line is JSON"))
        .collect()
}

fn replies(lines: &[Value]) -> Vec<&str> {
    lines
        .iter()
        .filter_map(|line| line["reply"].as_str())
        .collect()
}

async fn boot_with_jobs(responses: Vec<Value>) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        false,
        &Timing {
            jobs: true,
            ..Timing::default()
        },
    )
    .await
}

fn job(id: &str) -> Value {
    bash_tool_call(id, "sleep 3 && probe upper --text green &")
}

#[tokio::test(flavor = "multi_thread")]
async fn each_command_of_a_turn_prints_a_line_when_it_starts_and_when_it_ends() {
    let _audit = Audit::exclusive().await;
    let fixture = boot_with(temporary(), vec![
        bash_tool_call(
            "call-1",
            "word='two words'; probe upper --text \"$word\"; probe upper --colour red; probe upper --text last",
        ),
        final_answer("Done."),
    ], "off", false, &Timing { indicators: Indicators::Off, ..Timing::default() })
    .await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    asked.arg("--json").arg("run them");
    let output = finish(asked).await;
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    let lines = json_lines(&output);
    let calls: Vec<_> = lines
        .iter()
        .filter(|line| line["call"].is_object())
        .collect();
    assert_eq!(calls.len(), 6, "{lines:?}");
    let answered = lines
        .iter()
        .position(|line| line["reply"] == "Done.")
        .expect("an answer");
    assert!(lines[answered..].iter().all(|line| line["call"].is_null()));
    for (index, (typed, exit)) in [
        ("probe upper --text 'two words'", 0),
        ("probe upper --colour red", 2),
        ("probe upper --text last", 0),
    ]
    .into_iter()
    .enumerate()
    {
        let [started, done] = [&calls[index * 2]["call"], &calls[index * 2 + 1]["call"]];
        assert_eq!(started["state"], "started", "{calls:?}");
        assert_eq!(started["command"], typed);
        assert_eq!(done["state"], "done", "{calls:?}");
        assert_eq!([&started["id"], &done["id"]], [index + 1, index + 1]);
        assert_eq!(done["exit"], exit, "{calls:?}");
        assert!(done["ms"].is_u64());
        assert_eq!(done.as_object().expect("an object").len(), 4, "{done}");
    }
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_outlives_its_chat_is_printed_first_by_the_next_one_of_that_person() {
    let audit = Audit::exclusive().await;
    let fixture = boot_with_jobs(vec![
        job("call-1"),
        final_answer("Started."),
        final_answer("It passes."),
        final_answer("Nothing here."),
        final_answer("You are welcome."),
        final_answer("Anything else?"),
    ])
    .await;
    let socket = fixture.socket();
    let ask = |person: &str, text: &str| {
        let mut asked = command(&socket, person, "review");
        asked.arg(text);
        finish(asked)
    };
    assert_eq!(out(&ask(MAPPED_SUBJECT, "check it").await), "Started.\n");
    assert!(
        audit
            .wait_for_gateway_event("gateway_local_result_kept")
            .await
    );
    let other = ask(OTHER_MAPPED_SUBJECT, "anything for me?").await;
    assert_eq!(out(&other), "Nothing here.\n", "{}", err(&other));
    let next = ask(MAPPED_SUBJECT, "thanks").await;
    assert_eq!(
        out(&next),
        "It passes.\nYou are welcome.\n",
        "{}",
        err(&next)
    );
    let after = ask(MAPPED_SUBJECT, "bye").await;
    assert_eq!(out(&after), "Anything else?\n");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn listen_waits_for_a_job_that_another_person_never_hears_of() {
    let _audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![
            job("call-1"),
            final_answer("Started."),
            final_answer("It passes."),
        ],
        "plain",
        false,
        &Timing {
            jobs: true,
            model_hold: Some(hold.clone()),
            ..Timing::default()
        },
    )
    .await;
    let socket = fixture.socket();
    let listen = |person: &str| {
        let mut listening = command(&socket, person, "review");
        listening.args(["--json", "--listen"]);
        listening
    };
    let mut asking = listen(MAPPED_SUBJECT);
    let asking = asking.arg("check it").spawn().expect("the chat starts");
    hold.wait_until_entered().await;
    // The pipe keeps its side open, so this listener outlasts the whole exchange.
    let mut other = Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    let mut other = other
        .args(["chat", "--pipe", "--socket"])
        .arg(&socket)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the other listener starts");
    let mut stdin = other.stdin.take().expect("a stdin");
    let request = json!({"subject": OTHER_MAPPED_SUBJECT, "listen": true,
        "conversation": {"kind": "directMessage", "id": "review"}});
    stdin
        .write_all(format!("{request}\n").as_bytes())
        .expect("the request is written");
    let mut watching = listen(MAPPED_SUBJECT);
    let watching = watching.spawn().expect("the second listener starts");
    let mut stranger = listen(STRANGER);
    stranger.arg("let me in");
    assert_eq!(finish(stranger).await.status.code(), Some(2));
    tokio::time::sleep(Duration::from_millis(500)).await;
    hold.release();

    let asked = wait(asking).await;
    assert_eq!(asked.status.code(), Some(0), "{}", err(&asked));
    let lines = json_lines(&asked);
    assert_eq!(replies(&lines), ["Started.", "It passes."], "{lines:?}");
    assert_eq!(endings(&lines), ["answered"]);
    assert_eq!(
        lines.last().expect("a last line")["listen"],
        json!({"ended": true})
    );
    let watched = wait(watching).await;
    assert_eq!(watched.status.code(), Some(0), "{}", err(&watched));
    let lines = json_lines(&watched);
    assert_eq!(replies(&lines), ["Started.", "It passes."], "{lines:?}");
    assert!(
        lines
            .iter()
            .filter(|line| line["reply"].is_string())
            .all(|line| line["late"] == true)
    );
    drop(stdin);
    let heard = json_lines(&wait(other).await);
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert_eq!(heard[0]["listen"], json!({"ended": true}));
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 3);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_terminal_was_interrupted_waits_for_the_next_listener() {
    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_held(vec![final_answer("The risk is this.")], &hold).await;
    let socket = fixture.socket();
    let mut first = command(&socket, MAPPED_SUBJECT, "review");
    let mut first = first
        .arg("What would bite us here?")
        .spawn()
        .expect("the first terminal starts");
    hold.wait_until_entered().await;
    first.kill().expect("the terminal is interrupted");
    first.wait().expect("the terminal is reaped");
    hold.release();
    assert!(
        audit
            .wait_for_gateway_event("gateway_local_result_kept")
            .await
    );
    for heard in ["The risk is this.\n", ""] {
        let mut listening = command(&socket, MAPPED_SUBJECT, "review");
        listening.arg("--listen");
        let listened = finish(listening).await;
        assert_eq!(listened.status.code(), Some(0), "{}", err(&listened));
        assert_eq!(out(&listened), heard);
    }
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listener_the_gateway_leaves_exits_1() {
    let directory = temporary();
    let socket = directory.path().join("dev.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("a socket");
    let gateway = tokio::task::spawn_blocking(move || {
        let (stream, _) = listener.accept().expect("the chat connects");
        let mut request = String::new();
        BufReader::new(&stream)
            .read_line(&mut request)
            .expect("a request");
        request
    });
    let mut listening = command(&socket, MAPPED_SUBJECT, "review");
    listening.arg("--listen");
    let cut = finish(listening).await;
    let request: Value =
        serde_json::from_str(&gateway.await.expect("the gateway joins")).expect("a request");
    assert_eq!(request["listen"], true);
    assert_eq!(request.get("text"), None);
    assert_eq!(cut.status.code(), Some(1));
    assert!(err(&cut).contains("still owed something"), "{}", err(&cut));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_result_is_named_by_its_own_trace_beside_the_message_that_was_sent() {
    let (earlier, mine, job) = ("a".repeat(32), "b".repeat(32), "c".repeat(32));
    let kept = json!({"reply": "It passes.", "late": true, "traceId": earlier});
    for (flag, lines, code, said, named) in [
        (
            None,
            vec![kept.clone(), json!({"outcome": "failed", "traceId": mine})],
            1,
            "It passes.\n",
            format!(
                "another turn's trace {earlier}\ntrace {mine}\nThe turn failed. Its trace id finds the cause in the gateway log.\n"
            ),
        ),
        (
            Some("--listen"),
            vec![
                kept,
                json!({"reply": "Started.", "traceId": mine}),
                json!({"outcome": "answered", "traceId": mine}),
                json!({"call": {"state": "started", "id": 1, "command": "probe"}, "traceId": job}),
                json!({"reply": "Done.", "traceId": job}),
                json!({"listen": {"ended": true}, "traceId": mine}),
            ],
            0,
            "It passes.\nStarted.\nDone.\n",
            format!("another turn's trace {earlier}\ntrace {mine}\ntrace {job}\n"),
        ),
    ] {
        let directory = temporary();
        let socket = directory.path().join("dev.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("a socket");
        let gateway = tokio::task::spawn_blocking(move || {
            let (mut stream, _) = listener.accept().expect("the chat connects");
            BufReader::new(&stream)
                .read_line(&mut String::new())
                .expect("a request");
            for line in lines {
                stream
                    .write_all(format!("{line}\n").as_bytes())
                    .expect("a line is written");
            }
        });
        let mut asked = command(&socket, MAPPED_SUBJECT, "review");
        asked.args(flag).arg("thanks");
        let ended = finish(asked).await;
        gateway.await.expect("the gateway joins");
        assert_eq!(ended.status.code(), Some(code));
        assert_eq!(out(&ended), said);
        assert_eq!(err(&ended), named);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chat_that_names_nobody_comes_from_the_only_person_listed() {
    let audit = Audit::exclusive().await;
    let fixture = boot_with(
        temporary(),
        vec![final_answer("Hello.")],
        "plain",
        false,
        &Timing {
            only_person: true,
            ..Timing::default()
        },
    )
    .await;
    let mut asked = unnamed(&fixture.socket(), "review");
    asked.arg("hello");
    let answered = finish(asked).await;
    assert_eq!(answered.status.code(), Some(0), "{}", err(&answered));
    assert_eq!(out(&answered), "Hello.\n");
    assert!(
        audit
            .find("gateway.message.received", &[("subject", MAPPED_SUBJECT)])
            .is_some()
    );
    fixture.shutdown().await;
}

pub(super) fn interrupt(child: &std::process::Child) {
    let pid = rustix::process::Pid::from_child(child);
    rustix::process::kill_process(pid, rustix::process::Signal::INT).expect("the chat is running");
}

fn read_until(child: &mut std::process::Child, wanted: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut stdout = BufReader::new(child.stdout.as_mut().expect("a stdout"));
    let mut seen = Vec::new();
    loop {
        let mut line = String::new();
        let read = stdout.read_line(&mut line).expect("a line");
        assert!(read > 0, "the chat ended early: {seen:?}");
        seen.push(serde_json::from_str(&line).expect("every line is JSON"));
        if wanted(&seen[seen.len() - 1]) {
            return seen;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ctrl_c_ends_the_turn_the_chat_was_waiting_for() {
    let audit = Audit::exclusive().await;
    let fixture = boot(vec![
        bash_tool_call("call-1", "probe upper --text go; sleep 100; echo done"),
        final_answer("never sent"),
    ])
    .await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    let mut asked = asked
        .args(["--json", "wait for it"])
        .spawn()
        .expect("the chat starts");
    read_until(&mut asked, |line| line["call"]["state"] == "done");
    interrupt(&asked);
    let stopped = wait(asked).await;
    assert_eq!(stopped.status.code(), Some(4), "{}", err(&stopped));
    assert_eq!(err(&stopped), "");
    assert_eq!(endings(&json_lines(&stopped)), ["stopped"]);
    assert!(
        audit
            .wait_for_gateway_event("gateway_session_cancelled")
            .await
    );
    let output = audit
        .find("agent.tool.output", &[])
        .expect("the command's output is logged");
    assert!(output.contains("script cancelled"), "{output}");
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 1);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ctrl_c_ends_the_background_job_only_of_a_listener_that_sent_a_message() {
    let _audit = Audit::exclusive().await;
    let fixture = boot_with_jobs(vec![
        bash_tool_call("call-1", "sleep 15 && probe upper --text green &"),
        final_answer("Started."),
    ])
    .await;
    let mut asked = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    let mut asked = asked
        .args(["--json", "--listen", "check it"])
        .spawn()
        .expect("the chat starts");
    let seen = read_until(&mut asked, |line| line["outcome"].is_string());
    assert_eq!(endings(&seen), ["answered"]);
    let listeners = [None, Some("-"), Some(" ")].map(|blank| {
        let mut listening = command(&fixture.socket(), MAPPED_SUBJECT, "review");
        listening.arg("--listen").args(blank);
        listening.spawn().expect("a listener")
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    for listening in &listeners {
        interrupt(listening);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let ended = asked.try_wait().expect("the chat is a child");
    assert!(ended.is_none(), "the job still runs: {ended:?}");
    interrupt(&asked);
    let stopped = wait(asked).await;
    assert_eq!(stopped.status.code(), Some(4), "{}", err(&stopped));
    assert_eq!(err(&stopped), "");
    let lines = json_lines(&stopped);
    assert_eq!(
        lines.last().expect("a last line")["listen"],
        json!({"ended": true}),
        "{lines:?}"
    );
    // A shell's background job ignores Ctrl-C, and so does what it starts.
    for listening in listeners {
        assert!(matches!(
            wait(listening).await.status.code(),
            None | Some(0)
        ));
    }
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 2);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn after_ctrl_c_a_chat_prints_a_finished_answer_or_leaves() {
    enum Then {
        Answer,
        Nothing,
        SecondInterrupt,
    }
    for (then, code, said, told) in [
        (Then::Answer, 0, "Just done.\n", "Asked the gateway to stop"),
        (Then::Nothing, 4, "", "has not said that the work ended"),
        (Then::SecondInterrupt, 4, "", ""),
    ] {
        let directory = temporary();
        let socket = directory.path().join("dev.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("a socket");
        let mut asked = command(&socket, MAPPED_SUBJECT, "review");
        let asked = asked.arg("hello").spawn().expect("the chat starts");
        let (asked, stop) = tokio::task::spawn_blocking(move || {
            let (mut asking, _) = listener.accept().expect("the chat connects");
            // The chat closes its side only once it answers Ctrl-C itself.
            asking
                .read_to_string(&mut String::new())
                .expect("the whole request");
            interrupt(&asked);
            let (mut stopping, _) = listener.accept().expect("the stop connects");
            let mut stop = String::new();
            BufReader::new(&stopping)
                .read_line(&mut stop)
                .expect("a stop");
            match then {
                Then::Answer => {
                    stopping
                        .write_all(b"{\"cancel\":{\"acked\":true}}\n")
                        .expect("the stop is acknowledged");
                    asking
                        .write_all(b"{\"reply\":\"Just done.\"}\n{\"outcome\":\"answered\"}\n")
                        .expect("the answer is written");
                }
                Then::Nothing => {}
                Then::SecondInterrupt => interrupt(&asked),
            }
            let output = asked.wait_with_output().expect("the chat is reaped");
            (output, stop)
        })
        .await
        .expect("the gateway joins");
        let stop: Value = serde_json::from_str(&stop).expect("a request");
        assert_eq!(stop["stop"], true);
        assert_eq!(stop["subject"], MAPPED_SUBJECT);
        assert_eq!(stop["conversation"]["id"], "review");
        assert_eq!(asked.status.code(), Some(code), "{}", err(&asked));
        assert_eq!(out(&asked), said);
        assert!(err(&asked).contains(told), "{}", err(&asked));
        assert_eq!(told.is_empty(), err(&asked).is_empty(), "{}", err(&asked));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn listen_waits_for_a_reminder_and_a_watch() {
    let _audit = Audit::exclusive().await;
    let fixture = boot_with(
        temporary(),
        vec![
            bash_tool_call("call-1", "wake at 'in 2s' 'look again'"),
            bash_tool_call(
                "call-2",
                "wake when 'echo waiting; test -n \"$PREV\"' --every 4s --for 1h 'it is ready'",
            ),
            final_answer("Set."),
            final_answer("Looked again."),
            final_answer("It is ready."),
        ],
        "plain",
        false,
        &Timing {
            wakes: Some(Vec::new()),
            ..Timing::default()
        },
    )
    .await;
    let mut listening = command(&fixture.socket(), MAPPED_SUBJECT, "review");
    listening.args(["--listen", "remind me"]);
    let listened = finish(listening).await;
    let set = [fixture.tool_result("call-1"), fixture.tool_result("call-2")];
    assert_eq!(
        listened.status.code(),
        Some(0),
        "{} {set:?}",
        err(&listened)
    );
    assert_eq!(
        out(&listened),
        "Set.\nLooked again.\nIt is ready.\n",
        "{set:?}"
    );
    fixture.shutdown().await;
}
